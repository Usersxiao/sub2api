package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	RunningHubCreditValidityDays = 31
	RunningHubExpiringSoonWindow = 3 * 24 * time.Hour

	RHLedgerOpPurchase       = "purchase"
	RHLedgerOpGrant          = "grant"
	RHLedgerOpHold           = "hold"
	RHLedgerOpCapture        = "capture"
	RHLedgerOpRelease        = "release"
	RHLedgerOpRefund         = "refund"
	RHLedgerOpRefundPurchase = "refund_purchase"
	RHLedgerOpExpire         = "expire"
	RHLedgerOpAdjust         = "adjust"
)

// RHCreditsGranter allows PaymentService to fulfill and refund rh_points orders
// without circular dependencies (§3.11, D-7, D-9).
type RHCreditsGranter interface {
	GrantRH(ctx context.Context, userID int64, amount float64) (float64, error)
	GrantRHLot(ctx context.Context, userID int64, source, orderID, requestID string, amount float64, validityDays int, note string) (float64, int64, error)
	GrantRHLotUntil(ctx context.Context, userID int64, source, orderID, requestID string, amount float64, expiresAt time.Time, note string) (float64, int64, error)
	GetPointPackage(ctx context.Context, id int64) (RunningHubPointPackage, error)
	InspectPurchaseLotRefund(ctx context.Context, userID int64, orderID string) (origPts float64, refundablePts float64, expired bool, err error)
	RefundPurchaseLot(ctx context.Context, userID int64, orderID string, pointsToDeduct float64, requestID string, note string) (deductedPts float64, origPts float64, err error)
	RestorePurchaseLotPoints(ctx context.Context, userID int64, orderID string, points float64, requestID string, note string) error
	GetSettings(ctx context.Context) (RunningHubSettings, error)
}

type RunningHubCreditLot struct {
	ID        int64      `json:"id"`
	UserID    int64      `json:"user_id"`
	Source    string     `json:"source"`
	OrderID   string     `json:"order_id,omitempty"`
	Points    float64    `json:"points"`
	Remaining float64    `json:"remaining"`
	Held      float64    `json:"held"`
	ExpiresAt time.Time  `json:"expires_at"`
	ExpiredAt *time.Time `json:"expired_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

type RunningHubCreditLedgerEntry struct {
	ID           int64     `json:"id"`
	UserID       int64     `json:"user_id"`
	TaskID       *string   `json:"task_id,omitempty"`
	Op           string    `json:"op"`
	Amount       float64   `json:"amount"`
	BalanceAfter float64   `json:"balance_after"`
	RequestID    string    `json:"request_id"`
	Note         string    `json:"note,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type RunningHubCredits struct {
	RH                float64               `json:"rh_credits"`
	ExpiringSoon      float64               `json:"expiring_soon"`
	EarliestExpiresAt *time.Time            `json:"earliest_expires_at,omitempty"`
	Lots              []RunningHubCreditLot `json:"lots,omitempty"`
}

// sqlQueryExecer is satisfied by both *sql.DB and *sql.Tx.
type sqlQueryExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func rhRound6(v float64) float64 {
	return math.Round(v*1e6) / 1e6
}

func rhNullUUID(id string) any {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	if _, err := uuid.Parse(id); err != nil {
		return nil
	}
	return id
}

func rhNullText(s string) any {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return s
}

func ensureUserCreditsLockedTx(ctx context.Context, tx *sql.Tx, userID int64) (bal float64, debt float64, err error) {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runninghub_user_credits(user_id, rh_credits, debt)
		 VALUES($1, 0, 0)
		 ON CONFLICT (user_id) DO NOTHING`, userID); err != nil {
		return 0, 0, err
	}
	err = tx.QueryRowContext(ctx,
		`SELECT rh_credits, debt FROM runninghub_user_credits WHERE user_id = $1 FOR UPDATE`,
		userID).Scan(&bal, &debt)
	return rhRound6(bal), rhRound6(debt), err
}

func sumUnexpiredRemainingTx(ctx context.Context, q sqlQueryExecer, userID int64, now time.Time) (float64, error) {
	var sum float64
	err := q.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(remaining), 0)
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND expires_at > $2 AND remaining > 0`,
		userID, now).Scan(&sum)
	return rhRound6(sum), err
}

func insertLedgerTx(ctx context.Context, tx *sql.Tx, userID int64, taskID string, op string, amount float64, balanceAfter float64, requestID string, note string, createdAt time.Time) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO runninghub_credit_ledger(user_id, task_id, op, amount, balance_after, request_id, note, created_at)
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8)`,
		userID, rhNullUUID(taskID), op, rhRound6(amount), rhRound6(balanceAfter), requestID, note, createdAt)
	return err
}

// expireUserLotsLockedTx expires any remaining>0 lots whose expires_at <= now
// for a user whose runninghub_user_credits row is already locked FOR UPDATE.
// Held portions stay untouched until their task settles (§3.3, §3.11).
func expireUserLotsLockedTx(ctx context.Context, tx *sql.Tx, userID int64, curBal float64, debt float64, now time.Time) (newBal float64, expiredLots int, err error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, remaining, held
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND expires_at <= $2 AND (remaining > 0 OR (held = 0 AND expired_at IS NULL))
		 ORDER BY expires_at ASC, id ASC
		 FOR UPDATE`,
		userID, now)
	if err != nil {
		return curBal, 0, err
	}
	type expLot struct {
		id        int64
		remaining float64
		held      float64
	}
	var list []expLot
	for rows.Next() {
		var l expLot
		if err := rows.Scan(&l.id, &l.remaining, &l.held); err != nil {
			_ = rows.Close()
			return curBal, 0, err
		}
		list = append(list, l)
	}
	if err := rows.Close(); err != nil {
		return curBal, 0, err
	}
	if len(list) == 0 {
		return curBal, 0, nil
	}

	runningBal := curBal
	for _, l := range list {
		rem := rhRound6(l.remaining)
		var markExpired any
		if l.held <= 0 {
			markExpired = now
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE runninghub_credit_lots
			 SET remaining = 0,
			     expired_at = COALESCE(expired_at, $2)
			 WHERE id = $1`,
			l.id, markExpired); err != nil {
			return curBal, 0, err
		}
		if rem > 0 {
			runningBal = rhRound6(runningBal - rem)
			reqID := fmt.Sprintf("expire:lot:%d", l.id)
			var exists bool
			_ = tx.QueryRowContext(ctx, `SELECT true FROM runninghub_credit_ledger WHERE request_id = $1`, reqID).Scan(&exists)
			if !exists {
				if err := insertLedgerTx(ctx, tx, userID, "", RHLedgerOpExpire, -rem, runningBal, reqID, "lot expired", now); err != nil {
					return curBal, 0, err
				}
			}
			expiredLots++
		}
	}

	unexpiredSum, err := sumUnexpiredRemainingTx(ctx, tx, userID, now)
	if err != nil {
		return curBal, 0, err
	}
	recomputed := rhRound6(unexpiredSum - debt)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, recomputed, debt); err != nil {
		return curBal, 0, err
	}
	return recomputed, expiredLots, nil
}

// ExpireLots scans and zeroes overdue credit lots across all users (hourly job).
func (s *RunningHubService) ExpireLots(ctx context.Context, now time.Time) (int, error) {
	if s.db == nil {
		return 0, ErrRunningHubNoDB
	}
	if now.IsZero() {
		now = s.nowUTC()
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT user_id
		 FROM runninghub_credit_lots
		 WHERE expires_at <= $1 AND (remaining > 0 OR (held = 0 AND expired_at IS NULL))
		 ORDER BY user_id ASC`,
		now)
	if err != nil {
		return 0, err
	}
	var userIDs []int64
	for rows.Next() {
		var uid int64
		if err := rows.Scan(&uid); err != nil {
			_ = rows.Close()
			return 0, err
		}
		userIDs = append(userIDs, uid)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	totalExpired := 0
	for _, uid := range userIDs {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return totalExpired, err
		}
		bal, debt, err := ensureUserCreditsLockedTx(ctx, tx, uid)
		if err != nil {
			_ = tx.Rollback()
			return totalExpired, err
		}
		_, n, err := expireUserLotsLockedTx(ctx, tx, uid, bal, debt, now)
		if err != nil {
			_ = tx.Rollback()
			return totalExpired, err
		}
		if err := tx.Commit(); err != nil {
			return totalExpired, err
		}
		totalExpired += n
	}
	return totalExpired, nil
}

func (s *RunningHubService) Credits(ctx context.Context, userID int64) (RunningHubCredits, error) {
	var c RunningHubCredits
	if s.db == nil {
		return c, ErrRunningHubNoDB
	}
	now := s.nowUTC()

	// Lazily clean up any lots for this user that crossed expires_at since last hourly sweep.
	var hasOverdue bool
	if err := s.db.QueryRowContext(ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM runninghub_credit_lots
		   WHERE user_id = $1 AND expires_at <= $2 AND (remaining > 0 OR (held = 0 AND expired_at IS NULL))
		 )`, userID, now).Scan(&hasOverdue); err == nil && hasOverdue {
		if tx, txErr := s.db.BeginTx(ctx, nil); txErr == nil {
			if bal, debt, lockErr := ensureUserCreditsLockedTx(ctx, tx, userID); lockErr == nil {
				if _, _, expErr := expireUserLotsLockedTx(ctx, tx, userID, bal, debt, now); expErr == nil {
					_ = tx.Commit()
				} else {
					_ = tx.Rollback()
				}
			} else {
				_ = tx.Rollback()
			}
		}
	}

	err := s.db.QueryRowContext(ctx,
		`SELECT rh_credits FROM runninghub_user_credits WHERE user_id = $1`, userID).Scan(&c.RH)
	if errors.Is(err, sql.ErrNoRows) {
		c.Lots = []RunningHubCreditLot{}
		return c, nil
	}
	if err != nil {
		return c, err
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT id, user_id, source, COALESCE(order_id, ''), points, remaining, held, expires_at, expired_at, created_at
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND expires_at > $2 AND (remaining > 0 OR held > 0)
		 ORDER BY expires_at ASC, id ASC`,
		userID, now)
	if err != nil {
		return c, err
	}
	defer rows.Close()
	c.Lots = []RunningHubCreditLot{}
	soonCutoff := now.Add(RunningHubExpiringSoonWindow)
	for rows.Next() {
		var l RunningHubCreditLot
		var expAt sql.NullTime
		if err := rows.Scan(&l.ID, &l.UserID, &l.Source, &l.OrderID, &l.Points, &l.Remaining, &l.Held, &l.ExpiresAt, &expAt, &l.CreatedAt); err != nil {
			return c, err
		}
		if expAt.Valid {
			t := expAt.Time
			l.ExpiredAt = &t
		}
		if l.Remaining > 0 {
			if c.EarliestExpiresAt == nil {
				exp := l.ExpiresAt
				c.EarliestExpiresAt = &exp
			}
			if !l.ExpiresAt.After(soonCutoff) {
				c.ExpiringSoon = rhRound6(c.ExpiringSoon + l.Remaining)
			}
		}
		c.Lots = append(c.Lots, l)
	}
	return c, rows.Err()
}

// GrantRH adds a 31-day credit lot to a user and returns the new balance.
func (s *RunningHubService) GrantRH(ctx context.Context, userID int64, amount float64) (float64, error) {
	reqID := "grant:" + uuid.NewString()
	bal, _, err := s.GrantRHLot(ctx, userID, "grant", "", reqID, amount, RunningHubCreditValidityDays, "admin grant")
	return bal, err
}

// GrantRHLot issues a credit lot with explicit source/orderID/requestID idempotency.
func (s *RunningHubService) GrantRHLot(ctx context.Context, userID int64, source, orderID, requestID string, amount float64, validityDays int, note string) (float64, int64, error) {
	if validityDays <= 0 {
		validityDays = RunningHubCreditValidityDays
	}
	return s.grantRHLot(ctx, userID, source, orderID, requestID, amount, func(now time.Time) time.Time {
		return now.Add(time.Duration(validityDays) * 24 * time.Hour)
	}, note)
}

// GrantRHLotUntil issues a credit lot that expires at a fixed instant, used when
// the lot must end together with an existing term (membership upgrade top-up).
func (s *RunningHubService) GrantRHLotUntil(ctx context.Context, userID int64, source, orderID, requestID string, amount float64, expiresAt time.Time, note string) (float64, int64, error) {
	if expiresAt.IsZero() {
		return 0, 0, errors.New("expiresAt is required")
	}
	return s.grantRHLot(ctx, userID, source, orderID, requestID, amount, func(time.Time) time.Time {
		return expiresAt.UTC()
	}, note)
}

func (s *RunningHubService) grantRHLot(ctx context.Context, userID int64, source, orderID, requestID string, amount float64, lotExpiry func(now time.Time) time.Time, note string) (float64, int64, error) {
	amount = rhRound6(amount)
	if amount <= 0 {
		return 0, 0, errors.New("amount must be positive")
	}
	if s.db == nil {
		return 0, 0, ErrRunningHubNoDB
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		requestID = source + ":" + uuid.NewString()
	}
	op := RHLedgerOpGrant
	switch source {
	case "purchase":
		op = RHLedgerOpPurchase
	case "adjust":
		op = RHLedgerOpAdjust
	default:
		source = "grant"
		op = RHLedgerOpGrant
	}

	now := s.nowUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return 0, 0, err
	}

	// Idempotency check by request_id or (source, order_id).
	var existingBal float64
	if err := tx.QueryRowContext(ctx,
		`SELECT balance_after FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&existingBal); err == nil {
		var lotID int64
		if strings.TrimSpace(orderID) != "" {
			_ = tx.QueryRowContext(ctx,
				`SELECT id FROM runninghub_credit_lots WHERE source = $1 AND order_id = $2`, source, strings.TrimSpace(orderID)).Scan(&lotID)
		}
		cur, _, _ := expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
		_ = tx.Commit()
		return cur, lotID, nil
	}
	if strings.TrimSpace(orderID) != "" {
		var existingLotID int64
		if err := tx.QueryRowContext(ctx,
			`SELECT id FROM runninghub_credit_lots WHERE source = $1 AND order_id = $2`,
			source, strings.TrimSpace(orderID)).Scan(&existingLotID); err == nil {
			cur, _, _ := expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
			_ = tx.Commit()
			return cur, existingLotID, nil
		}
	}

	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return 0, 0, err
	}

	// Pay down any overdraft debt first so available lots and summary stay exact.
	payDebt := math.Min(debt, amount)
	newDebt := rhRound6(debt - payDebt)
	lotRemaining := rhRound6(amount - payDebt)
	expiresAt := lotExpiry(now)
	if !expiresAt.After(now) {
		return 0, 0, errors.New("lot expiry must be in the future")
	}

	var lotID int64
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO runninghub_credit_lots(user_id, source, order_id, points, remaining, held, expires_at, created_at)
		 VALUES($1, $2, $3, $4, $5, 0, $6, $7)
		 RETURNING id`,
		userID, source, rhNullText(orderID), amount, lotRemaining, expiresAt, now).Scan(&lotID); err != nil {
		return 0, 0, err
	}

	newBal := rhRound6(curBal + amount)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal, newDebt); err != nil {
		return 0, 0, err
	}
	if err := insertLedgerTx(ctx, tx, userID, "", op, amount, newBal, requestID, note, now); err != nil {
		return 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return newBal, lotID, nil
}

// AdjustUserCredits applies a signed admin credit adjustment while keeping lots,
// cached balance, and ledger strictly consistent.
func (s *RunningHubService) AdjustUserCredits(ctx context.Context, userID int64, delta float64, requestID string, note string) (float64, error) {
	delta = rhRound6(delta)
	if delta == 0 {
		return 0, errors.New("delta must be non-zero")
	}
	if delta > 0 {
		bal, _, err := s.GrantRHLot(ctx, userID, "adjust", "", requestID, delta, RunningHubCreditValidityDays, note)
		return bal, err
	}
	if s.db == nil {
		return 0, ErrRunningHubNoDB
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		requestID = "adjust:" + uuid.NewString()
	}
	now := s.nowUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return 0, err
	}
	var existing float64
	if err := tx.QueryRowContext(ctx, `SELECT balance_after FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&existing); err == nil {
		return curBal, nil
	}
	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return 0, err
	}

	need := rhRound6(-delta)
	deducted, err := deductFromUnexpiredLotsTx(ctx, tx, userID, need, now)
	if err != nil {
		return 0, err
	}
	shortfall := rhRound6(need - deducted)
	newDebt := rhRound6(debt + shortfall)
	newBal := rhRound6(curBal + delta)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal, newDebt); err != nil {
		return 0, err
	}
	if err := insertLedgerTx(ctx, tx, userID, "", RHLedgerOpAdjust, delta, newBal, requestID, note, now); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return newBal, nil
}

// RefundTaskCredits refunds charged points of a task back to the user as a 31-day lot (op='refund').
func (s *RunningHubService) RefundTaskCredits(ctx context.Context, userID int64, taskID string, amount float64, requestID string, note string) (float64, error) {
	amount = rhRound6(amount)
	if amount <= 0 {
		return 0, errors.New("refund amount must be positive")
	}
	if s.db == nil {
		return 0, ErrRunningHubNoDB
	}
	if strings.TrimSpace(requestID) == "" {
		requestID = "refund:task:" + taskID
	}
	now := s.nowUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return 0, err
	}
	var existing float64
	if err := tx.QueryRowContext(ctx, `SELECT balance_after FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&existing); err == nil {
		return curBal, nil
	}
	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return 0, err
	}
	payDebt := math.Min(debt, amount)
	newDebt := rhRound6(debt - payDebt)
	lotRem := rhRound6(amount - payDebt)
	expiresAt := now.Add(RunningHubCreditValidityDays * 24 * time.Hour)
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runninghub_credit_lots(user_id, source, order_id, points, remaining, held, expires_at, created_at)
		 VALUES($1, 'grant', $2, $3, $4, 0, $5, $6)`,
		userID, "refund:"+taskID, amount, lotRem, expiresAt, now); err != nil {
		return 0, err
	}
	newBal := rhRound6(curBal + amount)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal, newDebt); err != nil {
		return 0, err
	}
	if err := insertLedgerTx(ctx, tx, userID, taskID, RHLedgerOpRefund, amount, newBal, requestID, note, now); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return newBal, nil
}

// RefundPurchaseLot deducts only unused & unexpired points from a purchase order's lot (§3.11).
// Returns (deductedPoints, originalLotPoints, error).
func (s *RunningHubService) RefundPurchaseLot(ctx context.Context, userID int64, orderID string, pointsToDeduct float64, requestID string, note string) (float64, float64, error) {
	if s.db == nil {
		return 0, 0, ErrRunningHubNoDB
	}
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return 0, 0, errors.New("order_id is required")
	}
	if strings.TrimSpace(requestID) == "" {
		requestID = "refund_purchase:order:" + orderID
	}
	now := s.nowUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return 0, 0, err
	}

	var alreadyAmt float64
	if err := tx.QueryRowContext(ctx,
		`SELECT -amount FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&alreadyAmt); err == nil {
		var origPts float64
		_ = tx.QueryRowContext(ctx,
			`SELECT points FROM runninghub_credit_lots WHERE user_id = $1 AND source = 'purchase' AND order_id = $2`,
			userID, orderID).Scan(&origPts)
		return alreadyAmt, origPts, nil
	}

	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return 0, 0, err
	}

	var lotID int64
	var origPts, rem float64
	var expAt time.Time
	err = tx.QueryRowContext(ctx,
		`SELECT id, points, remaining, expires_at
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND source = 'purchase' AND order_id = $2
		 FOR UPDATE`,
		userID, orderID).Scan(&lotID, &origPts, &rem, &expAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, ErrRunningHubNotFound
	}
	if err != nil {
		return 0, 0, err
	}
	if !expAt.After(now) {
		return 0, origPts, errors.New("credit lot has already expired and cannot be refunded")
	}
	rem = rhRound6(rem)
	if rem <= 0 {
		return 0, origPts, errors.New("credit lot has no unused points remaining")
	}
	deduct := rem
	if pointsToDeduct > 0 && rhRound6(pointsToDeduct) < rem {
		deduct = rhRound6(pointsToDeduct)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_credit_lots SET remaining = remaining - $2 WHERE id = $1`,
		lotID, deduct); err != nil {
		return 0, origPts, err
	}
	newBal := rhRound6(curBal - deduct)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal); err != nil {
		return 0, origPts, err
	}
	if err := insertLedgerTx(ctx, tx, userID, "", RHLedgerOpRefundPurchase, -deduct, newBal, requestID, note, now); err != nil {
		return 0, origPts, err
	}
	if err := tx.Commit(); err != nil {
		return 0, origPts, err
	}
	return deduct, origPts, nil
}

// InspectPurchaseLotRefund inspects how many unused & unexpired points remain in a purchase lot (§3.11).
func (s *RunningHubService) InspectPurchaseLotRefund(ctx context.Context, userID int64, orderID string) (origPts float64, refundablePts float64, expired bool, err error) {
	if s.db == nil {
		return 0, 0, false, ErrRunningHubNoDB
	}
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return 0, 0, false, ErrRunningHubNotFound
	}
	var expAt time.Time
	err = s.db.QueryRowContext(ctx,
		`SELECT points, remaining, expires_at
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND source = 'purchase' AND order_id = $2`,
		userID, orderID).Scan(&origPts, &refundablePts, &expAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, ErrRunningHubNotFound
	}
	if err != nil {
		return 0, 0, false, err
	}
	if !expAt.After(s.nowUTC()) {
		return origPts, 0, true, nil
	}
	return rhRound6(origPts), rhRound6(refundablePts), false, nil
}

// RestorePurchaseLotPoints restores previously deducted points to a purchase lot if a gateway refund fails.
func (s *RunningHubService) RestorePurchaseLotPoints(ctx context.Context, userID int64, orderID string, points float64, requestID string, note string) error {
	points = rhRound6(points)
	if points <= 0 {
		return nil
	}
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	orderID = strings.TrimSpace(orderID)
	if strings.TrimSpace(requestID) == "" {
		requestID = "restore_purchase_refund:" + orderID
	}
	now := s.nowUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	curBal, _, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return err
	}
	var existing float64
	if err := tx.QueryRowContext(ctx, `SELECT balance_after FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&existing); err == nil {
		return nil
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE runninghub_credit_lots
		 SET remaining = LEAST(points, remaining + $3)
		 WHERE user_id = $1 AND source = 'purchase' AND order_id = $2`,
		userID, orderID, points)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrRunningHubNotFound
	}
	newBal := rhRound6(curBal + points)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal); err != nil {
		return err
	}
	if err := insertLedgerTx(ctx, tx, userID, "", RHLedgerOpAdjust, points, newBal, requestID, note, now); err != nil {
		return err
	}
	return tx.Commit()
}

func deductFromUnexpiredLotsTx(ctx context.Context, tx *sql.Tx, userID int64, need float64, now time.Time) (float64, error) {
	need = rhRound6(need)
	if need <= 0 {
		return 0, nil
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT id, remaining
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND expires_at > $2 AND remaining > 0
		 ORDER BY expires_at ASC, id ASC
		 FOR UPDATE`,
		userID, now)
	if err != nil {
		return 0, err
	}
	type lotSlice struct {
		id  int64
		rem float64
	}
	var lots []lotSlice
	for rows.Next() {
		var l lotSlice
		if err := rows.Scan(&l.id, &l.rem); err != nil {
			_ = rows.Close()
			return 0, err
		}
		lots = append(lots, l)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	deducted := 0.0
	for _, l := range lots {
		if need <= 0 {
			break
		}
		take := math.Min(need, rhRound6(l.rem))
		if take <= 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE runninghub_credit_lots SET remaining = remaining - $2 WHERE id = $1`,
			l.id, take); err != nil {
			return deducted, err
		}
		deducted = rhRound6(deducted + take)
		need = rhRound6(need - take)
	}
	return deducted, nil
}

// holdCreditsTx freezes amount from the user's earliest-expiring unexpired lots
// and records both per-lot holds and an op='hold' ledger row.
func holdCreditsTx(ctx context.Context, tx *sql.Tx, userID int64, taskID string, amount float64, now time.Time) error {
	amount = rhRound6(amount)
	if amount < 0 {
		return errors.New("hold amount cannot be negative")
	}
	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return err
	}
	reqID := "hold:" + taskID
	var existing bool
	if err := tx.QueryRowContext(ctx, `SELECT true FROM runninghub_credit_ledger WHERE request_id = $1`, reqID).Scan(&existing); err == nil && existing {
		return nil
	}

	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return err
	}

	// §3.3: overdraft is permitted at settlement, but the next task requires a positive balance.
	if debt > 0 || curBal < 0 {
		return ErrRunningHubInsufficient
	}
	if amount == 0 {
		return nil
	}
	if curBal < amount {
		return ErrRunningHubInsufficient
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT id, remaining
		 FROM runninghub_credit_lots
		 WHERE user_id = $1 AND expires_at > $2 AND remaining > 0
		 ORDER BY expires_at ASC, id ASC
		 FOR UPDATE`,
		userID, now)
	if err != nil {
		return err
	}
	type availLot struct {
		id  int64
		rem float64
	}
	var lots []availLot
	for rows.Next() {
		var l availLot
		if err := rows.Scan(&l.id, &l.rem); err != nil {
			_ = rows.Close()
			return err
		}
		lots = append(lots, l)
	}
	if err := rows.Close(); err != nil {
		return err
	}

	need := amount
	for _, l := range lots {
		if need <= 0 {
			break
		}
		take := math.Min(need, rhRound6(l.rem))
		if take <= 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE runninghub_credit_lots
			 SET remaining = remaining - $2, held = held + $2
			 WHERE id = $1`,
			l.id, take); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO runninghub_task_lot_holds(task_id, lot_id, amount, created_at)
			 VALUES($1, $2, $3, $4)`,
			taskID, l.id, take, now); err != nil {
			return err
		}
		need = rhRound6(need - take)
	}
	if need > 1e-6 {
		return ErrRunningHubInsufficient
	}

	newBal := rhRound6(curBal - amount)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal); err != nil {
		return err
	}
	return insertLedgerTx(ctx, tx, userID, taskID, RHLedgerOpHold, -amount, newBal, reqID, "", now)
}

// settleCreditsTx settles a task's held credits against actual points charged:
//   - Consumes held lots in earliest-expiry order up to min(reserved, actual).
//   - Returns unused held points to their originating lots; if an originating lot
//     expired while the task was running, the returned portion expires immediately
//     with an op='expire' ledger entry (§3.3).
//   - If actual > reserved, deducts the extra from remaining unexpired lots
//     (earliest-expiry first) and records any shortfall as overdraft debt (§3.3).
func settleCreditsTx(ctx context.Context, tx *sql.Tx, userID int64, taskID string, reserved float64, actual float64, now time.Time) error {
	reserved = rhRound6(math.Max(0, reserved))
	actual = rhRound6(math.Max(0, actual))

	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return err
	}
	// Idempotency guard if already settled in ledger.
	var alreadySettled bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM runninghub_credit_ledger
		   WHERE request_id IN ($1, $2)
		 )`, "release:"+taskID, "capture:"+taskID).Scan(&alreadySettled); err == nil && alreadySettled {
		return nil
	}

	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return err
	}
	// Reload debt in case expireUserLotsLockedTx normalized state.
	if err := tx.QueryRowContext(ctx, `SELECT rh_credits, debt FROM runninghub_user_credits WHERE user_id = $1`, userID).Scan(&curBal, &debt); err != nil {
		return err
	}
	curBal = rhRound6(curBal)
	debt = rhRound6(debt)

	rows, err := tx.QueryContext(ctx,
		`SELECT h.lot_id, h.amount, l.expires_at, l.held
		 FROM runninghub_task_lot_holds h
		 JOIN runninghub_credit_lots l ON l.id = h.lot_id
		 WHERE h.task_id = $1
		 ORDER BY l.expires_at ASC, l.id ASC
		 FOR UPDATE OF l`,
		taskID)
	if err != nil {
		return err
	}
	type heldLot struct {
		lotID     int64
		heldAmt   float64
		expiresAt time.Time
		totalHeld float64
	}
	var holds []heldLot
	totalHeldFromLots := 0.0
	for rows.Next() {
		var h heldLot
		if err := rows.Scan(&h.lotID, &h.heldAmt, &h.expiresAt, &h.totalHeld); err != nil {
			_ = rows.Close()
			return err
		}
		h.heldAmt = rhRound6(h.heldAmt)
		totalHeldFromLots = rhRound6(totalHeldFromLots + h.heldAmt)
		holds = append(holds, h)
	}
	if err := rows.Close(); err != nil {
		return err
	}

	type expiredRelease struct {
		lotID int64
		amt   float64
	}
	var expiredReleases []expiredRelease
	usedFromHold := math.Min(reserved, actual)
	newDebt := debt

	for _, h := range holds {
		consumedHere := rhRound6(math.Min(usedFromHold, h.heldAmt))
		usedFromHold = rhRound6(usedFromHold - consumedHere)
		unusedHere := rhRound6(h.heldAmt - consumedHere)

		returnToLot := 0.0
		var markExpired any
		remainingLotHeld := rhRound6(math.Max(0, h.totalHeld-h.heldAmt))
		if !h.expiresAt.After(now) {
			if unusedHere > 0 {
				expiredReleases = append(expiredReleases, expiredRelease{lotID: h.lotID, amt: unusedHere})
			}
			if remainingLotHeld == 0 {
				markExpired = now
			}
		} else if unusedHere > 0 {
			payDebt := math.Min(newDebt, unusedHere)
			newDebt = rhRound6(newDebt - payDebt)
			returnToLot = rhRound6(unusedHere - payDebt)
		}

		if _, err := tx.ExecContext(ctx,
			`UPDATE runninghub_credit_lots
			 SET remaining = remaining + $2,
			     held = GREATEST(held - $3, 0),
			     expired_at = COALESCE(expired_at, $4)
			 WHERE id = $1`,
			h.lotID, returnToLot, h.heldAmt, markExpired); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM runninghub_task_lot_holds WHERE task_id = $1`, taskID); err != nil {
		return err
	}

	// Handle legacy pre-275 tasks that reserved credits without lot-hold records.
	unbackedHold := rhRound6(math.Max(0, reserved-totalHeldFromLots))
	if unbackedHold > 0 {
		unbackedUnused := rhRound6(math.Max(0, unbackedHold-usedFromHold))
		if unbackedUnused > 0 {
			payDebt := math.Min(newDebt, unbackedUnused)
			newDebt = rhRound6(newDebt - payDebt)
			lotRem := rhRound6(unbackedUnused - payDebt)
			if lotRem > 0 {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO runninghub_credit_lots(user_id, source, order_id, points, remaining, held, expires_at, created_at)
					 VALUES($1, 'migration', $2, $3, $3, 0, $4, $5)`,
					userID, "legacy-release:"+taskID, lotRem, now.Add(RunningHubCreditValidityDays*24*time.Hour), now); err != nil {
					return err
				}
			}
		}
	}

	// If actual exceeded reserved, deduct the extra from unexpired lots, then debt.
	if actual > reserved {
		extra := rhRound6(actual - reserved)
		deducted, err := deductFromUnexpiredLotsTx(ctx, tx, userID, extra, now)
		if err != nil {
			return err
		}
		shortfall := rhRound6(extra - deducted)
		newDebt = rhRound6(newDebt + shortfall)
	}

	runningBal := curBal
	if reserved > 0 {
		runningBal = rhRound6(runningBal + reserved)
		if err := insertLedgerTx(ctx, tx, userID, taskID, RHLedgerOpRelease, reserved, runningBal, "release:"+taskID, "", now); err != nil {
			return err
		}
	}
	if actual > 0 {
		runningBal = rhRound6(runningBal - actual)
		if err := insertLedgerTx(ctx, tx, userID, taskID, RHLedgerOpCapture, -actual, runningBal, "capture:"+taskID, "", now); err != nil {
			return err
		}
	}
	for _, er := range expiredReleases {
		runningBal = rhRound6(runningBal - er.amt)
		reqID := fmt.Sprintf("expire:task:%s:lot:%d", taskID, er.lotID)
		if err := insertLedgerTx(ctx, tx, userID, taskID, RHLedgerOpExpire, -er.amt, runningBal, reqID, "held lot expired during task", now); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, runningBal, newDebt); err != nil {
		return err
	}
	return nil
}

func (s *RunningHubService) ListCreditLedger(ctx context.Context, userID int64, limit, offset int) ([]RunningHubCreditLedgerEntry, int, error) {
	if s.db == nil {
		return nil, 0, ErrRunningHubNoDB
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	var total int
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runninghub_credit_ledger WHERE user_id = $1`, userID).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, user_id, task_id::text, op, amount, balance_after, request_id, COALESCE(note, ''), created_at
		 FROM runninghub_credit_ledger
		 WHERE user_id = $1
		 ORDER BY created_at DESC, id DESC
		 LIMIT $2 OFFSET $3`,
		userID, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []RunningHubCreditLedgerEntry{}
	for rows.Next() {
		var e RunningHubCreditLedgerEntry
		var tid sql.NullString
		if err := rows.Scan(&e.ID, &e.UserID, &tid, &e.Op, &e.Amount, &e.BalanceAfter, &e.RequestID, &e.Note, &e.CreatedAt); err != nil {
			return nil, 0, err
		}
		if tid.Valid && tid.String != "" {
			s := tid.String
			e.TaskID = &s
		}
		out = append(out, e)
	}
	return out, total, rows.Err()
}
