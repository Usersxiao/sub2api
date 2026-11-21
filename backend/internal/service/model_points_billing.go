package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// Platform text and image model calls share the AI-points balance with
// RunningHub apps. The gateway still prices every call in USD (after group
// and user multipliers); when points billing is on, that USD cost is turned
// into points at model_usd_to_cny x model_points_per_cny (1 yuan = 80 points
// by default) and debited instead of the user's USD balance.

const (
	defaultModelPointsPerCNY = 80.0
	defaultModelUSDToCNY     = 7.2
	modelPointsRateTTL       = 10 * time.Second

	RHLedgerOpModel = "model"
)

type modelPointsRate struct {
	enabled  bool
	perCNY   float64
	usdToCNY float64
}

// ModelUsagePoints converts a call's USD cost to points, rounded half-up to
// two decimals. Calls worth less than 0.005 points are free.
func ModelUsagePoints(costUSD, usdToCNY, pointsPerCNY float64) float64 {
	if costUSD <= 0 || usdToCNY <= 0 || pointsPerCNY <= 0 || math.IsNaN(costUSD) || math.IsInf(costUSD, 0) {
		return 0
	}
	return math.Floor(costUSD*usdToCNY*pointsPerCNY*100+0.5) / 100
}

func loadModelPointsRate(ctx context.Context, q sqlQueryExecer) (modelPointsRate, error) {
	r := modelPointsRate{perCNY: defaultModelPointsPerCNY, usdToCNY: defaultModelUSDToCNY}
	err := q.QueryRowContext(ctx,
		`SELECT COALESCE(model_points_enabled, false), COALESCE(model_points_per_cny, 80), COALESCE(model_usd_to_cny, 7.2)
		   FROM runninghub_settings WHERE id = 1`).Scan(&r.enabled, &r.perCNY, &r.usdToCNY)
	if errors.Is(err, sql.ErrNoRows) {
		return modelPointsRate{}, nil
	}
	if err != nil {
		// Installations without the RunningHub tables keep USD billing.
		if strings.Contains(err.Error(), "does not exist") {
			return modelPointsRate{}, nil
		}
		return modelPointsRate{}, err
	}
	if r.perCNY <= 0 {
		r.perCNY = defaultModelPointsPerCNY
	}
	if r.usdToCNY <= 0 {
		r.usdToCNY = defaultModelUSDToCNY
	}
	return r, nil
}

// DebitModelUsagePointsTx bills one settled model call in points inside the
// caller's usage-billing transaction. inPoints reports whether points billing
// is on; when it is off the caller debits USD balance as before. Spending
// beyond the remaining lots becomes debt, the same as an over-hold capture.
func DebitModelUsagePointsTx(ctx context.Context, tx *sql.Tx, userID int64, costUSD float64, requestID, note string) (points float64, inPoints bool, err error) {
	rate, err := loadModelPointsRate(ctx, tx)
	if err != nil {
		return 0, false, fmt.Errorf("load model points rate: %w", err)
	}
	if !rate.enabled {
		return 0, false, nil
	}
	points = ModelUsagePoints(costUSD, rate.usdToCNY, rate.perCNY)
	if points <= 0 {
		return 0, true, nil
	}
	now := time.Now().UTC()
	curBal, debt, err := ensureUserCreditsLockedTx(ctx, tx, userID)
	if err != nil {
		return 0, true, err
	}
	var existing float64
	if err := tx.QueryRowContext(ctx, `SELECT balance_after FROM runninghub_credit_ledger WHERE request_id = $1`, requestID).Scan(&existing); err == nil {
		return points, true, nil
	}
	curBal, _, err = expireUserLotsLockedTx(ctx, tx, userID, curBal, debt, now)
	if err != nil {
		return 0, true, err
	}
	deducted, err := deductFromUnexpiredLotsTx(ctx, tx, userID, points, now)
	if err != nil {
		return 0, true, err
	}
	newDebt := rhRound6(debt + points - deducted)
	newBal := rhRound6(curBal - points)
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_user_credits SET rh_credits = $2, debt = $3, updated_at = NOW() WHERE user_id = $1`,
		userID, newBal, newDebt); err != nil {
		return 0, true, err
	}
	if err := insertLedgerTx(ctx, tx, userID, "", RHLedgerOpModel, -points, newBal, requestID, note, now); err != nil {
		return 0, true, err
	}
	return points, true, nil
}

// ModelPointsGate answers the pre-call admission question while points
// billing is on: does the user have points left?
type ModelPointsGate interface {
	ModelPointsAdmission(ctx context.Context, userID int64) (enabled bool, hasPoints bool, err error)
	ModelPointsEnabled(ctx context.Context) bool
}

// ErrInsufficientPoints keeps the balance error's code so existing clients and
// error classification treat it the same way.
var ErrInsufficientPoints = infraerrors.BadRequest("INSUFFICIENT_BALANCE", "insufficient balance: 积分余额不足，请先购买积分")

type modelPointsRateCache struct {
	mu      sync.Mutex
	rate    modelPointsRate
	expires time.Time
}

func (c *modelPointsRateCache) get(ctx context.Context, db *sql.DB) (modelPointsRate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().Before(c.expires) {
		return c.rate, nil
	}
	r, err := loadModelPointsRate(ctx, db)
	if err != nil {
		return modelPointsRate{}, err
	}
	c.rate, c.expires = r, time.Now().Add(modelPointsRateTTL)
	return r, nil
}

// ModelPointsEnabled implements ModelPointsGate.
func (s *RunningHubService) ModelPointsEnabled(ctx context.Context) bool {
	if s.db == nil {
		return false
	}
	rate, err := s.modelPointsRate.get(ctx, s.db)
	return err == nil && rate.enabled
}

// ModelPointsAdmission implements ModelPointsGate.
func (s *RunningHubService) ModelPointsAdmission(ctx context.Context, userID int64) (bool, bool, error) {
	if s.db == nil {
		return false, false, nil
	}
	rate, err := s.modelPointsRate.get(ctx, s.db)
	if err != nil || !rate.enabled {
		return false, false, err
	}
	bal, err := sumUnexpiredRemainingTx(ctx, s.db, userID, s.nowUTC())
	if err != nil {
		return true, false, err
	}
	var debt float64
	_ = s.db.QueryRowContext(ctx, `SELECT COALESCE(debt, 0) FROM runninghub_user_credits WHERE user_id = $1`, userID).Scan(&debt)
	return true, bal-debt > 0, nil
}

// ModelUsagePointsNote describes a model call in the points ledger.
func ModelUsagePointsNote(model string, inputTokens, outputTokens, imageCount int) string {
	model = strings.TrimSpace(model)
	if model == "" {
		model = "模型调用"
	}
	if imageCount > 0 {
		return fmt.Sprintf("图片生成：%s · %d 张", model, imageCount)
	}
	return fmt.Sprintf("文本模型：%s · 输入 %d / 输出 %d tokens", model, inputTokens, outputTokens)
}

var defaultModelPointsGate atomic.Pointer[ModelPointsGate]

// SetDefaultModelPointsGate registers the gate used by request-level balance
// checks (API key authentication) that sit outside the billing cache.
func SetDefaultModelPointsGate(g ModelPointsGate) {
	if g == nil {
		defaultModelPointsGate.Store(nil)
		return
	}
	defaultModelPointsGate.Store(&g)
}

// ModelPointsBalanceGate decides the balance precondition of a model request:
// with points billing on, the user needs points left and the USD balance is
// irrelevant. decided is false when points billing is off (or unknown), in
// which case the caller applies its USD balance check.
func ModelPointsBalanceGate(ctx context.Context, userID int64) (decided bool, allowed bool) {
	p := defaultModelPointsGate.Load()
	if p == nil {
		return false, false
	}
	enabled, has, err := (*p).ModelPointsAdmission(ctx, userID)
	if err != nil || !enabled {
		return false, false
	}
	return true, has
}
