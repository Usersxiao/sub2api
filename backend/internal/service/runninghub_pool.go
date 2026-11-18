package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"
)

// ── Account management ────────────────────────────────────────────────────────

func (s *RunningHubService) decryptAccountKey(enc []byte, legacyPlain string) (string, error) {
	if len(enc) > 0 {
		if s.cipher == nil {
			return "", errRHCipherKeyInvalid
		}
		return s.cipher.Decrypt(enc)
	}
	if strings.TrimSpace(legacyPlain) != "" {
		return strings.TrimSpace(legacyPlain), nil
	}
	return "", errors.New("RunningHub account has no API key")
}

// MigrateAccountKeys encrypts any legacy plaintext api_key rows into api_key_enc,
// verifies round-trip decryption, populates api_key_last4, and clears api_key.
func (s *RunningHubService) MigrateAccountKeys(ctx context.Context) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	if s.cipher == nil {
		return errRHCipherKeyInvalid
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, COALESCE(api_key, '')
		 FROM runninghub_accounts
		 WHERE (api_key_enc IS NULL OR octet_length(api_key_enc) = 0)
		   AND COALESCE(api_key, '') <> ''`)
	if err != nil {
		return err
	}
	type pendingRow struct {
		id  int64
		key string
	}
	var pending []pendingRow
	for rows.Next() {
		var r pendingRow
		if err := rows.Scan(&r.id, &r.key); err != nil {
			_ = rows.Close()
			return err
		}
		pending = append(pending, r)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, r := range pending {
		plain := strings.TrimSpace(r.key)
		enc, err := s.cipher.Encrypt(plain)
		if err != nil {
			return fmt.Errorf("encrypt account %d key: %w", r.id, err)
		}
		roundTrip, err := s.cipher.Decrypt(enc)
		if err != nil || roundTrip != plain {
			return fmt.Errorf("verify encrypted account %d key failed", r.id)
		}
		if _, err := s.db.ExecContext(ctx,
			`UPDATE runninghub_accounts
			 SET api_key_enc = $2, api_key_last4 = $3, api_key = '', updated_at = NOW()
			 WHERE id = $1`,
			r.id, enc, rhKeyLast4(plain)); err != nil {
			return err
		}
	}
	return nil
}

func (s *RunningHubService) ListAccounts(ctx context.Context) ([]RunningHubAccount, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	sevenDaysAgo := s.nowUTC().Add(-7 * 24 * time.Hour)
	rows, err := s.db.QueryContext(ctx,
		`SELECT a.id, a.name, a.tier, COALESCE(a.api_key_last4, ''), COALESCE(a.api_key, ''),
		        a.max_concurrency, a.enabled, a.in_flight, COALESCE(a.upstream_task_counts, 0),
		        a.point_balance, a.point_checked_at, COALESCE(a.member_plan, ''),
		        a.member_expires_at, COALESCE(a.paused_reason, ''),
		        COALESCE((SELECT SUM(COALESCE(t.upstream_points, t.actual_rh, 0))
		                  FROM runninghub_tasks t
		                  WHERE t.account_id = a.id AND t.settled_at >= $1), 0)
		 FROM runninghub_accounts a
		 ORDER BY a.member_expires_at ASC NULLS LAST, a.id ASC`, sevenDaysAgo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubAccount{}
	for rows.Next() {
		var a RunningHubAccount
		var legacyPlain string
		var pb sql.NullFloat64
		var pcAt, expAt sql.NullTime
		if err := rows.Scan(
			&a.ID, &a.Name, &a.Tier, &a.APIKeyLast4, &legacyPlain,
			&a.MaxConcurrency, &a.Enabled, &a.InFlight, &a.UpstreamTaskCounts,
			&pb, &pcAt, &a.MemberPlan, &expAt, &a.PausedReason, &a.SevenDayPoints,
		); err != nil {
			return nil, err
		}
		if a.APIKeyLast4 == "" && legacyPlain != "" {
			a.APIKeyLast4 = rhKeyLast4(legacyPlain)
		}
		if pb.Valid {
			v := pb.Float64
			a.PointBalance = &v
		}
		if pcAt.Valid {
			tm := pcAt.Time
			a.PointCheckedAt = &tm
		}
		if expAt.Valid {
			tm := expAt.Time
			a.MemberExpiresAt = &tm
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

type RunningHubAccountCreate struct {
	Name            string     `json:"name"`
	Tier            string     `json:"tier"`
	APIKey          string     `json:"api_key"`
	MaxConcurrency  int        `json:"max_concurrency"`
	MemberPlan      string     `json:"member_plan,omitempty"`
	MemberExpiresAt *time.Time `json:"member_expires_at,omitempty"`
	PointBalance    *float64   `json:"point_balance,omitempty"`
}

func (s *RunningHubService) AddAccount(ctx context.Context, name, tier, key string, maxConc int) (int64, error) {
	return s.CreateAccount(ctx, RunningHubAccountCreate{
		Name:           name,
		Tier:           tier,
		APIKey:         key,
		MaxConcurrency: maxConc,
	})
}

func (s *RunningHubService) CreateAccount(ctx context.Context, in RunningHubAccountCreate) (int64, error) {
	if s.db == nil {
		return 0, ErrRunningHubNoDB
	}
	tier := strings.TrimSpace(in.Tier)
	if tier == "" {
		tier = RunningHubTierConsumer
	}
	if tier != RunningHubTierConsumer && tier != RunningHubTierEnterprise {
		return 0, errors.New("tier must be consumer or enterprise")
	}
	key := strings.TrimSpace(in.APIKey)
	if key == "" {
		return 0, errors.New("api_key is required")
	}
	if s.cipher == nil {
		return 0, errRHCipherKeyInvalid
	}
	enc, err := s.cipher.Encrypt(key)
	if err != nil {
		return 0, err
	}
	maxConc := in.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 3
	}
	var checkedAt *time.Time
	if in.PointBalance != nil {
		now := s.nowUTC()
		checkedAt = &now
	}
	var id int64
	err = s.db.QueryRowContext(ctx,
		`INSERT INTO runninghub_accounts(
		     name, tier, api_key, api_key_enc, api_key_last4, max_concurrency,
		     member_plan, member_expires_at, point_balance, point_checked_at
		 )
		 VALUES($1, $2, '', $3, $4, $5, $6, $7, $8, $9) RETURNING id`,
		strings.TrimSpace(in.Name), tier, enc, rhKeyLast4(key), maxConc,
		strings.TrimSpace(in.MemberPlan), in.MemberExpiresAt, in.PointBalance, checkedAt).Scan(&id)
	return id, err
}

type RunningHubAccountUpdate struct {
	Name            *string    `json:"name"`
	MaxConcurrency  *int       `json:"max_concurrency"`
	Enabled         *bool      `json:"enabled"`
	APIKey          *string    `json:"api_key"`
	MemberPlan      *string    `json:"member_plan"`
	MemberExpiresAt *time.Time `json:"member_expires_at"`
	PausedReason    *string    `json:"paused_reason"`
	PointBalance    *float64   `json:"point_balance"`
}

func (s *RunningHubService) UpdateAccount(ctx context.Context, id int64, u RunningHubAccountUpdate) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	if u.MaxConcurrency != nil && *u.MaxConcurrency <= 0 {
		return errors.New("max_concurrency must be positive")
	}
	var encKey []byte
	var last4 *string
	clearPlain := false
	if u.APIKey != nil {
		trimmed := strings.TrimSpace(*u.APIKey)
		if trimmed != "" {
			if s.cipher == nil {
				return errRHCipherKeyInvalid
			}
			enc, err := s.cipher.Encrypt(trimmed)
			if err != nil {
				return err
			}
			encKey = enc
			l4 := rhKeyLast4(trimmed)
			last4 = &l4
			clearPlain = true
		}
	}
	var checkedAt *time.Time
	if u.PointBalance != nil {
		now := s.nowUTC()
		checkedAt = &now
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE runninghub_accounts SET
		   name              = COALESCE($2, name),
		   max_concurrency   = COALESCE($3, max_concurrency),
		   enabled           = COALESCE($4, enabled),
		   api_key_enc       = COALESCE($5, api_key_enc),
		   api_key_last4     = COALESCE($6, api_key_last4),
		   api_key           = CASE WHEN $7 THEN '' ELSE api_key END,
		   member_plan       = COALESCE($8, member_plan),
		   member_expires_at = COALESCE($9, member_expires_at),
		   paused_reason     = COALESCE($10, paused_reason),
		   point_balance     = COALESCE($11, point_balance),
		   point_checked_at  = COALESCE($12, point_checked_at),
		   updated_at        = NOW()
		 WHERE id = $1`,
		id, u.Name, u.MaxConcurrency, u.Enabled, encKey, last4, clearPlain,
		u.MemberPlan, u.MemberExpiresAt, u.PausedReason, u.PointBalance, checkedAt)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrRunningHubNotFound
	}
	if u.PausedReason != nil && strings.TrimSpace(*u.PausedReason) == "" {
		s.notifyDispatcher()
	}
	return nil
}

// DeleteAccount soft-disables an account so historical task rows keep their FK.
func (s *RunningHubService) DeleteAccount(ctx context.Context, id int64) error {
	f := false
	return s.UpdateAccount(ctx, id, RunningHubAccountUpdate{Enabled: &f})
}

type RunningHubAccountRenewal struct {
	ID                int64      `json:"id"`
	AccountID         int64      `json:"account_id"`
	MemberPlan        string     `json:"member_plan"`
	PointsPurchased   float64    `json:"points_purchased"`
	CostCNY           float64    `json:"cost_cny"`
	ExpiredLossPoints float64    `json:"expired_loss_points"`
	ExpiresAt         *time.Time `json:"expires_at,omitempty"`
	Note              string     `json:"note"`
	CreatedAt         time.Time  `json:"created_at"`
}

func (s *RunningHubService) AddAccountRenewal(ctx context.Context, r RunningHubAccountRenewal) (RunningHubAccountRenewal, error) {
	if s.db == nil {
		return RunningHubAccountRenewal{}, ErrRunningHubNoDB
	}
	if r.AccountID <= 0 || r.PointsPurchased < 0 || r.CostCNY < 0 {
		return RunningHubAccountRenewal{}, fmt.Errorf("%w: invalid renewal input", ErrRunningHubInvalidInput)
	}
	now := s.nowUTC()
	if r.ExpiresAt == nil {
		exp := now.Add(31 * 24 * time.Hour)
		r.ExpiresAt = &exp
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunningHubAccountRenewal{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var curBal sql.NullFloat64
	var curExp sql.NullTime
	if err := tx.QueryRowContext(ctx,
		`SELECT point_balance, member_expires_at FROM runninghub_accounts WHERE id = $1 FOR UPDATE`,
		r.AccountID).Scan(&curBal, &curExp); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return RunningHubAccountRenewal{}, ErrRunningHubNotFound
		}
		return RunningHubAccountRenewal{}, err
	}
	// If previous cycle expired with leftover points and caller didn't explicitly specify loss, record expired loss.
	if r.ExpiredLossPoints == 0 && curExp.Valid && !curExp.Time.After(now) && curBal.Valid && curBal.Float64 > 0 {
		r.ExpiredLossPoints = curBal.Float64
	}
	newBal := r.PointsPurchased
	if curExp.Valid && curExp.Time.After(now) && curBal.Valid && curBal.Float64 > 0 {
		newBal += curBal.Float64
	}
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO runninghub_account_renewals(
		     account_id, member_plan, points_purchased, cost_cny, expired_loss_points, expires_at, note, created_at
		 )
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8)
		 RETURNING id, created_at`,
		r.AccountID, strings.TrimSpace(r.MemberPlan), r.PointsPurchased, r.CostCNY,
		r.ExpiredLossPoints, r.ExpiresAt, strings.TrimSpace(r.Note), now,
	).Scan(&r.ID, &r.CreatedAt); err != nil {
		return RunningHubAccountRenewal{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_accounts
		 SET member_plan       = CASE WHEN $2::text <> '' THEN $2::text ELSE member_plan END,
		     member_expires_at = $3,
		     point_balance     = $4::numeric,
		     point_checked_at  = $5,
		     paused_reason     = CASE WHEN paused_reason = '积分不足' THEN '' ELSE paused_reason END,
		     updated_at        = $5
		 WHERE id = $1`,
		r.AccountID, strings.TrimSpace(r.MemberPlan), r.ExpiresAt, newBal, now); err != nil {
		return RunningHubAccountRenewal{}, err
	}
	if err := tx.Commit(); err != nil {
		return RunningHubAccountRenewal{}, err
	}
	s.notifyDispatcher()
	return r, nil
}

func (s *RunningHubService) ListAccountRenewals(ctx context.Context, accountID int64) ([]RunningHubAccountRenewal, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	q := `SELECT id, account_id, member_plan, points_purchased, cost_cny, expired_loss_points, expires_at, note, created_at
	      FROM runninghub_account_renewals`
	var args []any
	if accountID > 0 {
		q += ` WHERE account_id = $1`
		args = append(args, accountID)
	}
	q += ` ORDER BY created_at DESC, id DESC LIMIT 200`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubAccountRenewal{}
	for rows.Next() {
		var r RunningHubAccountRenewal
		var exp sql.NullTime
		if err := rows.Scan(&r.ID, &r.AccountID, &r.MemberPlan, &r.PointsPurchased, &r.CostCNY, &r.ExpiredLossPoints, &exp, &r.Note, &r.CreatedAt); err != nil {
			return nil, err
		}
		if exp.Valid {
			tm := exp.Time
			r.ExpiresAt = &tm
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ── Pool scheduling (§3.5) ────────────────────────────────────────────────────

func (s *RunningHubService) enabledTiers(ctx context.Context) ([]string, error) {
	st, err := s.GetSettings(ctx)
	if err != nil {
		return nil, err
	}
	var tiers []string
	if st.ConsumerEnabled {
		tiers = append(tiers, RunningHubTierConsumer)
	}
	if st.EnterpriseEnabled {
		tiers = append(tiers, RunningHubTierEnterprise)
	}
	if len(tiers) == 0 {
		return nil, errors.New("RunningHub is disabled: no account tier is enabled")
	}
	return tiers, nil
}

func (s *RunningHubService) countActivePoolCapacity(ctx context.Context) (accounts int, totalConcurrency int, err error) {
	tiers, err := s.enabledTiers(ctx)
	if err != nil {
		return 0, 0, err
	}
	now := s.nowUTC()
	err = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(SUM(max_concurrency), 0)
		 FROM runninghub_accounts
		 WHERE enabled
		   AND tier = ANY($1)
		   AND COALESCE(paused_reason, '') = ''
		   AND (member_expires_at IS NULL OR member_expires_at > $2)`,
		pq.Array(tiers), now,
	).Scan(&accounts, &totalConcurrency)
	return accounts, totalConcurrency, err
}

func (s *RunningHubService) pickAccount(ctx context.Context, exclude []int64) (rhAccountRow, error) {
	return s.pickAccountForPoints(ctx, exclude, 0)
}

// pickAccountForPoints reserves a concurrency slot on the best eligible account (§3.5):
// 1. enabled, unpaused, unexpired;
// 2. in_flight < max_concurrency (and upstream external occupancy < max_concurrency);
// 3. cached point_balance is NULL or >= estUpstreamPoints;
// 4. ordered by earliest member_expires_at first, then lowest load ratio, then least-recently-picked.
func (s *RunningHubService) pickAccountForPoints(ctx context.Context, exclude []int64, estUpstreamPoints float64) (rhAccountRow, error) {
	tiers, err := s.enabledTiers(ctx)
	if err != nil {
		return rhAccountRow{}, err
	}
	if exclude == nil {
		exclude = []int64{}
	}
	now := s.nowUTC()
	for _, tier := range tiers {
		var a rhAccountRow
		var enc []byte
		var legacyPlain string
		err := s.db.QueryRowContext(ctx,
			`WITH picked AS (
			   SELECT id FROM runninghub_accounts
			   WHERE enabled
			     AND tier = $1
			     AND COALESCE(paused_reason, '') = ''
			     AND (member_expires_at IS NULL OR member_expires_at > $3)
			     AND in_flight < max_concurrency
			     AND (COALESCE(upstream_task_counts, 0) <= in_flight OR COALESCE(upstream_task_counts, 0) < max_concurrency)
			     AND (point_balance IS NULL OR point_balance >= $4)
			     AND NOT (id = ANY($2))
			   ORDER BY
			     member_expires_at ASC NULLS LAST,
			     GREATEST(in_flight, COALESCE(upstream_task_counts, 0))::float / max_concurrency ASC,
			     last_picked_at NULLS FIRST,
			     id ASC
			   FOR UPDATE SKIP LOCKED LIMIT 1
			 )
			 UPDATE runninghub_accounts ra
			 SET in_flight = ra.in_flight + 1, last_picked_at = $3, updated_at = $3
			 FROM picked
			 WHERE ra.id = picked.id
			 RETURNING ra.id, ra.name, ra.tier, ra.api_key_enc, COALESCE(ra.api_key, ''), COALESCE(ra.api_key_last4, ''), ra.max_concurrency, ra.enabled, ra.in_flight`,
			tier, pq.Array(exclude), now, estUpstreamPoints).
			Scan(&a.ID, &a.Name, &a.Tier, &enc, &legacyPlain, &a.APIKeyLast4, &a.MaxConcurrency, &a.Enabled, &a.InFlight)
		if err == nil {
			key, kerr := s.decryptAccountKey(enc, legacyPlain)
			if kerr != nil {
				s.releaseAccount(ctx, a.ID)
				return rhAccountRow{}, kerr
			}
			a.APIKey = key
			return a, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return rhAccountRow{}, err
		}
	}
	return rhAccountRow{}, ErrRunningHubPoolBusy
}

func (s *RunningHubService) markAccountInsufficientBalance(ctx context.Context, accountID int64) {
	if s.db == nil || accountID <= 0 {
		return
	}
	s.metrics.code605.Add(1)
	now := s.nowUTC()
	_, _ = s.db.ExecContext(context.WithoutCancel(ctx),
		`UPDATE runninghub_accounts
		 SET paused_reason = '积分不足', updated_at = $2
		 WHERE id = $1`, accountID, now)
}

// SyncAccountStatus queries /uc/openapi/accountStatus for one account and updates cached balance & occupancy (§3.5).
func (s *RunningHubService) SyncAccountStatus(ctx context.Context, accountID int64) error {
	if s.db == nil || accountID <= 0 {
		return ErrRunningHubNoDB
	}
	var enc []byte
	var legacyPlain string
	var inFlight int
	err := s.db.QueryRowContext(ctx,
		`SELECT api_key_enc, COALESCE(api_key, ''), in_flight FROM runninghub_accounts WHERE id = $1`, accountID).
		Scan(&enc, &legacyPlain, &inFlight)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRunningHubNotFound
	}
	if err != nil {
		return err
	}
	key, err := s.decryptAccountKey(enc, legacyPlain)
	if err != nil {
		return err
	}
	st, err := s.fetchAccountStatus(ctx, key)
	if err != nil {
		return err
	}
	now := s.nowUTC()
	if st.CurrentTaskCounts > inFlight {
		s.metrics.externalOccupancy.Add(1)
	}
	_, err = s.db.ExecContext(ctx,
		`UPDATE runninghub_accounts
		 SET point_balance        = $2::numeric,
		     point_checked_at     = $3,
		     upstream_task_counts = $4,
		     paused_reason        = CASE WHEN paused_reason = '积分不足' AND $2::numeric > 0 THEN '' ELSE paused_reason END,
		     updated_at           = $3
		 WHERE id = $1`,
		accountID, st.RemainPoint, now, st.CurrentTaskCounts)
	return err
}

func (s *RunningHubService) SyncAllAccountStatuses(ctx context.Context) {
	if s.db == nil {
		return
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM runninghub_accounts WHERE enabled`)
	if err != nil {
		return
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	_ = rows.Close()
	for _, id := range ids {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		_ = s.SyncAccountStatus(cctx, id)
		cancel()
	}
}

func (s *RunningHubService) anyAccount(ctx context.Context) (rhAccountRow, error) {
	var a rhAccountRow
	var enc []byte
	var legacyPlain string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, tier, api_key_enc, COALESCE(api_key, ''), COALESCE(api_key_last4, ''), max_concurrency, enabled, in_flight
		 FROM runninghub_accounts WHERE enabled
		 ORDER BY (tier = 'consumer') DESC, in_flight, id LIMIT 1`).
		Scan(&a.ID, &a.Name, &a.Tier, &enc, &legacyPlain, &a.APIKeyLast4, &a.MaxConcurrency, &a.Enabled, &a.InFlight)
	if errors.Is(err, sql.ErrNoRows) {
		return a, errors.New("no enabled RunningHub account")
	}
	if err != nil {
		return a, err
	}
	key, err := s.decryptAccountKey(enc, legacyPlain)
	if err != nil {
		return a, err
	}
	a.APIKey = key
	return a, nil
}

func (s *RunningHubService) getAccountByID(ctx context.Context, id int64) (rhAccountRow, error) {
	var a rhAccountRow
	var enc []byte
	var legacyPlain string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, tier, api_key_enc, COALESCE(api_key, ''), COALESCE(api_key_last4, ''), max_concurrency, enabled, in_flight
		 FROM runninghub_accounts WHERE id = $1`, id).
		Scan(&a.ID, &a.Name, &a.Tier, &enc, &legacyPlain, &a.APIKeyLast4, &a.MaxConcurrency, &a.Enabled, &a.InFlight)
	if err != nil {
		return a, err
	}
	key, err := s.decryptAccountKey(enc, legacyPlain)
	if err != nil {
		return a, err
	}
	a.APIKey = key
	return a, nil
}

func (s *RunningHubService) releaseAccount(ctx context.Context, id int64) {
	if id <= 0 {
		return
	}
	_, _ = s.db.ExecContext(context.WithoutCancel(ctx),
		`UPDATE runninghub_accounts SET in_flight = GREATEST(in_flight-1,0), updated_at = NOW()
		 WHERE id = $1`, id)
	s.notifyDispatcher()
}
