package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	rhStatusWaiting   = "waiting"
	rhStatusQueued    = "queued"
	rhStatusRunning   = "running"
	rhStatusSuccess   = "success"
	rhStatusSucceeded = "succeeded"
	rhStatusFailed    = "failed"
	rhStatusCancelled = "cancelled"
	rhStatusTimeout   = "timeout"

	// Tasks still unfinished after this long are cancelled and refunded (§3.3).
	rhTaskTimeout   = 6 * time.Hour
	rhSettleEvery   = 60 * time.Second
	rhExpireEvery   = 1 * time.Hour
	rhSettleBatch   = 50
	rhMaxPoolTrials = 16
)

type RunningHubSubmitRequest struct {
	Inputs map[string]any           `json:"inputs,omitempty"`
	Nodes  []RunningHubNodeOverride `json:"node_info_list,omitempty"`
	// Set by the handler from the caller's group rate; never from the client.
	// RateMultiplierPtr distinguishes an explicit 0 rate (internal test group) from unset (defaults to 1.0).
	RateMultiplier    float64  `json:"-"`
	RateMultiplierPtr *float64 `json:"-"`
}

func (r RunningHubSubmitRequest) effectiveRateMultiplier() float64 {
	if r.RateMultiplierPtr != nil && *r.RateMultiplierPtr >= 0 {
		return *r.RateMultiplierPtr
	}
	if r.RateMultiplier > 0 {
		return r.RateMultiplier
	}
	return 1.0
}

type RunningHubTask struct {
	ID             string                 `json:"id"`
	AppID          string                 `json:"app_id"`
	WorkflowName   string                 `json:"workflow_name,omitempty"`
	Status         string                 `json:"status"`
	ReservedRH     float64                `json:"reserved_rh"`
	ActualRH       *float64               `json:"actual_rh,omitempty"`
	SettleMode     string                 `json:"settle_mode,omitempty"`
	UpstreamPoints *float64               `json:"upstream_points,omitempty"`
	CostSeconds    *int                   `json:"cost_seconds,omitempty"`
	Outputs        []RunningHubOutputFile `json:"outputs,omitempty"`
	Error          string                 `json:"error,omitempty"`
	CreatedAt      time.Time              `json:"created_at"`
	SettledAt      *time.Time             `json:"settled_at,omitempty"`

	upstreamTaskID string
	accountID      int64
	apiKey         string
	userID         int64
	rateMultiplier float64
}

func rhIsTerminal(st string) bool {
	switch st {
	case rhStatusSuccess, rhStatusSucceeded, rhStatusFailed, rhStatusCancelled, rhStatusTimeout:
		return true
	}
	return false
}

// ── Submit ────────────────────────────────────────────────────────────────────

// Submit validates inputs against form_schema, holds credits from the earliest-expiring
// lots, dispatches to the account pool, and records the task.
func (s *RunningHubService) Submit(ctx context.Context, userID int64, webappID string, req RunningHubSubmitRequest) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`SELECT `+rhWorkflowCols+` FROM runninghub_workflows WHERE webapp_id = $1 AND enabled AND status = 'enabled'`, webappID))
	if errors.Is(err, sql.ErrNoRows) {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	if err != nil {
		return RunningHubTask{}, err
	}

	nodes, err := mergeRHNodes(w.NodeInfoList, w.FormSchema, w.FixedNodes, req.Inputs, req.Nodes)
	if err != nil {
		return RunningHubTask{}, err
	}

	// Verify media ownership upfront before holding credits so invalid media never touches the ledger.
	if err := s.validateNodesMediaOwnership(ctx, userID, nodes); err != nil {
		return RunningHubTask{}, err
	}

	mult := req.effectiveRateMultiplier()
	holdFactor := w.HoldFactor
	if holdFactor <= 0 {
		holdFactor = 1.2
	}
	reserved := rhRound6(w.EstimatedRH * mult * holdFactor)
	taskID := uuid.New().String()
	now := s.nowUTC()

	holdTx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunningHubTask{}, err
	}
	if err := holdCreditsTx(ctx, holdTx, userID, taskID, reserved, now); err != nil {
		_ = holdTx.Rollback()
		return RunningHubTask{}, err
	}
	if err := holdTx.Commit(); err != nil {
		return RunningHubTask{}, err
	}

	releaseHold := func() {
		bgCtx := context.WithoutCancel(ctx)
		if tx, txErr := s.db.BeginTx(bgCtx, nil); txErr == nil {
			if settleErr := settleCreditsTx(bgCtx, tx, userID, taskID, reserved, 0, s.nowUTC()); settleErr == nil {
				_ = tx.Commit()
				return
			}
			_ = tx.Rollback()
		}
	}

	accessPwd, err := s.decryptWorkflowPassword(w)
	if err != nil {
		releaseHold()
		return RunningHubTask{}, err
	}

	a, upID, err := s.dispatch(ctx, userID, w, nodes, accessPwd)
	if err != nil {
		releaseHold()
		return RunningHubTask{}, err
	}

	var inputsJSON any
	if req.Inputs != nil {
		inputsJSON = string(mustRHJSON(req.Inputs))
	} else if len(req.Nodes) > 0 {
		inputsJSON = string(mustRHJSON(req.Nodes))
	}

	t := RunningHubTask{
		ID: taskID, AppID: w.WebappID, WorkflowName: w.Name, Status: rhStatusQueued,
		ReservedRH: reserved, CreatedAt: now,
	}
	_, err = s.db.ExecContext(context.WithoutCancel(ctx),
		`INSERT INTO runninghub_tasks(id, user_id, account_id, upstream_task_id, app_id, reserved_rh, rate_multiplier, status, inputs_json, created_at)
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10)`,
		t.ID, userID, a.ID, upID, w.WebappID, reserved, mult, t.Status, inputsJSON, t.CreatedAt)
	if err != nil {
		_, _ = s.upstreamPost(context.WithoutCancel(ctx), "/task/openapi/cancel", a.APIKey,
			map[string]any{"apiKey": a.APIKey, "taskId": upID})
		s.releaseAccount(ctx, a.ID)
		releaseHold()
		return RunningHubTask{}, err
	}
	return t, nil
}

func (s *RunningHubService) validateNodesMediaOwnership(ctx context.Context, userID int64, nodes []rhNode) error {
	for _, n := range nodes {
		v, _ := n["fieldValue"].(string)
		if !strings.HasPrefix(v, rhMediaPrefix) {
			continue
		}
		mediaID := strings.TrimPrefix(v, rhMediaPrefix)
		if _, err := uuid.Parse(mediaID); err != nil {
			return fmt.Errorf("%w: invalid media reference %q", ErrRunningHubInvalidInput, mediaID)
		}
		if err := s.checkMediaAccess(ctx, userID, mediaID); err != nil {
			return fmt.Errorf("%w: %v", ErrRunningHubInvalidInput, err)
		}
	}
	return nil
}

// dispatch submits to the pool, rotating to the next account whenever one
// reports 421 (queue full) or 605 (insufficient balance). On success the account
// slot stays reserved until the task settles.
func (s *RunningHubService) dispatch(ctx context.Context, userID int64, w RunningHubWorkflow, nodes []rhNode, accessPassword string) (rhAccountRow, string, error) {
	var tried []int64
	for i := 0; i < rhMaxPoolTrials; i++ {
		a, err := s.pickAccount(ctx, tried)
		if err != nil {
			return a, "", err
		}
		tried = append(tried, a.ID)

		attempt := cloneRHNodes(nodes)
		if err := s.resolveMediaRefs(ctx, userID, a, attempt); err != nil {
			s.releaseAccount(ctx, a.ID)
			if errors.Is(err, errRHQueueMaxed) || errors.Is(err, errRHInsufficientBalance) {
				continue
			}
			return a, "", err
		}
		body := map[string]any{"apiKey": a.APIKey, "webappId": w.WebappID, "nodeInfoList": attempt}
		if w.InstanceType != "" {
			body["instanceType"] = w.InstanceType
		}
		if accessPassword != "" {
			body["accessPassword"] = accessPassword
		}
		env, err := s.upstreamPost(ctx, "/task/openapi/ai-app/run", a.APIKey, body)
		if errors.Is(err, errRHQueueMaxed) || errors.Is(err, errRHInsufficientBalance) {
			s.releaseAccount(ctx, a.ID)
			continue
		}
		if err != nil {
			s.releaseAccount(ctx, a.ID)
			return a, "", err
		}
		var data struct {
			TaskID string `json:"taskId"`
		}
		_ = json.Unmarshal(env.Data, &data)
		if data.TaskID == "" {
			s.releaseAccount(ctx, a.ID)
			return a, "", errors.New("RunningHub returned no taskId")
		}
		return a, data.TaskID, nil
	}
	return rhAccountRow{}, "", ErrRunningHubPoolBusy
}

// ── Query / list ──────────────────────────────────────────────────────────────

const rhTaskSelect = `SELECT t.id, t.user_id, t.app_id, t.status, t.reserved_rh, t.actual_rh, t.rate_multiplier,
       COALESCE(t.settle_mode, ''), t.upstream_points, t.cost_seconds,
       t.outputs_json, COALESCE(t.error_message,''), t.created_at, t.settled_at,
       t.upstream_task_id, a.id, a.api_key_enc, COALESCE(a.api_key, ''), COALESCE(w.name,'')
  FROM runninghub_tasks t JOIN runninghub_accounts a ON a.id = t.account_id
  LEFT JOIN runninghub_workflows w ON w.webapp_id = t.app_id`

func (s *RunningHubService) scanRHTask(row interface{ Scan(...any) error }) (RunningHubTask, error) {
	var t RunningHubTask
	var outputs []byte
	var encKey []byte
	var legacyPlain string
	var upPts sql.NullFloat64
	var costSec sql.NullInt64
	err := row.Scan(
		&t.ID, &t.userID, &t.AppID, &t.Status, &t.ReservedRH, &t.ActualRH, &t.rateMultiplier,
		&t.SettleMode, &upPts, &costSec,
		&outputs, &t.Error, &t.CreatedAt, &t.SettledAt,
		&t.upstreamTaskID, &t.accountID, &encKey, &legacyPlain, &t.WorkflowName,
	)
	if err != nil {
		return t, err
	}
	if upPts.Valid {
		v := upPts.Float64
		t.UpstreamPoints = &v
	}
	if costSec.Valid {
		v := int(costSec.Int64)
		t.CostSeconds = &v
	}
	if len(outputs) > 0 {
		t.Outputs = parseRHOutputs(outputs).Files
	}
	if key, kerr := s.decryptAccountKey(encKey, legacyPlain); kerr == nil {
		t.apiKey = key
	}
	return t, nil
}

// Query returns the task, polling RunningHub and settling it if still open.
func (s *RunningHubService) Query(ctx context.Context, userID int64, id string) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	if _, err := uuid.Parse(id); err != nil {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	t, err := s.scanRHTask(s.db.QueryRowContext(ctx, rhTaskSelect+` WHERE t.id=$1 AND t.user_id=$2`, id, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrRunningHubNotFound
	}
	if err != nil || t.SettledAt != nil {
		return t, err
	}
	if err := s.advance(ctx, &t); err != nil {
		log.Printf("[runninghub] poll task %s: %s", t.ID, redactRHString(err.Error(), t.apiKey))
	}
	return t, nil
}

func (s *RunningHubService) ListTasks(ctx context.Context, userID int64, limit int) ([]RunningHubTask, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, rhTaskSelect+` WHERE t.user_id=$1 ORDER BY t.created_at DESC LIMIT $2`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubTask{}
	for rows.Next() {
		t, err := s.scanRHTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ── Cancel (§3.3: cancel upstream, query outputs once, bill actual × multiplier) ──

func (s *RunningHubService) Cancel(ctx context.Context, userID int64, id string) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	if _, err := uuid.Parse(id); err != nil {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	t, err := s.scanRHTask(s.db.QueryRowContext(ctx, rhTaskSelect+` WHERE t.id=$1 AND t.user_id=$2`, id, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrRunningHubNotFound
	}
	if err != nil || t.SettledAt != nil {
		return t, err
	}

	if t.upstreamTaskID != "" {
		if _, err := s.upstreamPost(ctx, "/task/openapi/cancel", t.apiKey,
			map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID}); err != nil {
			return t, err
		}
	}

	var out rhOutputs
	var upstreamPts *float64
	charge := 0.0
	if t.upstreamTaskID != "" {
		if oenv, oerr := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey,
			map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID}); oerr == nil {
			out = parseRHOutputs(oenv.Data)
			if cost, cerr := s.costInPoints(ctx, out); cerr == nil && cost != nil && *cost > 0 {
				upstreamPts = cost
				charge = rhRound6(*cost * t.rateMultiplier)
			}
		}
	}
	return t, s.settle(ctx, &t, rhStatusCancelled, &charge, upstreamPts, out, "cancelled by user")
}

// ── Settlement (§3.3) ─────────────────────────────────────────────────────────

// advance polls upstream status and settles the task if it reached a terminal state.
func (s *RunningHubService) advance(ctx context.Context, t *RunningHubTask) error {
	if s.nowUTC().Sub(t.CreatedAt) > rhTaskTimeout {
		if t.upstreamTaskID != "" && t.apiKey != "" {
			_, _ = s.upstreamPost(ctx, "/task/openapi/cancel", t.apiKey,
				map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID})
		}
		zero := 0.0
		return s.settle(ctx, t, rhStatusTimeout, &zero, nil, rhOutputs{}, "task timed out")
	}
	env, err := s.upstreamPost(ctx, "/task/openapi/status", t.apiKey,
		map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID})
	if err != nil {
		return err
	}
	var upStatus string
	_ = json.Unmarshal(env.Data, &upStatus)

	switch strings.ToUpper(upStatus) {
	case "QUEUED", "RUNNING":
		st := strings.ToLower(upStatus)
		if st != t.Status {
			t.Status = st
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET status=$1, updated_at=NOW() WHERE id=$2 AND settled_at IS NULL`, st, t.ID)
		}
		return nil

	case "SUCCESS":
		oenv, err := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey,
			map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID})
		if err != nil {
			return err // outputs not ready yet; retry on next poll
		}
		out := parseRHOutputs(oenv.Data)
		cost, err := s.costInPoints(ctx, out)
		if err != nil {
			return err
		}
		charge := 0.0
		if cost != nil {
			charge = rhRound6(*cost * t.rateMultiplier)
		} else {
			// Fallback only when upstream returned none of chargedPoint/consumeCoins/consumeMoney.
			charge = rhRound6(t.ReservedRH)
		}
		return s.settle(ctx, t, rhStatusSuccess, &charge, cost, out, "")

	case "FAILED":
		// Fetch outputs for failure reason and any upstream point deduction (§3.3: follow upstream).
		var out rhOutputs
		reason := "task failed"
		if oenv, err := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey,
			map[string]any{"apiKey": t.apiKey, "taskId": t.upstreamTaskID}); err == nil {
			out = parseRHOutputs(oenv.Data)
			if r := rhFailedReason(oenv.Data); r != "" {
				reason = redactRHString(r, t.apiKey)
			}
		} else {
			var ue *RunningHubUpstreamError
			if errors.As(err, &ue) && ue.Msg != "" {
				reason = redactRHString(ue.Msg, t.apiKey)
			}
		}
		cost, err := s.costInPoints(ctx, out)
		if err != nil {
			return err
		}
		charge := 0.0
		var upstreamPts *float64
		if cost != nil && *cost > 0 {
			upstreamPts = cost
			charge = rhRound6(*cost * t.rateMultiplier)
		} else {
			zero := 0.0
			upstreamPts = &zero
		}
		return s.settle(ctx, t, rhStatusFailed, &charge, upstreamPts, out, reason)

	default:
		return fmt.Errorf("unexpected RunningHub status %q", upStatus)
	}
}

// costInPoints converts upstream cost to points in priority order (§3.3):
//  1. chargedPoint (consumer point-plan member keys, settleMode="POINT")
//  2. consumeCoins (legacy member keys)
//  3. consumeMoney × yuan_to_coin (enterprise keys)
func (s *RunningHubService) costInPoints(ctx context.Context, out rhOutputs) (*float64, error) {
	if out.ChargedPoint != nil {
		v := rhRound6(*out.ChargedPoint)
		return &v, nil
	}
	if out.Coins != nil {
		v := rhRound6(*out.Coins)
		return &v, nil
	}
	if out.Money != nil {
		st, err := s.GetSettings(ctx)
		if err != nil {
			return nil, err
		}
		v := rhRound6(*out.Money * st.YuanToCoin)
		return &v, nil
	}
	if strings.EqualFold(out.SettleMode, "POINT") {
		z := 0.0
		return &z, nil
	}
	return nil, nil
}

// costInCoins preserves compatibility with callers/tests referencing the previous name.
func (s *RunningHubService) costInCoins(ctx context.Context, out rhOutputs) (*float64, error) {
	return s.costInPoints(ctx, out)
}

func rhFailedReason(data json.RawMessage) string {
	var obj map[string]any
	if json.Unmarshal(data, &obj) != nil {
		return ""
	}
	if fr, ok := obj["failedReason"].(map[string]any); ok {
		for _, k := range []string{"exception_message", "exception_type", "node_name"} {
			if v, _ := fr[k].(string); v != "" {
				return v
			}
		}
	}
	if s, _ := obj["failedReason"].(string); s != "" {
		return s
	}
	return ""
}

// settle finalises a task atomically once (settled_at IS NULL), updating credit lots,
// cached balance, and ledger in the same transaction, then releasing the account slot.
func (s *RunningHubService) settle(ctx context.Context, t *RunningHubTask, status string, charge *float64, upstreamPts *float64, out rhOutputs, errMsg string) error {
	ctx = context.WithoutCancel(ctx)
	actual := t.ReservedRH
	if charge != nil {
		actual = rhRound6(*charge)
	}
	now := s.nowUTC()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var outputs any
	if len(out.Raw) > 0 {
		outputs = string(out.Raw)
	}
	settleMode := out.SettleMode
	if settleMode == "" && upstreamPts != nil {
		if out.ChargedPoint != nil {
			settleMode = "POINT"
		} else if out.Coins != nil {
			settleMode = "COIN"
		} else if out.Money != nil {
			settleMode = "MONEY"
		}
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE runninghub_tasks
		 SET status = $2,
		     actual_rh = $3,
		     settle_mode = NULLIF($4, ''),
		     upstream_points = $5,
		     cost_seconds = $6,
		     consume_coins = $7,
		     consume_money = $8,
		     outputs_json = $9::jsonb,
		     error_message = NULLIF($10, ''),
		     settled_at = $11,
		     updated_at = $11
		 WHERE id = $1 AND settled_at IS NULL`,
		t.ID, status, actual, settleMode, upstreamPts, out.CostSeconds,
		out.Coins, out.Money, outputs, errMsg, now)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil // settled concurrently
	}
	if err := settleCreditsTx(ctx, tx, t.userID, t.ID, t.ReservedRH, actual, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.releaseAccount(ctx, t.accountID)

	t.Status = status
	t.ActualRH = &actual
	t.SettleMode = settleMode
	t.UpstreamPoints = upstreamPts
	t.CostSeconds = out.CostSeconds
	t.Outputs = out.Files
	t.Error = errMsg
	t.SettledAt = &now
	return nil
}

// runSettler polls open tasks every 60s and expires overdue credit lots every hour.
func (s *RunningHubService) runSettler() {
	tick := time.NewTicker(rhSettleEvery)
	defer tick.Stop()
	reconcileTick := time.NewTicker(5 * time.Minute)
	defer reconcileTick.Stop()
	expireTick := time.NewTicker(rhExpireEvery)
	defer expireTick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-reconcileTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			s.reconcileInFlight(ctx)
			cancel()
		case <-expireTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			if _, err := s.ExpireLots(ctx, s.nowUTC()); err != nil {
				log.Printf("[runninghub] expire lots: %v", err)
			}
			cancel()
		case <-tick.C:
			s.settleOpenTasks()
		}
	}
}

func (s *RunningHubService) settleOpenTasks() {
	ctx, cancel := context.WithTimeout(context.Background(), rhSettleEvery*3)
	defer cancel()
	rows, err := s.db.QueryContext(ctx,
		rhTaskSelect+` WHERE t.settled_at IS NULL ORDER BY t.created_at LIMIT $1`, rhSettleBatch)
	if err != nil {
		return
	}
	var open []RunningHubTask
	for rows.Next() {
		if t, err := s.scanRHTask(rows); err == nil {
			open = append(open, t)
		}
	}
	_ = rows.Close()
	for i := range open {
		if err := s.advance(ctx, &open[i]); err != nil {
			log.Printf("[runninghub] settle task %s: %s", open[i].ID, redactRHString(err.Error(), open[i].apiKey))
		}
	}
}
