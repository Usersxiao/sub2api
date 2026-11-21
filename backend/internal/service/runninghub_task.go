package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	rhStatusWaiting   = "waiting"
	rhStatusQueued    = "waiting"
	rhStatusRunning   = "running"
	rhStatusSuccess   = "succeeded"
	rhStatusSucceeded = "succeeded"
	rhStatusFailed    = "failed"
	rhStatusCancelled = "cancelled"
	rhStatusTimeout   = "timeout"

	rhStageWaiting   = "waiting"
	rhStageUploading = "uploading"
	rhStageRunning   = "running"
	rhStageSaving    = "saving"

	// Queue & runtime timeouts (§3.3, §3.5, §5.2).
	rhQueueTimeout       = 30 * time.Minute
	rhTaskTimeout        = 6 * time.Hour
	rhSettleEvery        = 60 * time.Second
	rhDispatchEvery      = 2 * time.Second
	rhAccountSyncEvery   = 10 * time.Minute
	rhExpireEvery        = 1 * time.Hour
	rhDriftCheckEvery    = 24 * time.Hour
	rhSettleBatch        = 50
	rhMaxPoolTrials      = 16
	rhOutputsEmptyRetry  = 3
	rhOutputsRetryDelay  = 10 * time.Second
	rhDefaultConcurrency = 5
	rhCreditEps          = 1e-6
)

// Ephemeral raw webhook secrets for tasks still waiting in queue before dispatch.
// Only SHA-256 hashes are persisted in PostgreSQL (§3.6, §3.9).
var rhPendingWebhookSecrets sync.Map // map[taskID string]rawSecret string

type RunningHubSubmitRequest struct {
	Inputs             map[string]any           `json:"inputs,omitempty"`
	Nodes              []RunningHubNodeOverride `json:"node_info_list,omitempty"`
	IdempotencyKey     string                   `json:"idempotency_key,omitempty"`
	BatchID            string                   `json:"batch_id,omitempty"`
	InputSeconds       float64                  `json:"input_seconds,omitempty"`
	PortraitAuthorized bool                     `json:"portrait_authorized,omitempty"`
	GroupID            *int64                   `json:"-"`
	// Set by the handler from the caller's group rate; never from the client.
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

type RunningHubEstimate struct {
	AppID                string  `json:"app_id"`
	EstimatedUpstreamPts float64 `json:"estimated_upstream_points"`
	EstimatedPoints      float64 `json:"estimated_points"`
	HoldPoints           float64 `json:"hold_points"`
	RateMultiplier       float64 `json:"rate_multiplier"`
	HoldFactor           float64 `json:"hold_factor"`
	EstimatedSeconds     int     `json:"estimated_seconds"`
	QueuePosition        int     `json:"queue_position"`
	EstimatedWaitSeconds int     `json:"estimated_wait_seconds"`
	AvailableCredits     float64 `json:"available_credits"`
	SufficientCredits    bool    `json:"sufficient_credits"`
}

type RunningHubTask struct {
	ID                   string                 `json:"id"`
	UserID               int64                  `json:"user_id,omitempty"`
	AppID                string                 `json:"app_id"`
	WorkflowName         string                 `json:"workflow_name,omitempty"`
	Status               string                 `json:"status"`
	Stage                string                 `json:"stage"`
	QueueState           string                 `json:"queue_state,omitempty"`
	QueuePosition        int                    `json:"queue_position,omitempty"`
	EstimatedWaitSeconds int                    `json:"estimated_wait_seconds,omitempty"`
	EstimatedSeconds     int                    `json:"estimated_seconds,omitempty"`
	ElapsedSeconds       int                    `json:"elapsed_seconds,omitempty"`
	BatchID              string                 `json:"batch_id,omitempty"`
	PortraitAuthorized   bool                   `json:"portrait_authorized,omitempty"`
	ReservedRH           float64                `json:"reserved_rh"`
	ActualRH             *float64               `json:"actual_rh,omitempty"`
	RateMultiplier       float64                `json:"rate_multiplier,omitempty"`
	SettleMode           string                 `json:"settle_mode,omitempty"`
	UpstreamPoints       *float64               `json:"upstream_points,omitempty"`
	CostSeconds          *int                   `json:"cost_seconds,omitempty"`
	Inputs               map[string]any         `json:"inputs,omitempty"`
	Outputs              []RunningHubOutputFile `json:"outputs,omitempty"`
	ErrorCode            string                 `json:"error_code,omitempty"`
	Error                string                 `json:"error,omitempty"`
	FailureReason        string                 `json:"failure_reason,omitempty"`
	MirrorPending        bool                   `json:"mirror_pending,omitempty"`
	AccountID            *int64                 `json:"account_id,omitempty"`
	AccountName          string                 `json:"account_name,omitempty"`
	CreatedAt            time.Time              `json:"created_at"`
	StartedAt            *time.Time             `json:"started_at,omitempty"`
	SettledAt            *time.Time             `json:"settled_at,omitempty"`

	upstreamTaskID string
	accountID      int64
	apiKey         string
	userID         int64
	groupID        *int64
	rateMultiplier float64
	retryCount     int
	nextAttemptAt  *time.Time
}

func normalizeRHTaskStatus(rawStatus, queueState string) string {
	switch strings.ToLower(strings.TrimSpace(rawStatus)) {
	case "waiting":
		return rhStatusWaiting
	case "queued":
		if queueState == "waiting" {
			return rhStatusWaiting
		}
		return rhStatusRunning
	case "running":
		return rhStatusRunning
	case "success", "succeeded":
		return rhStatusSucceeded
	case "failed":
		return rhStatusFailed
	case "cancelled", "canceled":
		return rhStatusCancelled
	case "timeout":
		return rhStatusTimeout
	default:
		return rawStatus
	}
}

func rhIsTerminal(st string) bool {
	switch normalizeRHTaskStatus(st, "") {
	case rhStatusSucceeded, rhStatusFailed, rhStatusCancelled, rhStatusTimeout:
		return true
	}
	return false
}

func generateWebhookSecret() (raw string, hashHex string, err error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	raw = hex.EncodeToString(buf)
	sum := sha256.Sum256([]byte(raw))
	return raw, hex.EncodeToString(sum[:]), nil
}

func hashWebhookSecret(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:])
}

// ── Media validation & estimation (§3.4, §3.7, §5.4) ─────────────────────────

func (s *RunningHubService) validateAndMeasureMediaInputs(ctx context.Context, userID int64, w RunningHubWorkflow, nodes []rhNode) (inputSeconds float64, err error) {
	fieldByNF := make(map[string]RHFormField, len(w.FormSchema.Fields))
	for _, f := range w.FormSchema.Fields {
		fieldByNF[f.Node+"\x00"+f.Field] = f
	}
	fixedNF := make(map[string]bool, len(w.FixedNodes))
	for _, fn := range w.FixedNodes {
		fixedNF[fn.NodeID+"\x00"+fn.FieldName] = true
	}

	for _, n := range nodes {
		v, _ := n["fieldValue"].(string)
		if !strings.HasPrefix(v, rhMediaPrefix) {
			continue
		}
		nf := rhNodeKey(n)
		mediaID := strings.TrimPrefix(v, rhMediaPrefix)
		m, merr := s.getMediaMeta(ctx, userID, mediaID)
		if merr != nil {
			return 0, merr
		}
		// Skip client limit checks on server-fixed default assets.
		if fixedNF[nf] {
			continue
		}
		f, hasField := fieldByNF[nf]

		// File size limits
		if w.Limits.MaxFileBytes > 0 && m.SizeBytes > w.Limits.MaxFileBytes {
			return 0, fmt.Errorf("%w: 文件大小超过上限 (%d MB)", ErrRunningHubInvalidInput, w.Limits.MaxFileBytes>>20)
		}
		if hasField && f.Limits != nil && f.Limits.MaxBytes > 0 && m.SizeBytes > f.Limits.MaxBytes {
			return 0, fmt.Errorf("%w: 字段「%s」文件大小超过上限 (%d MB)", ErrRunningHubInvalidInput, f.Label, f.Limits.MaxBytes>>20)
		}

		// Duration limits
		if m.DurationSeconds != nil && *m.DurationSeconds > 0 {
			dur := *m.DurationSeconds
			if dur > inputSeconds {
				inputSeconds = dur
			}
			if m.FileType == "audio" && w.Limits.MaxAudioSeconds > 0 && dur > w.Limits.MaxAudioSeconds+0.5 {
				return 0, fmt.Errorf("%w: 音频时长 %.1fs 超过上限 %.0fs", ErrRunningHubInvalidInput, dur, w.Limits.MaxAudioSeconds)
			}
			if m.FileType == "video" && w.Limits.MaxVideoSeconds > 0 && dur > w.Limits.MaxVideoSeconds+0.5 {
				return 0, fmt.Errorf("%w: 视频时长 %.1fs 超过上限 %.0fs", ErrRunningHubInvalidInput, dur, w.Limits.MaxVideoSeconds)
			}
			if hasField && f.Limits != nil && f.Limits.MaxSeconds > 0 && dur > f.Limits.MaxSeconds+0.5 {
				return 0, fmt.Errorf("%w: 「%s」时长 %.1fs 超过上限 %.0fs", ErrRunningHubInvalidInput, f.Label, dur, f.Limits.MaxSeconds)
			}
		}

		// Image / video edge & resolution limits
		if m.Width != nil && m.Height != nil && *m.Width > 0 && *m.Height > 0 {
			minEdge := *m.Width
			maxEdge := *m.Height
			if *m.Height < minEdge {
				minEdge = *m.Height
			}
			if *m.Width > maxEdge {
				maxEdge = *m.Width
			}
			if w.Limits.MaxResolution > 0 && maxEdge > w.Limits.MaxResolution {
				return 0, fmt.Errorf("%w: 分辨率最长边 %d 超过上限 %d", ErrRunningHubInvalidInput, maxEdge, w.Limits.MaxResolution)
			}
			if hasField && f.Limits != nil {
				if f.Limits.MinEdge > 0 && minEdge < f.Limits.MinEdge {
					return 0, fmt.Errorf("%w: 「%s」最短边 %d 小于最低要求 %d", ErrRunningHubInvalidInput, f.Label, minEdge, f.Limits.MinEdge)
				}
				if f.Limits.MaxEdge > 0 && maxEdge > f.Limits.MaxEdge {
					return 0, fmt.Errorf("%w: 「%s」最长边 %d 超过上限 %d", ErrRunningHubInvalidInput, f.Label, maxEdge, f.Limits.MaxEdge)
				}
			}
		}
	}
	return inputSeconds, nil
}

func computeWorkflowEstimate(w RunningHubWorkflow, inputSeconds float64, rate float64) (estUpstream float64, estUser float64, holdPts float64, estSec int) {
	if inputSeconds > 0 && w.Stats.PointsPerInputSecP50 > 0 {
		estUpstream = inputSeconds * w.Stats.PointsPerInputSecP50
	} else if w.Stats.PointsP50 > 0 {
		estUpstream = w.Stats.PointsP50
	} else {
		estUpstream = w.EstimatedRH
	}
	if estUpstream < 0 {
		estUpstream = 0
	}

	if inputSeconds > 0 && w.Stats.CostSecPerInputSecP50 > 0 {
		estSec = int(math.Ceil(inputSeconds * w.Stats.CostSecPerInputSecP50))
	} else if w.Stats.CostTimeP50 > 0 {
		estSec = int(math.Ceil(w.Stats.CostTimeP50))
	} else if w.AvgRunningSeconds > 0 {
		estSec = w.AvgRunningSeconds
	} else {
		estSec = 60
	}

	holdFactor := w.HoldFactor
	if holdFactor <= 0 {
		holdFactor = 1.2
	}
	estUser = rhRound6(estUpstream * rate)
	holdPts = math.Ceil(rhRound6(estUpstream*holdFactor*rate) - 1e-9)
	if holdPts < 0 {
		holdPts = 0
	}
	return estUpstream, estUser, holdPts, estSec
}

func (s *RunningHubService) estimateQueueWait(ctx context.Context, singleTaskSeconds int) (queuePos int, waitSec int) {
	if s.db == nil {
		return 0, 0
	}
	if singleTaskSeconds <= 0 {
		singleTaskSeconds = 60
	}
	var waitingCount, inFlight int
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runninghub_tasks WHERE settled_at IS NULL AND COALESCE(queue_state, 'dispatched') = 'waiting'`).
		Scan(&waitingCount)
	_, totalConc, err := s.countActivePoolCapacity(ctx)
	if err != nil || totalConc <= 0 {
		return waitingCount + 1, (waitingCount + 1) * singleTaskSeconds
	}
	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(in_flight), 0) FROM runninghub_accounts WHERE enabled`).
		Scan(&inFlight)
	if inFlight < totalConc && waitingCount == 0 {
		return 0, 0
	}
	queuePos = waitingCount + 1
	waves := int(math.Ceil(float64(queuePos) / float64(totalConc)))
	return queuePos, waves * singleTaskSeconds
}

func (s *RunningHubService) EstimateTask(ctx context.Context, userID int64, webappID string, req RunningHubSubmitRequest) (RunningHubEstimate, error) {
	if s.db == nil {
		return RunningHubEstimate{}, ErrRunningHubNoDB
	}
	w, err := s.getEnabledWorkflowByWebappID(ctx, webappID)
	if err != nil {
		return RunningHubEstimate{}, err
	}
	if !s.userAuthorizedForWorkflow(ctx, userID, w) {
		return RunningHubEstimate{}, ErrRunningHubAppUnavailable
	}
	var measuredSec float64
	if len(req.Inputs) > 0 || len(req.Nodes) > 0 {
		nodes, merr := mergeRHNodes(w.NodeInfoList, w.FormSchema, w.FixedNodes, req.Inputs, req.Nodes)
		if merr != nil {
			return RunningHubEstimate{}, merr
		}
		measuredSec, err = s.validateAndMeasureMediaInputs(ctx, userID, w, nodes)
		if err != nil {
			return RunningHubEstimate{}, err
		}
	}
	inSec := req.InputSeconds
	if measuredSec > inSec {
		inSec = measuredSec
	}
	rate := req.effectiveRateMultiplier()
	estUp, estUser, holdPts, estSec := computeWorkflowEstimate(w, inSec, rate)
	qPos, waitSec := s.estimateQueueWait(ctx, estSec)
	cred, _ := s.Credits(ctx, userID)
	return RunningHubEstimate{
		AppID:                w.WebappID,
		EstimatedUpstreamPts: rhRound6(estUp),
		EstimatedPoints:      estUser,
		HoldPoints:           holdPts,
		RateMultiplier:       rate,
		HoldFactor:           w.HoldFactor,
		EstimatedSeconds:     estSec,
		QueuePosition:        qPos,
		EstimatedWaitSeconds: waitSec,
		AvailableCredits:     cred.RH,
		SufficientCredits:    cred.RH >= 0 && cred.RH+rhCreditEps >= holdPts,
	}, nil
}

func (s *RunningHubService) checkDailySpendLimits(ctx context.Context, userID int64, addPoints float64) error {
	st, err := s.GetSettings(ctx)
	if err != nil {
		return nil
	}
	if st.DefaultUserDailyLimit <= 0 && st.DailyPlatformLimit <= 0 {
		return nil
	}
	today := s.nowUTC().Format("2006-01-02")
	if st.DefaultUserDailyLimit > 0 {
		var userSpent float64
		_ = s.db.QueryRowContext(ctx,
			`SELECT COALESCE(points, 0) FROM runninghub_spend_daily WHERE user_id = $1 AND day = $2::date`,
			userID, today).Scan(&userSpent)
		if userSpent+addPoints > st.DefaultUserDailyLimit+rhCreditEps {
			return ErrRunningHubDailyLimit
		}
	}
	if st.DailyPlatformLimit > 0 {
		var totalSpent float64
		_ = s.db.QueryRowContext(ctx,
			`SELECT COALESCE(SUM(points), 0) FROM runninghub_spend_daily WHERE day = $1::date`,
			today).Scan(&totalSpent)
		if totalSpent+addPoints > st.DailyPlatformLimit+rhCreditEps {
			return ErrRunningHubDailyLimit
		}
	}
	return nil
}

func (s *RunningHubService) recordDailySpend(ctx context.Context, userID int64, points float64) {
	if s.db == nil || userID <= 0 || points <= 0 {
		return
	}
	today := s.nowUTC().Format("2006-01-02")
	_, _ = s.db.ExecContext(context.WithoutCancel(ctx),
		`INSERT INTO runninghub_spend_daily(user_id, day, points, updated_at)
		 VALUES ($1, $2::date, $3, $4)
		 ON CONFLICT (user_id, day) DO UPDATE SET
		   points     = runninghub_spend_daily.points + EXCLUDED.points,
		   updated_at = EXCLUDED.updated_at`,
		userID, today, points, s.nowUTC())
}

// ── Submit & Queue Dispatcher (§3.4, §3.5, §3.6, §6, D-10) ───────────────────

func (s *RunningHubService) Submit(ctx context.Context, userID int64, webappID string, req RunningHubSubmitRequest) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey != "" {
		existing, err := s.findTaskByIdempotencyKey(ctx, userID, idemKey)
		if err == nil {
			return s.decorateTaskForClient(ctx, existing), nil
		}
		if !errors.Is(err, ErrRunningHubNotFound) {
			return RunningHubTask{}, err
		}
	}

	w, err := s.getEnabledWorkflowByWebappID(ctx, webappID)
	if err != nil {
		if errors.Is(err, ErrRunningHubAppUnavailable) {
			s.recordRHErrorLog(ctx, rhErrorLogSpec{
				UserID:      userID,
				GroupID:     req.GroupID,
				AppID:       webappID,
				Phase:       "request",
				ErrorType:   RHErrorTypeAppUnavailable,
				Owner:       "platform",
				Severity:    "P1",
				StatusCode:  503,
				UserMessage: "该 AI 应用当前维护中或暂不可用，未扣取积分",
				Refunded:    true,
				RefundNote:  "任务未提交，未扣取积分",
			})
		}
		return RunningHubTask{}, err
	}
	if !s.userAuthorizedForWorkflow(ctx, userID, w) {
		return RunningHubTask{}, ErrRunningHubAppUnavailable
	}

	nodes, err := mergeRHNodes(w.NodeInfoList, w.FormSchema, w.FixedNodes, req.Inputs, req.Nodes)
	if err != nil {
		return RunningHubTask{}, err
	}
	measuredSec, err := s.validateAndMeasureMediaInputs(ctx, userID, w, nodes)
	if err != nil {
		return RunningHubTask{}, err
	}
	inSec := req.InputSeconds
	if measuredSec > inSec {
		inSec = measuredSec
	}

	// Ensure at least one account tier is enabled before holding user points.
	if _, err := s.enabledTiers(ctx); err != nil {
		return RunningHubTask{}, err
	}

	var batchUUID *string
	if b := strings.TrimSpace(req.BatchID); b != "" {
		if _, err := uuid.Parse(b); err != nil {
			return RunningHubTask{}, fmt.Errorf("%w: invalid batch_id", ErrRunningHubInvalidInput)
		}
		batchUUID = &b
	}

	rate := req.effectiveRateMultiplier()
	_, _, reserve, estSec := computeWorkflowEstimate(w, inSec, rate)

	if err := s.checkDailySpendLimits(ctx, userID, reserve); err != nil {
		return RunningHubTask{}, err
	}

	taskID := uuid.New().String()
	rawSecret, secretHash, err := generateWebhookSecret()
	if err != nil {
		return RunningHubTask{}, err
	}

	inputsToSave := req.Inputs
	if inputsToSave == nil && len(req.Nodes) > 0 {
		inputsToSave = map[string]any{"node_info_list": req.Nodes}
	}
	inputsBytes := mustRHJSON(inputsToSave)
	now := s.nowUTC()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunningHubTask{}, err
	}
	if err := holdCreditsTx(ctx, tx, userID, taskID, reserve, now); err != nil {
		_ = tx.Rollback()
		return RunningHubTask{}, err
	}

	var idemArg any
	if idemKey != "" {
		idemArg = idemKey
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO runninghub_tasks(
		   id, user_id, account_id, upstream_task_id, app_id, reserved_rh, rate_multiplier,
		   status, queue_state, stage, inputs_json, idempotency_key, batch_id,
		   estimated_seconds, webhook_secret_hash, portrait_authorized, group_id,
		   created_at, updated_at
		 ) VALUES (
		   $1, $2, NULL, $3, $4, $5, $6,
		   $7, 'waiting', $8, $9::jsonb, $10, $11,
		   $12, $13, $14, $15,
		   $16, $16
		 )`,
		taskID, userID, "pending:"+taskID, w.WebappID, reserve, rate,
		rhStatusWaiting, rhStageWaiting, string(inputsBytes), idemArg, batchUUID,
		estSec, secretHash, req.PortraitAuthorized, req.GroupID, now,
	)
	if err != nil {
		_ = tx.Rollback()
		// Race on idempotency_key: return the winner task cleanly.
		if idemKey != "" {
			if existing, ferr := s.findTaskByIdempotencyKey(ctx, userID, idemKey); ferr == nil {
				return s.decorateTaskForClient(ctx, existing), nil
			}
		}
		return RunningHubTask{}, err
	}
	if err := tx.Commit(); err != nil {
		return RunningHubTask{}, err
	}

	rhPendingWebhookSecrets.Store(taskID, rawSecret)
	s.metrics.submits.Add(1)

	// Opportunistically dispatch immediately if user concurrency and pool capacity allow;
	// otherwise the task remains queued (status='waiting') for the background dispatcher.
	s.processQueueOnce(ctx)

	got, err := s.loadTaskByID(ctx, taskID)
	if err != nil {
		return RunningHubTask{}, err
	}
	return s.decorateTaskForClient(ctx, got), nil
}

func (s *RunningHubService) userConcurrencyLimit(ctx context.Context, userID int64) int {
	if s.db == nil || userID <= 0 {
		return rhDefaultConcurrency
	}
	var c int
	if err := s.db.QueryRowContext(ctx, `SELECT concurrency FROM users WHERE id = $1`, userID).Scan(&c); err != nil || c <= 0 {
		return rhDefaultConcurrency
	}
	return c
}

func (s *RunningHubService) userDispatchedInFlight(ctx context.Context, userID int64) int {
	var n int
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runninghub_tasks
		 WHERE user_id = $1 AND COALESCE(queue_state, 'dispatched') = 'dispatched' AND settled_at IS NULL`,
		userID).Scan(&n)
	return n
}

func (s *RunningHubService) batchDispatchedInFlight(ctx context.Context, batchID string) int {
	if batchID == "" {
		return 0
	}
	var n int
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runninghub_tasks
		 WHERE batch_id = $1::uuid AND COALESCE(queue_state, 'dispatched') = 'dispatched' AND settled_at IS NULL`,
		batchID).Scan(&n)
	return n
}

type rhWaitingTask struct {
	ID         string
	UserID     int64
	GroupID    *int64
	AppID      string
	BatchID    string
	ReservedRH float64
	Rate       float64
	InputsJSON []byte
	RetryCount int
	CreatedAt  time.Time
}

// processQueueOnce drains eligible waiting tasks respecting per-user concurrency (D-10),
// 1/3 pool cap for batches (§6), fair per-user ordering, 605 rotation, 421 requeue,
// and 30-minute pool-exhaustion timeout (§3.5).
func (s *RunningHubService) processQueueOnce(ctx context.Context) {
	if s == nil || s.db == nil {
		return
	}
	now := s.nowUTC()

	// 1. Expire waiting tasks that could not be dispatched within 30 minutes (§3.5).
	cutoff := now.Add(-rhQueueTimeout)
	expRows, err := s.db.QueryContext(ctx,
		`SELECT id FROM runninghub_tasks
		 WHERE settled_at IS NULL
		   AND COALESCE(queue_state, 'dispatched') = 'waiting'
		   AND created_at <= $1`, cutoff)
	if err == nil {
		var expiredIDs []string
		for expRows.Next() {
			var id string
			if expRows.Scan(&id) == nil {
				expiredIDs = append(expiredIDs, id)
			}
		}
		_ = expRows.Close()
		for _, id := range expiredIDs {
			if t, lerr := s.loadTaskByID(ctx, id); lerr == nil && t.SettledAt == nil && t.QueueState == "waiting" {
				zero := 0.0
				_ = s.settle(ctx, &t, rhStatusFailed, &zero, nil, rhOutputs{}, "当前生成通道繁忙，积分已退回", "upstream_busy", "")
				rhPendingWebhookSecrets.Delete(id)
			}
		}
	}

	// 2. Load candidate waiting tasks ordered fairly by (user active count ASC, created_at ASC).
	rows, err := s.db.QueryContext(ctx,
		`SELECT w.id, w.user_id, w.group_id, w.app_id, COALESCE(w.batch_id::text, ''),
		        w.reserved_rh, w.rate_multiplier, w.inputs_json, w.retry_count, w.created_at
		 FROM runninghub_tasks w
		 WHERE w.settled_at IS NULL
		   AND COALESCE(w.queue_state, 'dispatched') = 'waiting'
		   AND (w.next_attempt_at IS NULL OR w.next_attempt_at <= $1)
		 ORDER BY (
		   SELECT COUNT(*) FROM runninghub_tasks d
		   WHERE d.user_id = w.user_id
		     AND COALESCE(d.queue_state, 'dispatched') = 'dispatched'
		     AND d.settled_at IS NULL
		 ) ASC, w.created_at ASC
		 LIMIT 32`, now)
	if err != nil {
		return
	}
	var candidates []rhWaitingTask
	for rows.Next() {
		var item rhWaitingTask
		var gid sql.NullInt64
		if err := rows.Scan(
			&item.ID, &item.UserID, &gid, &item.AppID, &item.BatchID,
			&item.ReservedRH, &item.Rate, &item.InputsJSON, &item.RetryCount, &item.CreatedAt,
		); err == nil {
			if gid.Valid {
				v := gid.Int64
				item.GroupID = &v
			}
			candidates = append(candidates, item)
		}
	}
	_ = rows.Close()
	if len(candidates) == 0 {
		return
	}

	_, totalPoolConc, _ := s.countActivePoolCapacity(ctx)
	batchPoolCap := totalPoolConc / 3
	if batchPoolCap < 1 {
		batchPoolCap = 1
	}

	for _, cand := range candidates {
		// Check per-user concurrency (reusing users.concurrency, default 5; D-10).
		userLimit := s.userConcurrencyLimit(ctx, cand.UserID)
		if s.userDispatchedInFlight(ctx, cand.UserID) >= userLimit {
			continue
		}
		// Check batch concurrency cap (§6: <= totalPoolConcurrency / 3).
		if cand.BatchID != "" && totalPoolConc > 0 {
			if s.batchDispatchedInFlight(ctx, cand.BatchID) >= batchPoolCap {
				continue
			}
		}

		dispatched, poolExhausted := s.dispatchWaitingTask(ctx, cand)
		if poolExhausted && !dispatched {
			// All pool accounts are currently full; stop scanning lower-priority candidates this tick.
			break
		}
	}
}

func (s *RunningHubService) dispatchWaitingTask(ctx context.Context, cand rhWaitingTask) (dispatched bool, poolBusy bool) {
	// Claim task atomically so concurrent processQueueOnce calls never double-dispatch the same task!
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, false
	}
	var curState string
	err = tx.QueryRowContext(ctx,
		`SELECT COALESCE(queue_state, 'dispatched') FROM runninghub_tasks
		 WHERE id = $1 AND settled_at IS NULL FOR UPDATE SKIP LOCKED`, cand.ID).Scan(&curState)
	if err != nil || curState != "waiting" {
		_ = tx.Rollback()
		return false, false
	}
	// Re-verify per-user concurrency inside lock window.
	if s.userDispatchedInFlight(ctx, cand.UserID) >= s.userConcurrencyLimit(ctx, cand.UserID) {
		_ = tx.Rollback()
		return false, false
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runninghub_tasks SET queue_state = 'dispatching', stage = $2, updated_at = $3 WHERE id = $1`,
		cand.ID, rhStageUploading, s.nowUTC()); err != nil {
		_ = tx.Rollback()
		return false, false
	}
	if err := tx.Commit(); err != nil {
		return false, false
	}

	revertToWaiting := func(backoff time.Duration) {
		var nextAt *time.Time
		if backoff > 0 {
			tm := s.nowUTC().Add(backoff)
			nextAt = &tm
		}
		_, _ = s.db.ExecContext(context.WithoutCancel(ctx),
			`UPDATE runninghub_tasks
			 SET queue_state = 'waiting', status = $2, stage = $3,
			     retry_count = retry_count + 1, next_attempt_at = $4, updated_at = $5
			 WHERE id = $1 AND settled_at IS NULL`,
			cand.ID, rhStatusWaiting, rhStageWaiting, nextAt, s.nowUTC())
	}

	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`SELECT `+rhWorkflowCols+` FROM runninghub_workflows WHERE webapp_id = $1`, cand.AppID))
	if err != nil {
		zero := 0.0
		t, lerr := s.loadTaskByID(ctx, cand.ID)
		if lerr == nil {
			_ = s.settle(ctx, &t, rhStatusFailed, &zero, nil, rhOutputs{}, "AI 应用配置不可用，冻结积分已退回", "app_unavailable", err.Error())
		}
		rhPendingWebhookSecrets.Delete(cand.ID)
		return false, false
	}

	var inputs map[string]any
	var nodeOverrides []RunningHubNodeOverride
	if len(cand.InputsJSON) > 0 {
		var rawMap map[string]any
		if json.Unmarshal(cand.InputsJSON, &rawMap) == nil && rawMap != nil {
			if rawNodes, ok := rawMap["node_info_list"]; ok && len(rawMap) == 1 {
				b, _ := json.Marshal(rawNodes)
				_ = json.Unmarshal(b, &nodeOverrides)
			} else {
				inputs = rawMap
			}
		}
	}
	nodes, err := mergeRHNodes(w.NodeInfoList, w.FormSchema, w.FixedNodes, inputs, nodeOverrides)
	if err != nil {
		zero := 0.0
		if t, lerr := s.loadTaskByID(ctx, cand.ID); lerr == nil {
			_ = s.settle(ctx, &t, rhStatusFailed, &zero, nil, rhOutputs{}, "输入参数无效，冻结积分已退回", "invalid_input", err.Error())
		}
		rhPendingWebhookSecrets.Delete(cand.ID)
		return false, false
	}

	accessPwd, err := s.decryptWorkflowPassword(w)
	if err != nil {
		revertToWaiting(10 * time.Second)
		return false, false
	}

	estUpstream := w.EstimatedRH
	if w.Stats.PointsP50 > 0 {
		estUpstream = w.Stats.PointsP50
	}
	if cand.Rate > 0 && w.HoldFactor > 0 && cand.ReservedRH > 0 {
		derived := cand.ReservedRH / (w.HoldFactor * cand.Rate)
		if derived > 0 && derived < estUpstream {
			estUpstream = derived
		}
	}

	var webhookURL string
	if st, serr := s.GetSettings(ctx); serr == nil && st.WebhookBaseURL != "" {
		if rawSecVal, ok := rhPendingWebhookSecrets.Load(cand.ID); ok {
			if rawSec, _ := rawSecVal.(string); rawSec != "" {
				webhookURL = st.WebhookBaseURL + "/api/v1/rh/v1/webhook/" + cand.ID + "?s=" + rawSec
			}
		}
	}

	acc, upTaskID, derr := s.dispatchToPool(ctx, cand.UserID, w, nodes, accessPwd, webhookURL, estUpstream)
	if derr != nil {
		if errors.Is(derr, ErrRunningHubPoolBusy) {
			backoff := time.Duration(0)
			if cand.RetryCount > 0 {
				sec := 5 * (1 << minInt(cand.RetryCount, 3))
				backoff = time.Duration(sec) * time.Second
			}
			revertToWaiting(backoff)
			return false, true
		}
		// Permanent upstream rejection (e.g. invalid node parameter or workflow error): refund and fail.
		zero := 0.0
		if t, lerr := s.loadTaskByID(ctx, cand.ID); lerr == nil {
			t.accountID = acc.ID
			t.AccountName = acc.Name
			t.apiKey = acc.APIKey
			_ = s.settle(ctx, &t, rhStatusFailed, &zero, nil, rhOutputs{}, "生成请求被上游拒绝，冻结积分已全额退回", "task_failed", derr.Error())
		}
		rhPendingWebhookSecrets.Delete(cand.ID)
		return false, false
	}

	now := s.nowUTC()
	_, err = s.db.ExecContext(context.WithoutCancel(ctx),
		`UPDATE runninghub_tasks
		 SET account_id       = $2,
		     upstream_task_id = $3,
		     queue_state      = 'dispatched',
		     status           = $4,
		     stage            = $5,
		     started_at       = $6,
		     next_attempt_at  = NULL,
		     updated_at       = $6
		 WHERE id = $1`,
		cand.ID, acc.ID, upTaskID, rhStatusRunning, rhStageRunning, now)
	if err != nil {
		s.releaseAccount(ctx, acc.ID)
		revertToWaiting(5 * time.Second)
		return false, false
	}
	rhPendingWebhookSecrets.Delete(cand.ID)
	return true, false
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// dispatchToPool submits to the pool, rotating to the next account on 605 (pausing that account)
// or 421 (releasing slot and trying another account, returning ErrRunningHubPoolBusy if all full).
func (s *RunningHubService) dispatchToPool(
	ctx context.Context,
	userID int64,
	w RunningHubWorkflow,
	nodes []rhNode,
	accessPassword string,
	webhookURL string,
	estUpstreamPoints float64,
) (rhAccountRow, string, error) {
	var tried []int64
	saw421 := false
	for i := 0; i < rhMaxPoolTrials; i++ {
		a, err := s.pickAccountForPoints(ctx, tried, estUpstreamPoints)
		if err != nil {
			if saw421 || errors.Is(err, ErrRunningHubPoolBusy) {
				return a, "", ErrRunningHubPoolBusy
			}
			return a, "", err
		}
		tried = append(tried, a.ID)

		attempt := cloneRHNodes(nodes)
		if err := s.resolveMediaRefs(ctx, userID, a, attempt); err != nil {
			s.releaseAccount(ctx, a.ID)
			if errors.Is(err, errRHInsufficientBalance) {
				s.markAccountInsufficientBalance(ctx, a.ID)
				continue
			}
			if errors.Is(err, errRHQueueMaxed) {
				s.metrics.code421.Add(1)
				saw421 = true
				continue
			}
			return a, "", err
		}

		body := map[string]any{
			"apiKey":       a.APIKey,
			"webappId":     w.WebappID,
			"nodeInfoList": attempt,
		}
		inst := strings.ToLower(strings.TrimSpace(w.InstanceType))
		if inst != "" && inst != "standard" && inst != "default" {
			body["instanceType"] = w.InstanceType
		}
		if accessPassword != "" {
			body["accessPassword"] = accessPassword
		}
		if webhookURL != "" {
			body["webhookUrl"] = webhookURL
		}

		env, err := s.upstreamPost(ctx, "/task/openapi/ai-app/run", a.APIKey, body)
		if errors.Is(err, errRHInsufficientBalance) {
			s.markAccountInsufficientBalance(ctx, a.ID)
			s.releaseAccount(ctx, a.ID)
			continue
		}
		if errors.Is(err, errRHQueueMaxed) {
			s.metrics.code421.Add(1)
			saw421 = true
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

// ── Query / List / Cancel / Webhook / Output URL ──────────────────────────────

const rhTaskSelect = `SELECT t.id, t.user_id, t.group_id, t.app_id, t.status,
       COALESCE(t.queue_state, 'dispatched'), COALESCE(t.stage, 'running'),
       COALESCE(t.batch_id::text, ''), COALESCE(t.estimated_seconds, 0),
       COALESCE(t.portrait_authorized, false), COALESCE(t.error_code, ''),
       t.reserved_rh, t.actual_rh, t.rate_multiplier,
       COALESCE(t.settle_mode, ''), t.upstream_points, t.cost_seconds,
       t.inputs_json, t.outputs_json, COALESCE(t.error_message, ''),
       t.created_at, t.started_at, t.settled_at,
       t.upstream_task_id, COALESCE(t.retry_count, 0), t.next_attempt_at,
       COALESCE(t.failure_reason, ''), COALESCE(t.mirror_pending, false),
       a.id, COALESCE(a.name, ''), a.api_key_enc, COALESCE(a.api_key, ''), COALESCE(w.name, '')
  FROM runninghub_tasks t
  LEFT JOIN runninghub_accounts a ON a.id = t.account_id
  LEFT JOIN runninghub_workflows w ON w.webapp_id = t.app_id`

func (s *RunningHubService) scanRHTask(row interface{ Scan(...any) error }) (RunningHubTask, error) {
	var t RunningHubTask
	var actual, upstreamPts sql.NullFloat64
	var costSec sql.NullInt64
	var groupID, accID sql.NullInt64
	var startedAt, settledAt, nextAttempt sql.NullTime
	var inputsRaw, outputsRaw []byte
	var keyEnc []byte
	var legacyKey string
	err := row.Scan(
		&t.ID, &t.userID, &groupID, &t.AppID, &t.Status,
		&t.QueueState, &t.Stage,
		&t.BatchID, &t.EstimatedSeconds,
		&t.PortraitAuthorized, &t.ErrorCode,
		&t.ReservedRH, &actual, &t.rateMultiplier,
		&t.SettleMode, &upstreamPts, &costSec,
		&inputsRaw, &outputsRaw, &t.Error,
		&t.CreatedAt, &startedAt, &settledAt,
		&t.upstreamTaskID, &t.retryCount, &nextAttempt,
		&t.FailureReason, &t.MirrorPending,
		&accID, &t.AccountName, &keyEnc, &legacyKey, &t.WorkflowName,
	)
	if err != nil {
		return t, err
	}
	t.UserID = t.userID
	t.RateMultiplier = t.rateMultiplier
	t.Status = normalizeRHTaskStatus(t.Status, t.QueueState)
	if groupID.Valid {
		v := groupID.Int64
		t.groupID = &v
	}
	if accID.Valid && accID.Int64 > 0 {
		v := accID.Int64
		t.accountID = v
		t.AccountID = &v
		if key, kerr := s.decryptAccountKey(keyEnc, legacyKey); kerr == nil {
			t.apiKey = key
		}
	}
	if actual.Valid {
		v := actual.Float64
		t.ActualRH = &v
	}
	if upstreamPts.Valid {
		v := upstreamPts.Float64
		t.UpstreamPoints = &v
	}
	if costSec.Valid {
		v := int(costSec.Int64)
		t.CostSeconds = &v
	}
	if startedAt.Valid {
		tm := startedAt.Time
		t.StartedAt = &tm
	}
	if settledAt.Valid {
		tm := settledAt.Time
		t.SettledAt = &tm
	}
	if nextAttempt.Valid {
		tm := nextAttempt.Time
		t.nextAttemptAt = &tm
	}
	if len(inputsRaw) > 0 {
		_ = json.Unmarshal(inputsRaw, &t.Inputs)
	}
	if len(outputsRaw) > 0 {
		_ = json.Unmarshal(outputsRaw, &t.Outputs)
		for i := range t.Outputs {
			t.Outputs[i].Index = i
			if t.Outputs[i].ObjectKey != "" {
				t.Outputs[i].URL = ""
				t.Outputs[i].DownloadURL = fmt.Sprintf("/api/v1/rh/v1/tasks/%s/outputs/%d", t.ID, i)
			} else if t.Outputs[i].URL != "" {
				// Mirror pending: the download endpoint redirects to the upstream URL.
				t.Outputs[i].DownloadURL = fmt.Sprintf("/api/v1/rh/v1/tasks/%s/outputs/%d", t.ID, i)
			}
		}
	}
	if rhIsTerminal(t.Status) {
		t.Stage = t.Status
	} else if t.QueueState == "waiting" {
		t.Status = rhStatusWaiting
		t.Stage = rhStageWaiting
	}
	return t, nil
}

func (s *RunningHubService) loadTaskByID(ctx context.Context, id string) (RunningHubTask, error) {
	if _, err := uuid.Parse(id); err != nil {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	t, err := s.scanRHTask(s.db.QueryRowContext(ctx, rhTaskSelect+` WHERE t.id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrRunningHubNotFound
	}
	return t, err
}

func (s *RunningHubService) findTaskByIdempotencyKey(ctx context.Context, userID int64, key string) (RunningHubTask, error) {
	t, err := s.scanRHTask(s.db.QueryRowContext(ctx,
		rhTaskSelect+` WHERE t.user_id = $1 AND t.idempotency_key = $2`, userID, key))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrRunningHubNotFound
	}
	return t, err
}

func (s *RunningHubService) decorateTaskForClient(ctx context.Context, t RunningHubTask) RunningHubTask {
	// Strip admin-only fields on user responses.
	t.AccountID = nil
	t.AccountName = ""
	now := s.nowUTC()
	if t.Status == rhStatusWaiting && t.SettledAt == nil {
		var ahead int
		_ = s.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM runninghub_tasks
			 WHERE settled_at IS NULL
			   AND COALESCE(queue_state, 'dispatched') = 'waiting'
			   AND (created_at < $1 OR (created_at = $1 AND id::text <= $2))`,
			t.CreatedAt, t.ID).Scan(&ahead)
		if ahead < 1 {
			ahead = 1
		}
		t.QueuePosition = ahead
		_, totalConc, err := s.countActivePoolCapacity(ctx)
		if err != nil || totalConc <= 0 {
			totalConc = 1
		}
		estSec := t.EstimatedSeconds
		if estSec <= 0 {
			estSec = 60
		}
		t.EstimatedWaitSeconds = int(math.Ceil(float64(ahead)/float64(totalConc))) * estSec
	} else if t.Status == rhStatusRunning && t.StartedAt != nil {
		elapsed := int(now.Sub(*t.StartedAt).Seconds())
		if elapsed < 0 {
			elapsed = 0
		}
		t.ElapsedSeconds = elapsed
	}
	return t
}

// Query returns the task for userID, advancing queued/running tasks if still open.
func (s *RunningHubService) Query(ctx context.Context, userID int64, id string) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	t, err := s.loadTaskByID(ctx, id)
	if err != nil || t.userID != userID {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	if t.QueueState == "waiting" && t.SettledAt == nil {
		s.processQueueOnce(ctx)
		if refreshed, rerr := s.loadTaskByID(ctx, id); rerr == nil {
			t = refreshed
		}
	}
	if !rhIsTerminal(t.Status) && t.QueueState == "dispatched" {
		if err := s.advance(ctx, &t); err != nil {
			log.Printf("[RunningHub] advance task %s: %v", t.ID, err)
		}
	}
	return s.decorateTaskForClient(ctx, t), nil
}

// ListTasks returns a user's recent tasks, newest first.
func (s *RunningHubService) ListTasks(ctx context.Context, userID int64, limit int) ([]RunningHubTask, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx,
		rhTaskSelect+` WHERE t.user_id = $1 ORDER BY t.created_at DESC, t.id DESC LIMIT $2`, userID, limit)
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
		out = append(out, s.decorateTaskForClient(ctx, t))
	}
	return out, rows.Err()
}

// Cancel cancels an open task (either queued locally or running upstream) and settles credits (§3.3).
func (s *RunningHubService) Cancel(ctx context.Context, userID int64, id string) (RunningHubTask, error) {
	if s.db == nil {
		return RunningHubTask{}, ErrRunningHubNoDB
	}
	t, err := s.loadTaskByID(ctx, id)
	if err != nil || t.userID != userID {
		return RunningHubTask{}, ErrRunningHubNotFound
	}
	if rhIsTerminal(t.Status) {
		return s.decorateTaskForClient(ctx, t), nil
	}

	// Still waiting in local queue: cancel immediately with zero charge and full hold release!
	if t.QueueState == "waiting" || t.accountID <= 0 || strings.HasPrefix(t.upstreamTaskID, "pending:") {
		zero := 0.0
		if err := s.settle(ctx, &t, rhStatusCancelled, &zero, &zero, rhOutputs{}, "", "", ""); err != nil {
			return RunningHubTask{}, err
		}
		rhPendingWebhookSecrets.Delete(t.ID)
		return s.decorateTaskForClient(ctx, t), nil
	}

	if _, err := s.upstreamPost(ctx, "/task/openapi/cancel", t.apiKey, map[string]any{
		"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
	}); err != nil {
		var ue *RunningHubUpstreamError
		if !errors.As(err, &ue) {
			return t, err
		}
	}

	var out rhOutputs
	var upstreamPts *float64
	charge := 0.0
	if outEnv, oerr := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey, map[string]any{
		"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
	}); oerr == nil {
		out = parseRHOutputs(outEnv.Data)
		if pts, perr := s.costInPoints(ctx, out); perr == nil && pts != nil {
			upstreamPts = pts
			charge = rhRound6(*pts * t.rateMultiplier)
		}
	}
	if err := s.settle(ctx, &t, rhStatusCancelled, &charge, upstreamPts, out, "", "", ""); err != nil {
		return RunningHubTask{}, err
	}
	return s.decorateTaskForClient(ctx, t), nil
}

// VerifyAndHandleWebhook authenticates a per-task RunningHub webhook callback and triggers settlement (§3.6, §3.9).
func (s *RunningHubService) VerifyAndHandleWebhook(ctx context.Context, taskID, secret string) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	if _, err := uuid.Parse(strings.TrimSpace(taskID)); err != nil {
		return ErrRunningHubNotFound
	}
	if strings.TrimSpace(secret) == "" {
		return ErrRunningHubForbidden
	}
	var storedHash string
	err := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(webhook_secret_hash, '') FROM runninghub_tasks WHERE id = $1`, taskID).Scan(&storedHash)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRunningHubNotFound
	}
	if err != nil {
		return err
	}
	gotHash := hashWebhookSecret(secret)
	if storedHash == "" || subtle.ConstantTimeCompare([]byte(storedHash), []byte(gotHash)) != 1 {
		return ErrRunningHubForbidden
	}

	now := s.nowUTC()
	_, _ = s.db.ExecContext(ctx,
		`UPDATE runninghub_tasks SET webhook_received_at = COALESCE(webhook_received_at, $2), updated_at = $2 WHERE id = $1`,
		taskID, now)
	s.metrics.webhooksReceived.Add(1)

	t, err := s.loadTaskByID(ctx, taskID)
	if err != nil {
		return err
	}
	if !rhIsTerminal(t.Status) && t.QueueState == "dispatched" {
		_ = s.advance(ctx, &t)
	}
	return nil
}

// PresignTaskOutput verifies task ownership and returns a short-lived signed download URL (§3.6, §3.7, §3.9).
func (s *RunningHubService) PresignTaskOutput(ctx context.Context, userID int64, taskID string, index int) (string, error) {
	if s.db == nil {
		return "", ErrRunningHubNoDB
	}
	t, err := s.loadTaskByID(ctx, taskID)
	if err != nil || t.userID != userID {
		return "", ErrRunningHubNotFound
	}
	if index < 0 || index >= len(t.Outputs) {
		return "", ErrRunningHubNotFound
	}
	out := t.Outputs[index]
	if strings.TrimSpace(out.ObjectKey) != "" {
		return s.ensureOutputStorage().PresignGet(ctx, out.ObjectKey, rhOutputDownloadTTL)
	}
	if strings.TrimSpace(out.URL) != "" {
		return out.URL, nil
	}
	return "", ErrRunningHubNotFound
}

// OpenSignedLocalOutput validates an HMAC-signed local output URL and opens the file when S3 is not configured.
func (s *RunningHubService) OpenSignedLocalOutput(ctx context.Context, key string, expUnix int64, sig string) (io.ReadCloser, string, error) {
	local, ok := s.ensureOutputStorage().(*LocalRunningHubOutputStorage)
	if !ok {
		return nil, "", ErrRunningHubNotFound
	}
	if !local.VerifySignature(key, expUnix, sig, s.nowUTC()) {
		return nil, "", ErrRunningHubForbidden
	}
	return local.OpenLocal(ctx, key)
}

// ── Settlement & Polling (§3.3, §3.6, §5.2) ───────────────────────────────────

func (s *RunningHubService) advance(ctx context.Context, t *RunningHubTask) error {
	now := s.nowUTC()
	refTime := t.CreatedAt
	if t.StartedAt != nil {
		refTime = *t.StartedAt
	}
	if now.Sub(refTime) > rhTaskTimeout {
		_, _ = s.upstreamPost(ctx, "/task/openapi/cancel", t.apiKey, map[string]any{
			"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
		})
		zero := 0.0
		return s.settle(ctx, t, rhStatusTimeout, &zero, &zero, rhOutputs{}, "生成任务已超过最长时限，冻结积分已全额退回", "timeout", "exceeded 6h timeout")
	}

	env, err := s.upstreamPost(ctx, "/task/openapi/status", t.apiKey, map[string]any{
		"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
	})
	if err != nil {
		return err
	}
	var upStatus string
	if err := json.Unmarshal(env.Data, &upStatus); err != nil {
		return fmt.Errorf("RunningHub status payload: %w", err)
	}

	switch upStatus {
	case "QUEUED", "RUNNING":
		if t.Status != rhStatusRunning || t.Stage != rhStageRunning {
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET status = $2, stage = $3, updated_at = $4 WHERE id = $1 AND settled_at IS NULL`,
				t.ID, rhStatusRunning, rhStageRunning, now)
			t.Status = rhStatusRunning
			t.Stage = rhStageRunning
		}
		return nil

	case "SUCCESS":
		outEnv, err := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey, map[string]any{
			"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
		})
		if err != nil {
			return err
		}
		out := parseRHOutputs(outEnv.Data)
		// Delayed outputs (§5.2): if SUCCESS has no files yet, retry up to 3 times every 10s.
		if len(out.Files) == 0 && t.retryCount < rhOutputsEmptyRetry {
			nextAt := now.Add(rhOutputsRetryDelay)
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET retry_count = retry_count + 1, next_attempt_at = $2, updated_at = $3 WHERE id = $1 AND settled_at IS NULL`,
				t.ID, nextAt, now)
			t.retryCount++
			t.nextAttemptAt = &nextAt
			return nil
		}

		pts, err := s.costInPoints(ctx, out)
		if err != nil {
			return err
		}
		var charge *float64
		if pts != nil {
			c := rhRound6(*pts * t.rateMultiplier)
			charge = &c
		}

		// Mirror http(s) output files into S3/MinIO (§3.6, D-5).
		if rhOutputsHaveHTTPURLs(out.Files) {
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET stage = $2, updated_at = $3 WHERE id = $1 AND settled_at IS NULL`,
				t.ID, rhStageSaving, now)
			mirrored, merr := s.mirrorTaskOutputs(ctx, t.ID, out.Files)
			if merr != nil {
				s.metrics.mirrorFailures.Add(1)
				if t.retryCount < rhOutputsEmptyRetry {
					nextAt := now.Add(rhOutputsRetryDelay)
					_, _ = s.db.ExecContext(ctx,
						`UPDATE runninghub_tasks SET retry_count = retry_count + 1, next_attempt_at = $2, updated_at = $3 WHERE id = $1 AND settled_at IS NULL`,
						t.ID, nextAt, now)
					return merr
				}
				// Our storage is down but the result exists upstream and the pool
				// was charged: deliver the RunningHub URLs, charge normally, and
				// keep mirroring in the background.
				if errors.Is(merr, errRHOutputStore) && s.rhOutputsDeliverable(out.Files) {
					if err := s.settle(ctx, t, rhStatusSucceeded, charge, pts, out, "", "", ""); err != nil {
						return err
					}
					s.markOutputsMirrorPending(ctx, t.ID, merr)
					return nil
				}
				// The result itself could not be fetched: nothing to deliver, refund.
				zero := 0.0
				return s.settle(ctx, t, rhStatusFailed, &zero, pts, rhOutputs{},
					"生成结果保存失败，本次未扣取积分，请稍后重试", "output_mirror_failed", merr.Error())
			}
			out.Files = mirrored
		}

		return s.settle(ctx, t, rhStatusSucceeded, charge, pts, out, "", "", "")

	case "FAILED":
		var upstreamReason string
		var out rhOutputs
		outEnv, oerr := s.upstreamPost(ctx, "/task/openapi/outputs", t.apiKey, map[string]any{
			"apiKey": t.apiKey, "taskId": t.upstreamTaskID,
		})
		// For failed tasks RunningHub answers /outputs with a non-zero code
		// (805) whose data still carries failedReason.
		upstreamReason = rhFailedReasonFromData(outEnv.Data)
		var ue805 *RunningHubUpstreamError
		if oerr != nil && errors.As(oerr, &ue805) && len(outEnv.Data) > 0 {
			// Any charge reported with the failure is honoured as well.
			out = parseRHOutputs(outEnv.Data)
		}
		if oerr != nil {
			if upstreamReason == "" {
				var ue *RunningHubUpstreamError
				if errors.As(oerr, &ue) {
					upstreamReason = ue.Msg
				} else {
					upstreamReason = oerr.Error()
				}
			}
		} else {
			out = parseRHOutputs(outEnv.Data)
			if upstreamReason == "" {
				upstreamReason = extractRHFailedReason(outEnv.Data)
			}
		}
		if upstreamReason == "" {
			upstreamReason = "RunningHub task failed"
		}

		charge := 0.0
		var upstreamPts *float64
		if pts, perr := s.costInPoints(ctx, out); perr == nil && pts != nil {
			upstreamPts = pts
			charge = rhRound6(*pts * t.rateMultiplier)
		}
		userMsg := "生成任务执行失败，官方未扣费，冻结积分已全额退回"
		if charge > 0 {
			userMsg = fmt.Sprintf("生成任务执行失败，按上游实际消耗扣除 %.2f 积分，其余冻结积分已退回", charge)
		}
		return s.settle(ctx, t, rhStatusFailed, &charge, upstreamPts, out, userMsg, "task_failed", upstreamReason)

	default:
		return fmt.Errorf("unexpected RunningHub status %q", upStatus)
	}
}

func rhOutputsHaveHTTPURLs(files []RunningHubOutputFile) bool {
	for _, f := range files {
		u := strings.ToLower(strings.TrimSpace(f.URL))
		if strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://") {
			return true
		}
	}
	return false
}

func extractRHFailedReason(raw json.RawMessage) string {
	var obj map[string]any
	if json.Unmarshal(raw, &obj) == nil {
		for _, k := range []string{"failedReason", "errorMessage", "msg", "reason"} {
			if v, ok := obj[k]; ok && v != nil {
				s := strings.TrimSpace(fmt.Sprint(v))
				if s != "" && s != "<nil>" {
					return s
				}
			}
		}
	}
	return ""
}

// costInPoints converts an outputs payload to upstream points in priority order (§3.3):
// 1. chargedPoint (consumer point-plan keys, settleMode="POINT")
// 2. consumeCoins (legacy consumer coin keys, 1:1)
// 3. consumeMoney * yuan_to_coin (enterprise wallet keys)
func (s *RunningHubService) costInPoints(ctx context.Context, out rhOutputs) (*float64, error) {
	if out.ChargedPoint != nil {
		v := *out.ChargedPoint
		return &v, nil
	}
	if out.Coins != nil {
		v := *out.Coins
		return &v, nil
	}
	if out.Money != nil {
		st, err := s.GetSettings(ctx)
		if err != nil {
			return nil, err
		}
		v := *out.Money * st.YuanToCoin
		return &v, nil
	}
	return nil, nil
}

func (s *RunningHubService) settle(
	ctx context.Context,
	t *RunningHubTask,
	status string,
	charge *float64,
	upstreamPts *float64,
	out rhOutputs,
	userErrMsg string,
	errCode string,
	upstreamErrMsg string,
) error {
	actual := t.ReservedRH
	if charge != nil {
		actual = *charge
	}
	if actual < 0 {
		actual = 0
	}
	actual = rhRound6(actual)

	var outsJSON any
	if len(out.Files) > 0 {
		outsJSON = string(mustRHJSON(out.Files))
	}
	var rawJSON any
	if len(out.Raw) > 0 {
		rawJSON = string(out.Raw)
	}
	var settleMode any
	if out.SettleMode != "" {
		settleMode = out.SettleMode
	}
	failureReason := ""
	if status == rhStatusFailed && errCode == "task_failed" {
		failureReason = rhUserFailureReason(upstreamErrMsg)
	}

	now := s.nowUTC()
	settleCtx := context.WithoutCancel(ctx)
	tx, err := s.db.BeginTx(settleCtx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(settleCtx,
		`UPDATE runninghub_tasks
		 SET status          = $1,
		     stage           = $1,
		     actual_rh       = $2,
		     outputs_json    = $3::jsonb,
		     response_json   = $4::jsonb,
		     error_message   = NULLIF($5, ''),
		     error_code      = $6,
		     settle_mode     = $7,
		     upstream_points = $8,
		     cost_seconds    = $9,
		     settled_at      = $10,
		     updated_at      = $10,
		     failure_reason  = $12
		 WHERE id = $11 AND settled_at IS NULL`,
		status, actual, outsJSON, rawJSON, userErrMsg, errCode, settleMode, upstreamPts, out.CostSeconds, now, t.ID, failureReason)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return nil // another caller settled first
	}

	if err := settleCreditsTx(settleCtx, tx, t.userID, t.ID, t.ReservedRH, actual, now); err != nil {
		return err
	}
	if t.accountID > 0 {
		if _, err := tx.ExecContext(settleCtx,
			`UPDATE runninghub_accounts SET in_flight = GREATEST(in_flight-1, 0), updated_at = $2 WHERE id = $1`,
			t.accountID, now); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	t.Status = status
	t.Stage = status
	t.ActualRH = &actual
	t.SettleMode = out.SettleMode
	t.UpstreamPoints = upstreamPts
	t.CostSeconds = out.CostSeconds
	t.Outputs = out.Files
	for i := range t.Outputs {
		t.Outputs[i].Index = i
		if t.Outputs[i].ObjectKey != "" {
			t.Outputs[i].URL = ""
			t.Outputs[i].DownloadURL = fmt.Sprintf("/api/v1/rh/v1/tasks/%s/outputs/%d", t.ID, i)
		} else if t.Outputs[i].URL != "" {
			// Mirror pending: the download endpoint redirects to the upstream URL.
			t.Outputs[i].DownloadURL = fmt.Sprintf("/api/v1/rh/v1/tasks/%s/outputs/%d", t.ID, i)
		}
	}
	t.Error = userErrMsg
	t.ErrorCode = errCode
	t.FailureReason = failureReason
	t.SettledAt = &now

	if actual > 0 {
		s.recordDailySpend(settleCtx, t.userID, actual)
	}
	if status == rhStatusSucceeded {
		s.updateWorkflowRollingStats(settleCtx, t.AppID)
	}
	if status == rhStatusFailed || status == rhStatusTimeout {
		s.writeSettledTaskErrorLog(settleCtx, t, status, actual, errCode, userErrMsg, upstreamErrMsg)
	}
	if t.accountID > 0 {
		// Refresh cached account point balance & occupancy and wake queued tasks (§3.5, §3.6).
		_ = s.SyncAccountStatus(settleCtx, t.accountID)
		s.notifyDispatcher()
	}
	return nil
}

func (s *RunningHubService) writeSettledTaskErrorLog(
	ctx context.Context,
	t *RunningHubTask,
	status string,
	actual float64,
	errCode string,
	userMsg string,
	upstreamMsg string,
) {
	refundedPts := math.Max(0, rhRound6(t.ReservedRH-actual))
	refunded := actual == 0
	var refundNote string
	switch {
	case actual == 0 && t.ReservedRH > 0:
		refundNote = fmt.Sprintf("官方已退回 %.2f 积分，未扣费", t.ReservedRH)
	case actual > 0 && refundedPts > 0:
		refundNote = fmt.Sprintf("上游实扣 %.2f 积分，其余 %.2f 冻结积分已退回", actual, refundedPts)
	case actual > 0:
		refundNote = fmt.Sprintf("上游已消耗算力，实收 %.2f 积分", actual)
	default:
		refundNote = "未扣取积分"
	}

	phase := "upstream"
	errType := RHErrorTypeTaskFailed
	owner := "provider"
	severity := "P2"
	httpCode := 502

	switch errCode {
	case "timeout":
		errType = RHErrorTypeTimeout
		httpCode = 504
	case "upstream_busy":
		errType = RHErrorTypeUpstreamBusy
		severity = "P1"
		httpCode = 503
	case "output_mirror_failed":
		phase = "internal"
		errType = RHErrorTypeOutputMirror
		owner = "platform"
		severity = "P1"
		httpCode = 500
	case "app_unavailable":
		phase = "request"
		errType = RHErrorTypeAppUnavailable
		owner = "platform"
		severity = "P1"
		httpCode = 503
	case "invalid_input":
		phase = "request"
		errType = RHErrorTypeInvalidInput
		owner = "client"
		severity = "P3"
		httpCode = 400
	}
	if status == rhStatusTimeout {
		errType = RHErrorTypeTimeout
		httpCode = 504
	}

	s.recordRHErrorLog(ctx, rhErrorLogSpec{
		TaskID:               t.ID,
		UserID:               t.userID,
		GroupID:              t.groupID,
		AppID:                t.AppID,
		AppName:              t.WorkflowName,
		PoolAccountID:        t.accountID,
		PoolAccountName:      t.AccountName,
		Phase:                phase,
		ErrorType:            errType,
		Owner:                owner,
		Severity:             severity,
		StatusCode:           httpCode,
		UserMessage:          userMsg,
		UpstreamErrorMessage: upstreamMsg,
		Refunded:             refunded,
		PointsCharged:        actual,
		PointsRefunded:       refundedPts,
		RefundNote:           refundNote,
		SecretToRedact:       t.apiKey,
	})
}

func (s *RunningHubService) updateWorkflowRollingStats(ctx context.Context, webappID string) {
	if s.db == nil || webappID == "" {
		return
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT COALESCE(cost_seconds, 0), COALESCE(upstream_points, 0)
		 FROM runninghub_tasks
		 WHERE app_id = $1 AND status IN ('succeeded', 'success') AND settled_at IS NOT NULL
		 ORDER BY settled_at DESC LIMIT 50`, webappID)
	if err != nil {
		return
	}
	var costs, pts []float64
	for rows.Next() {
		var cs int
		var up float64
		if rows.Scan(&cs, &up) == nil {
			if cs > 0 {
				costs = append(costs, float64(cs))
			}
			if up > 0 {
				pts = append(pts, up)
			}
		}
	}
	_ = rows.Close()
	if len(costs) == 0 && len(pts) == 0 {
		return
	}

	var cur RHWorkflowStats
	var raw []byte
	if err := s.db.QueryRowContext(ctx, `SELECT stats FROM runninghub_workflows WHERE webapp_id = $1`, webappID).Scan(&raw); err == nil && len(raw) > 0 {
		_ = json.Unmarshal(raw, &cur)
	}
	sort.Float64s(costs)
	sort.Float64s(pts)
	cur.SampleCount = maxIntVal(len(costs), len(pts))
	if len(costs) > 0 {
		cur.CostTimeP50 = rhRound6(rhPercentile(costs, 0.50))
		cur.CostTimeP90 = rhRound6(rhPercentile(costs, 0.90))
	}
	if len(pts) > 0 {
		cur.PointsP50 = rhRound6(rhPercentile(pts, 0.50))
		cur.PointsP90 = rhRound6(rhPercentile(pts, 0.90))
	}
	_, _ = s.db.ExecContext(ctx,
		`UPDATE runninghub_workflows
		 SET stats = $2::jsonb,
		     avg_running_seconds = CASE WHEN $3 > 0 THEN $3 ELSE avg_running_seconds END,
		     estimated_rh = CASE WHEN $4 > 0 THEN $4 ELSE estimated_rh END,
		     updated_at = NOW()
		 WHERE webapp_id = $1`,
		webappID, string(mustRHJSON(cur)), int(math.Round(cur.CostTimeP50)), cur.PointsP50)
}

func maxIntVal(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ── Admin Test-Run, Task Search & Manual Refund (§3.2, §3.8) ──────────────────

type RunningHubTestRunRequest struct {
	Inputs       map[string]any `json:"inputs,omitempty"`
	InputSeconds float64        `json:"input_seconds,omitempty"`
}

type RunningHubTestRunResult struct {
	UpstreamTaskID string                 `json:"upstream_task_id"`
	Status         string                 `json:"status"`
	SettleMode     string                 `json:"settle_mode,omitempty"`
	ChargedPoints  *float64               `json:"charged_points,omitempty"`
	CostSeconds    *int                   `json:"cost_seconds,omitempty"`
	Outputs        []RunningHubOutputFile `json:"outputs,omitempty"`
	Stats          RHWorkflowStats        `json:"stats"`
}

// TestRunWorkflow executes one trial run on a pool account without charging any user,
// updating the workflow's stats (P50/P90 cost_seconds & points, per-input-second rates) (§3.2).
func (s *RunningHubService) TestRunWorkflow(ctx context.Context, workflowID int64, req RunningHubTestRunRequest) (RunningHubTestRunResult, error) {
	w, err := s.GetWorkflow(ctx, workflowID)
	if err != nil {
		return RunningHubTestRunResult{}, err
	}
	nodes, err := mergeRHNodes(w.NodeInfoList, w.FormSchema, w.FixedNodes, req.Inputs, nil)
	if err != nil {
		return RunningHubTestRunResult{}, err
	}
	accessPwd, err := s.decryptWorkflowPassword(w)
	if err != nil {
		return RunningHubTestRunResult{}, err
	}
	a, upTaskID, err := s.dispatchToPool(ctx, 0, w, nodes, accessPwd, "", 0)
	if err != nil {
		return RunningHubTestRunResult{}, err
	}
	defer func() {
		s.releaseAccount(ctx, a.ID)
		_ = s.SyncAccountStatus(context.Background(), a.ID)
	}()

	pollTicker := time.NewTicker(3 * time.Second)
	defer pollTicker.Stop()

	for {
		env, serr := s.upstreamPost(ctx, "/task/openapi/status", a.APIKey, map[string]any{
			"apiKey": a.APIKey, "taskId": upTaskID,
		})
		if serr != nil {
			return RunningHubTestRunResult{}, serr
		}
		var st string
		_ = json.Unmarshal(env.Data, &st)
		switch st {
		case "SUCCESS":
			outEnv, oerr := s.upstreamPost(ctx, "/task/openapi/outputs", a.APIKey, map[string]any{
				"apiKey": a.APIKey, "taskId": upTaskID,
			})
			if oerr != nil {
				return RunningHubTestRunResult{}, oerr
			}
			out := parseRHOutputs(outEnv.Data)
			pts, _ := s.costInPoints(ctx, out)

			stats := w.Stats
			stats.SampleCount++
			if out.CostSeconds != nil && *out.CostSeconds > 0 {
				cs := float64(*out.CostSeconds)
				if stats.CostTimeP50 <= 0 {
					stats.CostTimeP50 = cs
					stats.CostTimeP90 = cs
				} else {
					stats.CostTimeP50 = rhRound6((stats.CostTimeP50 + cs) / 2)
					if cs > stats.CostTimeP90 {
						stats.CostTimeP90 = cs
					}
				}
				if req.InputSeconds > 0 {
					stats.CostSecPerInputSecP50 = rhRound6(cs / req.InputSeconds)
				}
			}
			if pts != nil && *pts > 0 {
				p := *pts
				if stats.PointsP50 <= 0 {
					stats.PointsP50 = p
					stats.PointsP90 = p
				} else {
					stats.PointsP50 = rhRound6((stats.PointsP50 + p) / 2)
					if p > stats.PointsP90 {
						stats.PointsP90 = p
					}
				}
				if req.InputSeconds > 0 {
					stats.PointsPerInputSecP50 = rhRound6(p / req.InputSeconds)
					stats.PointsPerInputSecP90 = rhRound6(stats.PointsP90 / req.InputSeconds)
				}
			}
			est := w.EstimatedRH
			if stats.PointsP50 > 0 {
				est = stats.PointsP50
			}
			avg := w.AvgRunningSeconds
			if stats.CostTimeP50 > 0 {
				avg = int(math.Round(stats.CostTimeP50))
			}
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_workflows SET stats = $2::jsonb, estimated_rh = $3, avg_running_seconds = $4, updated_at = NOW() WHERE id = $1`,
				w.ID, string(mustRHJSON(stats)), est, avg)

			return RunningHubTestRunResult{
				UpstreamTaskID: upTaskID,
				Status:         rhStatusSucceeded,
				SettleMode:     out.SettleMode,
				ChargedPoints:  pts,
				CostSeconds:    out.CostSeconds,
				Outputs:        out.Files,
				Stats:          stats,
			}, nil

		case "FAILED":
			return RunningHubTestRunResult{}, errors.New("试跑失败：上游返回 FAILED")
		}

		select {
		case <-ctx.Done():
			return RunningHubTestRunResult{}, ctx.Err()
		case <-pollTicker.C:
		}
	}
}

type RunningHubAdminTaskFilter struct {
	UserID    int64
	AppID     string
	Status    string
	AccountID int64
	Page      int
	PageSize  int
}

func (s *RunningHubService) AdminListTasks(ctx context.Context, f RunningHubAdminTaskFilter) ([]RunningHubTask, int64, error) {
	if s.db == nil {
		return nil, 0, ErrRunningHubNoDB
	}
	if f.Page <= 0 {
		f.Page = 1
	}
	if f.PageSize <= 0 || f.PageSize > 200 {
		f.PageSize = 20
	}
	var conds []string
	var args []any
	if f.UserID > 0 {
		args = append(args, f.UserID)
		conds = append(conds, fmt.Sprintf("t.user_id = $%d", len(args)))
	}
	if strings.TrimSpace(f.AppID) != "" {
		args = append(args, strings.TrimSpace(f.AppID))
		conds = append(conds, fmt.Sprintf("t.app_id = $%d", len(args)))
	}
	if strings.TrimSpace(f.Status) != "" {
		st := strings.TrimSpace(f.Status)
		if st == rhStatusSucceeded {
			conds = append(conds, "t.status IN ('succeeded', 'success')")
		} else {
			args = append(args, st)
			conds = append(conds, fmt.Sprintf("t.status = $%d", len(args)))
		}
	}
	if f.AccountID > 0 {
		args = append(args, f.AccountID)
		conds = append(conds, fmt.Sprintf("t.account_id = $%d", len(args)))
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + strings.Join(conds, " AND ")
	}

	var total int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM runninghub_tasks t`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	offset := (f.Page - 1) * f.PageSize
	qArgs := append(append([]any{}, args...), f.PageSize, offset)
	rows, err := s.db.QueryContext(ctx,
		rhTaskSelect+where+fmt.Sprintf(" ORDER BY t.created_at DESC, t.id DESC LIMIT $%d OFFSET $%d", len(args)+1, len(args)+2),
		qArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []RunningHubTask{}
	for rows.Next() {
		t, err := s.scanRHTask(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, t)
	}
	return out, total, rows.Err()
}

// AdminRefundTask manually refunds charged points on a settled task and records op='refund' in ledger (§3.8).
func (s *RunningHubService) AdminRefundTask(ctx context.Context, taskID string, reason string) (float64, error) {
	if s.db == nil {
		return 0, ErrRunningHubNoDB
	}
	t, err := s.loadTaskByID(ctx, taskID)
	if err != nil {
		return 0, err
	}
	if t.SettledAt == nil || t.ActualRH == nil || *t.ActualRH <= 0 {
		return 0, fmt.Errorf("%w: 该任务无可退积分", ErrRunningHubInvalidInput)
	}
	note := strings.TrimSpace(reason)
	if note == "" {
		note = "管理员手动退还任务积分"
	}
	reqID := "admin_task_refund:" + t.ID
	return s.RefundTaskCredits(ctx, t.userID, t.ID, *t.ActualRH, reqID, note)
}

// ── Background Workers (Dispatcher + 60s Settler + 10m Balance Sync + 1h Lot Expiry + 24h Drift) ──

func (s *RunningHubService) runSettler() {
	dispatchTick := time.NewTicker(rhDispatchEvery)
	settleTick := time.NewTicker(rhSettleEvery)
	syncTick := time.NewTicker(rhAccountSyncEvery)
	expireTick := time.NewTicker(rhExpireEvery)
	driftTick := time.NewTicker(rhDriftCheckEvery)
	defer dispatchTick.Stop()
	defer settleTick.Stop()
	defer syncTick.Stop()
	defer expireTick.Stop()
	defer driftTick.Stop()

	for {
		select {
		case <-s.stop:
			return
		case <-s.wakeCh:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			s.processQueueOnce(ctx)
			cancel()
		case <-dispatchTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			s.processQueueOnce(ctx)
			cancel()
		case <-settleTick.C:
			s.settleOpenTasks()
		case <-syncTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			s.SyncAllAccountStatuses(ctx)
			cancel()
		case <-expireTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if _, err := s.ExpireLots(ctx, s.nowUTC()); err != nil {
				log.Printf("[RunningHub] expire lots: %v", err)
			}
			cancel()
		case <-driftTick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			if _, err := s.CheckAllWorkflowsDrift(ctx); err != nil {
				log.Printf("[RunningHub] daily drift check: %v", err)
			}
			cancel()
		}
	}
}

func (s *RunningHubService) settleOpenTasks() {
	ctx, cancel := context.WithTimeout(context.Background(), rhSettleEvery)
	defer cancel()

	s.processQueueOnce(ctx)

	now := s.nowUTC()
	rows, err := s.db.QueryContext(ctx,
		rhTaskSelect+` WHERE t.settled_at IS NULL
		                 AND COALESCE(t.queue_state, 'dispatched') = 'dispatched'
		                 AND (t.next_attempt_at IS NULL OR t.next_attempt_at <= $1)
		               ORDER BY t.created_at LIMIT $2`,
		now, rhSettleBatch)
	if err != nil {
		log.Printf("[RunningHub] settler query: %v", err)
		return
	}
	var open []RunningHubTask
	for rows.Next() {
		t, err := s.scanRHTask(rows)
		if err != nil {
			log.Printf("[RunningHub] settler scan: %v", err)
			continue
		}
		open = append(open, t)
	}
	_ = rows.Close()
	for i := range open {
		if err := s.advance(ctx, &open[i]); err != nil {
			log.Printf("[RunningHub] settle %s: %v", open[i].ID, err)
		} else if rhIsTerminal(open[i].Status) {
			s.metrics.pollsSettled.Add(1)
		}
	}
	s.remirrorPendingOutputs(ctx)
}
