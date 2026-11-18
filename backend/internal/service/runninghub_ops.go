package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

const (
	RHErrorTypeInvalidInput      = "rh_invalid_input"
	RHErrorTypeInsufficientPoint = "rh_insufficient_points"
	RHErrorTypeDailyLimit        = "rh_daily_limit"
	RHErrorTypeAppUnavailable    = "rh_app_unavailable"
	RHErrorTypeTaskFailed        = "rh_task_failed"
	RHErrorTypeTimeout           = "rh_timeout"
	RHErrorTypeUpstreamBusy      = "rh_upstream_busy"
	RHErrorTypeOutputMirror      = "rh_output_mirror_failed"
)

type rhErrorLogSpec struct {
	TaskID               string
	UserID               int64
	GroupID              *int64
	AppID                string
	AppName              string
	PoolAccountID        int64
	PoolAccountName      string
	Phase                string
	ErrorType            string
	Owner                string
	Severity             string
	StatusCode           int
	UpstreamStatusCode   *int
	UserMessage          string
	UpstreamErrorMessage string
	Refunded             bool
	PointsCharged        float64
	PointsRefunded       float64
	RefundNote           string
	SecretToRedact       string
}

type rhErrorBodyPayload struct {
	TaskID          string  `json:"task_id,omitempty"`
	AppID           string  `json:"app_id,omitempty"`
	Refunded        bool    `json:"refunded"`
	PointsCharged   float64 `json:"points_charged"`
	PointsRefunded  float64 `json:"points_refunded"`
	RefundNote      string  `json:"refund_note"`
	PoolAccountID   int64   `json:"pool_account_id,omitempty"`
	PoolAccountName string  `json:"pool_account_name,omitempty"`
}

// RedactRunningHubUserErrorBody strips internal pool account identifiers from error_body
// before returning a RunningHub error detail to an end user (§3.12).
func RedactRunningHubUserErrorBody(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return raw
	}
	delete(payload, "pool_account_id")
	delete(payload, "pool_account_name")
	b, err := json.Marshal(payload)
	if err != nil {
		return raw
	}
	return string(b)
}

func truncateUTF8Safe(s string, maxChars int) string {
	if maxChars <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= maxChars {
		return s
	}
	return string(r[:maxChars]) + "…"
}

// recordRHErrorLog persists one row into ops_error_logs per final failure (§3.12).
// Mid-flight 605 / 421 account rotations never call this method.
func (s *RunningHubService) recordRHErrorLog(ctx context.Context, spec rhErrorLogSpec) {
	if s == nil || s.db == nil {
		return
	}
	bgCtx := context.WithoutCancel(ctx)

	// Deduplicate per final task failure so concurrent webhook + poller can never write twice.
	if spec.TaskID != "" {
		var exists bool
		if err := s.db.QueryRowContext(bgCtx,
			`SELECT EXISTS(SELECT 1 FROM ops_error_logs WHERE platform = 'runninghub' AND request_id = $1)`,
			spec.TaskID).Scan(&exists); err == nil && exists {
			return
		}
	}

	modelName := strings.TrimSpace(spec.AppName)
	if modelName == "" {
		modelName = strings.TrimSpace(spec.AppID)
	}
	if modelName == "" {
		modelName = "AI 应用"
	}
	endpoint := "/api/v1/rh/v1/tasks"
	if strings.TrimSpace(spec.AppID) != "" {
		endpoint = "/api/v1/rh/v1/apps/" + strings.TrimSpace(spec.AppID) + "/tasks"
	}

	bodyBytes, _ := json.Marshal(rhErrorBodyPayload{
		TaskID:          spec.TaskID,
		AppID:           spec.AppID,
		Refunded:        spec.Refunded,
		PointsCharged:   spec.PointsCharged,
		PointsRefunded:  spec.PointsRefunded,
		RefundNote:      spec.RefundNote,
		PoolAccountID:   spec.PoolAccountID,
		PoolAccountName: spec.PoolAccountName,
	})

	var uidPtr *int64
	if spec.UserID > 0 {
		u := spec.UserID
		uidPtr = &u
	}
	var upMsgPtr *string
	if rawUp := strings.TrimSpace(spec.UpstreamErrorMessage); rawUp != "" {
		redacted := truncateUTF8Safe(redactRHString(rawUp, spec.SecretToRedact), 1000)
		upMsgPtr = &redacted
	}
	reqType := int16(1) // sync/task request
	statusCode := spec.StatusCode
	if statusCode < 400 {
		statusCode = 502
	}
	now := s.nowUTC()

	input := &OpsInsertErrorLogInput{
		RequestID:            spec.TaskID,
		UserID:               uidPtr,
		AccountID:            nil, // Gateway account column intentionally NULL (§3.12)
		GroupID:              spec.GroupID,
		Platform:             "runninghub",
		Model:                modelName,
		RequestedModel:       modelName,
		RequestPath:          endpoint,
		InboundEndpoint:      endpoint,
		RequestType:          &reqType,
		ErrorPhase:           spec.Phase,
		ErrorType:            spec.ErrorType,
		Severity:             spec.Severity,
		StatusCode:           statusCode,
		IsBusinessLimited:    false,
		ErrorMessage:         spec.UserMessage,
		ErrorBody:            string(bodyBytes),
		ErrorSource:          "runninghub",
		ErrorOwner:           spec.Owner,
		UpstreamStatusCode:   spec.UpstreamStatusCode,
		UpstreamErrorMessage: upMsgPtr,
		CreatedAt:            now,
	}

	if s.opsRepo != nil {
		_, _ = s.opsRepo.InsertErrorLog(bgCtx, input)
		return
	}

	// Direct fallback when OpsRepository wasn't injected (e.g. standalone service integration tests).
	_, _ = s.db.ExecContext(bgCtx,
		`INSERT INTO ops_error_logs (
		   request_id, user_id, account_id, group_id, platform, model, requested_model,
		   request_path, inbound_endpoint, request_type, error_phase, error_type, severity,
		   status_code, is_business_limited, is_count_tokens, error_message, error_body,
		   error_source, error_owner, upstream_status_code, upstream_error_message, created_at
		 ) VALUES (
		   NULLIF($1,''), $2, NULL, $3, 'runninghub', $4, $4,
		   $5, $5, 1, $6, $7, $8,
		   $9, FALSE, FALSE, $10, $11,
		   'runninghub', $12, $13, $14, $15
		 )`,
		input.RequestID, input.UserID, input.GroupID, input.Model,
		input.RequestPath, input.ErrorPhase, input.ErrorType, input.Severity,
		input.StatusCode, input.ErrorMessage, input.ErrorBody,
		input.ErrorOwner, input.UpstreamStatusCode, input.UpstreamErrorMessage, input.CreatedAt,
	)
}

// ── Observability Metrics, Alerts, Reports & Reconciliation (§3.8, §3.10, §3.11) ──

type RunningHubObservabilityMetrics struct {
	SubmitsTotal            int64   `json:"submits_total"`
	QueueLength             int     `json:"queue_length"`
	AvgQueueWaitSeconds     float64 `json:"avg_queue_wait_seconds"`
	PoolTotalConcurrency    int     `json:"pool_total_concurrency"`
	PoolInFlight            int     `json:"pool_in_flight"`
	PoolRemainingPoints     float64 `json:"pool_remaining_points"`
	Upstream605Count        int64   `json:"upstream_605_count"`
	Upstream421Count        int64   `json:"upstream_421_count"`
	ExternalOccupancyAlerts int64   `json:"external_occupancy_alerts"`
	MirrorFailures          int64   `json:"mirror_failures"`
	FailureRate24h          float64 `json:"failure_rate_24h"`
	WebhookArrivalRate24h   float64 `json:"webhook_arrival_rate_24h"`
	AvgSettleLatencySeconds float64 `json:"avg_settle_latency_seconds"`
	TodayUpstreamPoints     float64 `json:"today_upstream_points"`
	TodayChargedPoints      float64 `json:"today_charged_points"`
}

type RunningHubAlert struct {
	Code      string    `json:"code"`
	Severity  string    `json:"severity"` // P1 | P2 | P3
	Title     string    `json:"title"`
	Detail    string    `json:"detail"`
	CreatedAt time.Time `json:"created_at"`
}

func (s *RunningHubService) GetObservabilityMetrics(ctx context.Context) (RunningHubObservabilityMetrics, error) {
	var m RunningHubObservabilityMetrics
	if s.db == nil {
		return m, ErrRunningHubNoDB
	}
	now := s.nowUTC()
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	dayAgo := now.Add(-24 * time.Hour)

	m.SubmitsTotal = s.metrics.submits.Load()
	m.Upstream605Count = s.metrics.code605.Load()
	m.Upstream421Count = s.metrics.code421.Load()
	m.ExternalOccupancyAlerts = s.metrics.externalOccupancy.Load()
	m.MirrorFailures = s.metrics.mirrorFailures.Load()

	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(AVG(EXTRACT(EPOCH FROM ($1 - created_at))), 0)
		 FROM runninghub_tasks
		 WHERE settled_at IS NULL AND COALESCE(queue_state, 'dispatched') = 'waiting'`,
		now).Scan(&m.QueueLength, &m.AvgQueueWaitSeconds)

	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(max_concurrency), 0), COALESCE(SUM(in_flight), 0), COALESCE(SUM(COALESCE(point_balance, 0)), 0)
		 FROM runninghub_accounts WHERE enabled`).
		Scan(&m.PoolTotalConcurrency, &m.PoolInFlight, &m.PoolRemainingPoints)

	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(COALESCE(upstream_points, 0)), 0), COALESCE(SUM(COALESCE(actual_rh, 0)), 0)
		 FROM runninghub_tasks
		 WHERE settled_at >= $1`,
		dayStart).Scan(&m.TodayUpstreamPoints, &m.TodayChargedPoints)

	var total24h, failed24h, webhook24h int64
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(CASE WHEN status IN ('failed', 'timeout') THEN 1 ELSE 0 END), 0),
		        COALESCE(SUM(CASE WHEN webhook_received_at IS NOT NULL THEN 1 ELSE 0 END), 0),
		        COALESCE(AVG(GREATEST(EXTRACT(EPOCH FROM (settled_at - COALESCE(started_at, created_at))) - COALESCE(cost_seconds, 0), 0)), 0)
		 FROM runninghub_tasks
		 WHERE settled_at >= $1`,
		dayAgo).Scan(&total24h, &failed24h, &webhook24h, &m.AvgSettleLatencySeconds)
	if total24h > 0 {
		m.FailureRate24h = float64(failed24h) / float64(total24h)
		m.WebhookArrivalRate24h = float64(webhook24h) / float64(total24h)
	}
	return m, nil
}

func (s *RunningHubService) ListAlerts(ctx context.Context) ([]RunningHubAlert, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	now := s.nowUTC()
	st, _ := s.GetSettings(ctx)
	alerts := []RunningHubAlert{}

	accounts, _ := s.ListAccounts(ctx)
	var totalPoolPts float64
	var totalSevenDayPts float64
	for _, a := range accounts {
		if !a.Enabled {
			continue
		}
		totalSevenDayPts += a.SevenDayPoints
		if a.PointBalance != nil {
			totalPoolPts += *a.PointBalance
			if st.LowAccountPointsThreshold > 0 && *a.PointBalance < st.LowAccountPointsThreshold {
				alerts = append(alerts, RunningHubAlert{
					Code:      "account_low_points",
					Severity:  "P2",
					Title:     fmt.Sprintf("号池账号「%s」积分低于阈值", a.Name),
					Detail:    fmt.Sprintf("当前剩余 %.1f 积分，低于阈值 %.1f 积分", *a.PointBalance, st.LowAccountPointsThreshold),
					CreatedAt: now,
				})
			}
		}
		if a.MemberExpiresAt != nil && a.MemberExpiresAt.Before(now.Add(3*24*time.Hour)) {
			alerts = append(alerts, RunningHubAlert{
				Code:      "account_expiring_soon",
				Severity:  "P2",
				Title:     fmt.Sprintf("号池账号「%s」会员即将到期", a.Name),
				Detail:    fmt.Sprintf("会员到期时间：%s", a.MemberExpiresAt.Format("2006-01-02 15:04")),
				CreatedAt: now,
			})
		}
		if a.UpstreamTaskCounts > a.InFlight {
			alerts = append(alerts, RunningHubAlert{
				Code:      "account_external_occupancy",
				Severity:  "P1",
				Title:     fmt.Sprintf("号池账号「%s」存在外部任务占用", a.Name),
				Detail:    fmt.Sprintf("上游占用 %d > 本地在途 %d，疑似有人在网站端使用该账号", a.UpstreamTaskCounts, a.InFlight),
				CreatedAt: now,
			})
		}
	}

	avgDaily := totalSevenDayPts / 7.0
	if avgDaily > 0 && totalPoolPts > 0 {
		daysLeft := totalPoolPts / avgDaily
		if daysLeft < 5 {
			sev := "P2"
			if daysLeft < 3 {
				sev = "P1"
			}
			alerts = append(alerts, RunningHubAlert{
				Code:      "pool_days_low",
				Severity:  sev,
				Title:     "号池剩余可用天数不足",
				Detail:    fmt.Sprintf("按近 7 日均值 %.1f 积分/天推算，号池剩余 %.1f 积分仅够约 %.1f 天，请及时补购", avgDaily, totalPoolPts, daysLeft),
				CreatedAt: now,
			})
		}
	}

	var userLiability float64
	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(remaining + held), 0) FROM runninghub_credit_lots WHERE expires_at > $1 OR held > 0`,
		now).Scan(&userLiability)
	if userLiability > 0 && totalPoolPts > 0 && userLiability > totalPoolPts {
		alerts = append(alerts, RunningHubAlert{
			Code:      "user_points_exceed_pool",
			Severity:  "P1",
			Title:     "用户未消耗积分超过号池剩余积分",
			Detail:    fmt.Sprintf("用户未消耗积分合计 %.1f > 号池剩余积分 %.1f，建议补购号池积分或暂停积分包售卖", userLiability, totalPoolPts),
			CreatedAt: now,
		})
	}

	var brokenCount int
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM runninghub_workflows WHERE status = 'broken'`).Scan(&brokenCount)
	if brokenCount > 0 {
		alerts = append(alerts, RunningHubAlert{
			Code:      "workflow_broken",
			Severity:  "P1",
			Title:     "存在因上游漂移失效的 AI 应用",
			Detail:    fmt.Sprintf("当前有 %d 个应用状态为 broken，请检查节点配置并重新试跑上架", brokenCount),
			CreatedAt: now,
		})
	}

	metrics, _ := s.GetObservabilityMetrics(ctx)
	if metrics.FailureRate24h > 0.10 {
		alerts = append(alerts, RunningHubAlert{
			Code:      "high_failure_rate",
			Severity:  "P1",
			Title:     "近 24 小时生成失败率超过 10%",
			Detail:    fmt.Sprintf("当前 24h 失败率为 %.1f%%", metrics.FailureRate24h*100),
			CreatedAt: now,
		})
	}
	if metrics.AvgSettleLatencySeconds > 600 {
		alerts = append(alerts, RunningHubAlert{
			Code:      "high_settle_latency",
			Severity:  "P2",
			Title:     "任务平均结算延迟超过 10 分钟",
			Detail:    fmt.Sprintf("当前平均结算延迟 %.0f 秒", metrics.AvgSettleLatencySeconds),
			CreatedAt: now,
		})
	}

	var reconDiffCount int
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runninghub_account_reconciliations WHERE day >= $1::date - 3 AND alerted = TRUE`,
		now).Scan(&reconDiffCount)
	if reconDiffCount > 0 {
		alerts = append(alerts, RunningHubAlert{
			Code:      "reconciliation_drift",
			Severity:  "P1",
			Title:     "号池积分对账差异超过 1%",
			Detail:    fmt.Sprintf("近 3 天有 %d 条账号对账记录差异超过 1%%，请排查网站端手动消耗", reconDiffCount),
			CreatedAt: now,
		})
	}
	return alerts, nil
}

type RunningHubDailyReportRow struct {
	Day            string  `json:"day"`
	PackageRevenue float64 `json:"package_revenue_cny"`
	UpstreamPoints float64 `json:"upstream_points"`
	ChargedPoints  float64 `json:"charged_points"`
	PoolCostCNY    float64 `json:"pool_cost_cny"`
	GrossProfitCNY float64 `json:"gross_profit_cny"`
	TaskCount      int64   `json:"task_count"`
	FailedCount    int64   `json:"failed_count"`
}

type RunningHubAppReportRow struct {
	AppID         string  `json:"app_id"`
	AppName       string  `json:"app_name"`
	Status        string  `json:"status"`
	TaskCount     int64   `json:"task_count"`
	FailureRate   float64 `json:"failure_rate"`
	CostTimeP50   float64 `json:"cost_time_p50"`
	CostTimeP90   float64 `json:"cost_time_p90"`
	PointsP50     float64 `json:"points_p50"`
	PointsP90     float64 `json:"points_p90"`
	ChargedPoints float64 `json:"charged_points"`
}

type RunningHubBusinessReport struct {
	UserUnconsumedPoints   float64                    `json:"user_unconsumed_points"`
	PoolRemainingPoints    float64                    `json:"pool_remaining_points"`
	PoolEarliestExpiresAt  *time.Time                 `json:"pool_earliest_expires_at,omitempty"`
	AvgDailyUpstreamPoints float64                    `json:"avg_daily_upstream_points_7d"`
	PoolAvailableDays      *float64                   `json:"pool_available_days,omitempty"`
	PoolPointsPurchased    float64                    `json:"pool_points_purchased"`
	PoolPointsConsumed     float64                    `json:"pool_points_consumed"`
	PoolPointsExpiredLoss  float64                    `json:"pool_points_expired_loss"`
	PoolPurchaseCostCNY    float64                    `json:"pool_purchase_cost_cny"`
	PackageRevenueCNY      float64                    `json:"package_revenue_cny"`
	PaymentChannelFeeCNY   float64                    `json:"payment_channel_fee_cny"`
	GrossProfitCNY         float64                    `json:"gross_profit_cny"`
	FailureRate            float64                    `json:"failure_rate"`
	Daily                  []RunningHubDailyReportRow `json:"daily"`
	Apps                   []RunningHubAppReportRow   `json:"apps"`
}

func rhPercentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	idx := p * float64(len(sorted)-1)
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return sorted[lo]
	}
	frac := idx - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

func (s *RunningHubService) GetBusinessReport(ctx context.Context, days int) (RunningHubBusinessReport, error) {
	var rep RunningHubBusinessReport
	if s.db == nil {
		return rep, ErrRunningHubNoDB
	}
	if days <= 0 || days > 90 {
		days = 30
	}
	now := s.nowUTC()
	since := now.AddDate(0, 0, -days)
	st, _ := s.GetSettings(ctx)
	pointCost := st.PointCostCNY
	if pointCost <= 0 {
		pointCost = 0.010
	}

	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(remaining + held), 0) FROM runninghub_credit_lots WHERE expires_at > $1 OR held > 0`,
		now).Scan(&rep.UserUnconsumedPoints)

	var earliest sql.NullTime
	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(COALESCE(point_balance, 0)), 0), MIN(member_expires_at)
		 FROM runninghub_accounts WHERE enabled`).
		Scan(&rep.PoolRemainingPoints, &earliest)
	if earliest.Valid {
		tm := earliest.Time
		rep.PoolEarliestExpiresAt = &tm
	}

	var sevenDayPts float64
	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(COALESCE(upstream_points, 0)), 0)
		 FROM runninghub_tasks WHERE settled_at >= $1`,
		now.Add(-7*24*time.Hour)).Scan(&sevenDayPts)
	rep.AvgDailyUpstreamPoints = sevenDayPts / 7.0
	if rep.AvgDailyUpstreamPoints > 0 {
		d := rep.PoolRemainingPoints / rep.AvgDailyUpstreamPoints
		rep.PoolAvailableDays = &d
	}

	_ = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(points_purchased), 0), COALESCE(SUM(expired_loss_points), 0), COALESCE(SUM(cost_cny), 0)
		 FROM runninghub_account_renewals WHERE created_at >= $1`,
		since).Scan(&rep.PoolPointsPurchased, &rep.PoolPointsExpiredLoss, &rep.PoolPurchaseCostCNY)

	var totalTasks, failedTasks int64
	_ = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(CASE WHEN status IN ('failed', 'timeout') THEN 1 ELSE 0 END), 0),
		        COALESCE(SUM(COALESCE(upstream_points, 0)), 0)
		 FROM runninghub_tasks WHERE settled_at >= $1`,
		since).Scan(&totalTasks, &failedTasks, &rep.PoolPointsConsumed)
	if totalTasks > 0 {
		rep.FailureRate = float64(failedTasks) / float64(totalTasks)
	}

	// Revenue from payment_orders (if table exists in DB; safe ignore in minimal unit schemas)
	dailyRev := map[string]float64{}
	dailyFee := map[string]float64{}
	if rows, err := s.db.QueryContext(ctx,
		`SELECT TO_CHAR(COALESCE(paid_at, created_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD'),
		        COALESCE(SUM(GREATEST(pay_amount - COALESCE(refund_amount, 0), 0)), 0),
		        COALESCE(SUM(GREATEST(pay_amount - COALESCE(refund_amount, 0), 0) * COALESCE(fee_rate, 0)), 0)
		 FROM payment_orders
		 WHERE order_type = 'rh_points'
		   AND status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
		   AND COALESCE(paid_at, created_at) >= $1
		 GROUP BY 1`, since); err == nil {
		for rows.Next() {
			var d string
			var rev, fee float64
			if rows.Scan(&d, &rev, &fee) == nil {
				dailyRev[d] = rev
				dailyFee[d] = fee
				rep.PackageRevenueCNY += rev
				rep.PaymentChannelFeeCNY += fee
			}
		}
		_ = rows.Close()
	}

	effectivePoolCost := rep.PoolPurchaseCostCNY
	if effectivePoolCost == 0 && rep.PoolPointsConsumed > 0 {
		effectivePoolCost = (rep.PoolPointsConsumed + rep.PoolPointsExpiredLoss) * pointCost
	}
	rep.GrossProfitCNY = rep.PackageRevenueCNY - effectivePoolCost - rep.PaymentChannelFeeCNY

	// Daily task breakdown
	dailyMap := map[string]*RunningHubDailyReportRow{}
	for d, rev := range dailyRev {
		dailyMap[d] = &RunningHubDailyReportRow{Day: d, PackageRevenue: rev}
	}
	if rows, err := s.db.QueryContext(ctx,
		`SELECT TO_CHAR(settled_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'),
		        COUNT(*),
		        COALESCE(SUM(CASE WHEN status IN ('failed', 'timeout') THEN 1 ELSE 0 END), 0),
		        COALESCE(SUM(COALESCE(upstream_points, 0)), 0),
		        COALESCE(SUM(COALESCE(actual_rh, 0)), 0)
		 FROM runninghub_tasks
		 WHERE settled_at >= $1
		 GROUP BY 1`, since); err == nil {
		for rows.Next() {
			var d string
			var cnt, fcnt int64
			var upPts, chPts float64
			if rows.Scan(&d, &cnt, &fcnt, &upPts, &chPts) == nil {
				row := dailyMap[d]
				if row == nil {
					row = &RunningHubDailyReportRow{Day: d}
					dailyMap[d] = row
				}
				row.TaskCount = cnt
				row.FailedCount = fcnt
				row.UpstreamPoints = upPts
				row.ChargedPoints = chPts
			}
		}
		_ = rows.Close()
	}
	rep.Daily = make([]RunningHubDailyReportRow, 0, len(dailyMap))
	for _, r := range dailyMap {
		r.PoolCostCNY = r.UpstreamPoints * pointCost
		r.GrossProfitCNY = r.PackageRevenue - r.PoolCostCNY - dailyFee[r.Day]
		rep.Daily = append(rep.Daily, *r)
	}
	sort.Slice(rep.Daily, func(i, j int) bool { return rep.Daily[i].Day > rep.Daily[j].Day })

	// Per-app P50 / P90 report
	rep.Apps = []RunningHubAppReportRow{}
	wfs, _ := s.ListWorkflows(ctx, false)
	for _, wf := range wfs {
		ar := RunningHubAppReportRow{
			AppID:   wf.WebappID,
			AppName: wf.Name,
			Status:  wf.Status,
		}
		var costs, pts []float64
		var fcnt int64
		if rows, err := s.db.QueryContext(ctx,
			`SELECT status, COALESCE(cost_seconds, 0), COALESCE(upstream_points, 0), COALESCE(actual_rh, 0)
			 FROM runninghub_tasks WHERE app_id = $1 AND settled_at >= $2`,
			wf.WebappID, since); err == nil {
			for rows.Next() {
				var stStr string
				var cs int
				var up, ch float64
				if rows.Scan(&stStr, &cs, &up, &ch) == nil {
					ar.TaskCount++
					ar.ChargedPoints += ch
					if stStr == rhStatusFailed || stStr == rhStatusTimeout {
						fcnt++
					} else {
						if cs > 0 {
							costs = append(costs, float64(cs))
						}
						if up > 0 {
							pts = append(pts, up)
						}
					}
				}
			}
			_ = rows.Close()
		}
		if ar.TaskCount > 0 {
			ar.FailureRate = float64(fcnt) / float64(ar.TaskCount)
		}
		sort.Float64s(costs)
		sort.Float64s(pts)
		ar.CostTimeP50 = rhPercentile(costs, 0.50)
		ar.CostTimeP90 = rhPercentile(costs, 0.90)
		ar.PointsP50 = rhPercentile(pts, 0.50)
		ar.PointsP90 = rhPercentile(pts, 0.90)
		rep.Apps = append(rep.Apps, ar)
	}
	return rep, nil
}

type RunningHubAccountReconciliation struct {
	ID                 int64     `json:"id"`
	AccountID          int64     `json:"account_id"`
	AccountName        string    `json:"account_name"`
	Day                string    `json:"day"`
	StartBalance       *float64  `json:"start_balance,omitempty"`
	EndBalance         *float64  `json:"end_balance,omitempty"`
	PurchasedPoints    float64   `json:"purchased_points"`
	ExpiredPoints      float64   `json:"expired_points"`
	TaskUpstreamPoints float64   `json:"task_upstream_points"`
	DiffPoints         float64   `json:"diff_points"`
	DiffRatio          float64   `json:"diff_ratio"`
	Alerted            bool      `json:"alerted"`
	CreatedAt          time.Time `json:"created_at"`
}

// RunDailyReconciliation refreshes pool balances and compares each account's balance delta
// against settled runninghub_tasks upstream_points, flagging >1% drift (§3.8, §3.10).
func (s *RunningHubService) RunDailyReconciliation(ctx context.Context, day time.Time) ([]RunningHubAccountReconciliation, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	dayUTC := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	nextDay := dayUTC.Add(24 * time.Hour)
	s.SyncAllAccountStatuses(ctx)

	accounts, err := s.ListAccounts(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]RunningHubAccountReconciliation, 0, len(accounts))
	for _, a := range accounts {
		if a.PointBalance == nil {
			continue
		}
		endBal := *a.PointBalance
		var prevEnd sql.NullFloat64
		_ = s.db.QueryRowContext(ctx,
			`SELECT end_balance FROM runninghub_account_reconciliations
			 WHERE account_id = $1 AND day < $2::date ORDER BY day DESC LIMIT 1`,
			a.ID, dayUTC).Scan(&prevEnd)

		var purchased, expired float64
		_ = s.db.QueryRowContext(ctx,
			`SELECT COALESCE(SUM(points_purchased), 0), COALESCE(SUM(expired_loss_points), 0)
			 FROM runninghub_account_renewals
			 WHERE account_id = $1 AND created_at >= $2 AND created_at < $3`,
			a.ID, dayUTC, nextDay).Scan(&purchased, &expired)

		var taskPts float64
		_ = s.db.QueryRowContext(ctx,
			`SELECT COALESCE(SUM(COALESCE(upstream_points, 0)), 0)
			 FROM runninghub_tasks
			 WHERE account_id = $1 AND settled_at >= $2 AND settled_at < $3`,
			a.ID, dayUTC, nextDay).Scan(&taskPts)

		var startPtr *float64
		var diffPts, diffRatio float64
		if prevEnd.Valid {
			sb := prevEnd.Float64
			startPtr = &sb
			expectedDelta := sb + purchased - expired - endBal
			diffPts = expectedDelta - taskPts
			denom := math.Max(math.Max(taskPts, math.Abs(expectedDelta)), 1.0)
			diffRatio = math.Abs(diffPts) / denom
		}
		alerted := startPtr != nil && math.Abs(diffPts) >= 1.0 && diffRatio > 0.01

		var rec RunningHubAccountReconciliation
		rec.AccountID = a.ID
		rec.AccountName = a.Name
		rec.Day = dayUTC.Format("2006-01-02")
		rec.StartBalance = startPtr
		rec.EndBalance = &endBal
		rec.PurchasedPoints = purchased
		rec.ExpiredPoints = expired
		rec.TaskUpstreamPoints = taskPts
		rec.DiffPoints = diffPts
		rec.DiffRatio = diffRatio
		rec.Alerted = alerted

		_ = s.db.QueryRowContext(ctx,
			`INSERT INTO runninghub_account_reconciliations(
			   account_id, day, start_balance, end_balance, purchased_points, expired_points,
			   task_upstream_points, diff_points, diff_ratio, alerted
			 ) VALUES ($1, $2::date, $3, $4, $5, $6, $7, $8, $9, $10)
			 ON CONFLICT (account_id, day) DO UPDATE SET
			   start_balance        = EXCLUDED.start_balance,
			   end_balance          = EXCLUDED.end_balance,
			   purchased_points     = EXCLUDED.purchased_points,
			   expired_points       = EXCLUDED.expired_points,
			   task_upstream_points = EXCLUDED.task_upstream_points,
			   diff_points          = EXCLUDED.diff_points,
			   diff_ratio           = EXCLUDED.diff_ratio,
			   alerted              = EXCLUDED.alerted
			 RETURNING id, created_at`,
			a.ID, dayUTC, startPtr, endBal, purchased, expired, taskPts, diffPts, diffRatio, alerted,
		).Scan(&rec.ID, &rec.CreatedAt)
		out = append(out, rec)
	}
	return out, nil
}

func (s *RunningHubService) ListReconciliations(ctx context.Context, limit int) ([]RunningHubAccountReconciliation, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	if limit <= 0 || limit > 200 {
		limit = 60
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT r.id, r.account_id, COALESCE(a.name, ''), TO_CHAR(r.day, 'YYYY-MM-DD'),
		        r.start_balance, r.end_balance, r.purchased_points, r.expired_points,
		        r.task_upstream_points, r.diff_points, r.diff_ratio, r.alerted, r.created_at
		 FROM runninghub_account_reconciliations r
		 LEFT JOIN runninghub_accounts a ON a.id = r.account_id
		 ORDER BY r.day DESC, r.account_id ASC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubAccountReconciliation{}
	for rows.Next() {
		var r RunningHubAccountReconciliation
		var sb, eb sql.NullFloat64
		if err := rows.Scan(
			&r.ID, &r.AccountID, &r.AccountName, &r.Day,
			&sb, &eb, &r.PurchasedPoints, &r.ExpiredPoints,
			&r.TaskUpstreamPoints, &r.DiffPoints, &r.DiffRatio, &r.Alerted, &r.CreatedAt,
		); err != nil {
			return nil, err
		}
		if sb.Valid {
			v := sb.Float64
			r.StartBalance = &v
		}
		if eb.Valid {
			v := eb.Float64
			r.EndBalance = &v
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
