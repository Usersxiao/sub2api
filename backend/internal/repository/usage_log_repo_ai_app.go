package repository

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/pkg/usagestats"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/lib/pq"
)

const (
	UsageSourceAll   = "all"
	UsageSourceModel = "model"
	UsageSourceAIApp = "ai_app"
)

func normalizeUsageSourceFilter(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case UsageSourceModel:
		return UsageSourceModel
	case UsageSourceAIApp:
		return UsageSourceAIApp
	default:
		return UsageSourceAll
	}
}

func modelMatchesUsageFilters(f UsageLogFilters) bool {
	src := normalizeUsageSourceFilter(f.Source)
	if src == UsageSourceAIApp {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(f.BillingMode), "rh_points") {
		return false
	}
	if strings.HasPrefix(strings.TrimSpace(f.RequestID), "rh_") {
		return false
	}
	return true
}

func aiAppMatchesUsageFilters(f UsageLogFilters) bool {
	src := normalizeUsageSourceFilter(f.Source)
	if src == UsageSourceModel {
		return false
	}
	// Gateway-specific filters do not apply to RunningHub AI app tasks.
	if f.APIKeyID > 0 || f.AccountID > 0 || f.Stream != nil || f.NativeCompactionV2 != nil || f.BillingType != nil || f.UpstreamModelMismatch != nil {
		return false
	}
	if bm := strings.TrimSpace(f.BillingMode); bm != "" && !strings.EqualFold(bm, "rh_points") {
		return false
	}
	return true
}

func (r *usageLogRepository) hasRunningHubTasksTable(ctx context.Context) bool {
	if r == nil || r.sql == nil {
		return false
	}
	r.rhTableOnce.Do(func() {
		var exists bool
		_ = scanSingleRow(ctx, r.sql, `SELECT to_regclass('runninghub_tasks') IS NOT NULL`, nil, &exists)
		r.rhTableExists = exists
	})
	return r.rhTableExists
}

func encodeUsageCursor(createdAt time.Time, sortKey string) string {
	raw := createdAt.UTC().Format(time.RFC3339Nano) + "|" + sortKey
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeUsageCursor(cursor string) (time.Time, string, bool) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return time.Time{}, "", false
	}
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		b, err = base64.StdEncoding.DecodeString(cursor)
		if err != nil {
			return time.Time{}, "", false
		}
	}
	parts := strings.SplitN(string(b), "|", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
		return time.Time{}, "", false
	}
	tm, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, "", false
	}
	return tm.UTC(), parts[1], true
}

// settledRHTaskConsumptionCondition enforces §3.12 line 485:
// task is settled AND (actual_rh > 0 OR was dispatched upstream and failed/cancelled with refund).
const settledRHTaskConsumptionCondition = `rt.settled_at IS NOT NULL AND (COALESCE(rt.actual_rh, 0) > 0 OR (rt.account_id IS NOT NULL AND rt.upstream_task_id NOT LIKE 'pending:%'))`

func buildRHTasksUsageWhere(startArg int, f UsageLogFilters) ([]string, []any) {
	conds := []string{settledRHTaskConsumptionCondition}
	var args []any
	next := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", startArg+len(args)-1)
	}
	if f.UserID > 0 {
		conds = append(conds, "rt.user_id = "+next(f.UserID))
	}
	if f.GroupID > 0 {
		conds = append(conds, "rt.group_id = "+next(f.GroupID))
	}
	if rid := strings.TrimSpace(f.RequestID); rid != "" {
		cleanID := strings.TrimPrefix(rid, "rh_")
		conds = append(conds, "rt.id::text = "+next(cleanID))
	}
	if m := strings.TrimSpace(f.Model); m != "" {
		like := "%" + m + "%"
		p := next(like)
		conds = append(conds, fmt.Sprintf("(COALESCE(NULLIF(w.name, ''), rt.app_id) ILIKE %s OR rt.app_id ILIKE %s)", p, p))
	}
	if f.StartTime != nil {
		conds = append(conds, "rt.created_at >= "+next(*f.StartTime))
	}
	if f.EndTime != nil {
		conds = append(conds, "rt.created_at < "+next(*f.EndTime))
	}
	return conds, args
}

func buildUsageLogsWhereForMerge(startArg int, f UsageLogFilters) ([]string, []any) {
	conds := make([]string, 0, 9)
	args := make([]any, 0, 9)
	add := func(colOp string, v any) {
		args = append(args, v)
		conds = append(conds, fmt.Sprintf("%s $%d", colOp, startArg+len(args)-1))
	}
	if f.UserID > 0 {
		add("user_id =", f.UserID)
	}
	if f.APIKeyID > 0 {
		add("api_key_id =", f.APIKeyID)
	}
	if f.AccountID > 0 {
		add("account_id =", f.AccountID)
	}
	if f.GroupID > 0 {
		add("group_id =", f.GroupID)
	}
	if rid := strings.TrimSpace(f.RequestID); rid != "" {
		add("request_id =", rid)
	}
	if m := strings.TrimSpace(f.Model); m != "" {
		args = append(args, m)
		idx := startArg + len(args) - 1
		conds = append(conds, fmt.Sprintf("COALESCE(NULLIF(TRIM(requested_model), ''), model) = $%d", idx))
	}
	if f.RequestType != nil {
		c, cArgs := buildRequestTypeFilterCondition(startArg+len(args), *f.RequestType)
		conds = append(conds, c)
		args = append(args, cArgs...)
	} else if f.Stream != nil {
		add("stream =", *f.Stream)
	}
	if f.NativeCompactionV2 != nil {
		add("native_compaction_v2 =", *f.NativeCompactionV2)
	}
	if f.BillingType != nil {
		add("billing_type =", int16(*f.BillingType))
	}
	if bm := strings.TrimSpace(f.BillingMode); bm != "" {
		add("billing_mode =", bm)
	}
	if f.UpstreamModelMismatch != nil {
		conds = append(conds, upstreamModelMismatchCondition("upstream_model_mismatch", *f.UpstreamModelMismatch))
	}
	if f.StartTime != nil {
		add("created_at >=", *f.StartTime)
	}
	if f.EndTime != nil {
		add("created_at <", *f.EndTime)
	}
	return conds, args
}

type mergedUsageIndexRow struct {
	source    string
	sortKey   string
	ulID      int64
	rhID      string
	createdAt time.Time
}

// listMergedUsageWithAIApps executes a SQL UNION ALL over usage_logs and settled runninghub_tasks
// with deterministic (created_at, sort_key) cursor & offset pagination (§3.12, D-11).
func (r *usageLogRepository) listMergedUsageWithAIApps(
	ctx context.Context,
	params pagination.PaginationParams,
	filters UsageLogFilters,
) ([]service.UsageLog, *pagination.PaginationResult, error) {
	incModel := modelMatchesUsageFilters(filters)
	incAIApp := aiAppMatchesUsageFilters(filters)
	if !incModel && !incAIApp {
		return []service.UsageLog{}, paginationResultFromTotal(0, params), nil
	}

	var branches []string
	var args []any

	if incModel {
		ulConds, ulArgs := buildUsageLogsWhereForMerge(len(args)+1, filters)
		args = append(args, ulArgs...)
		branches = append(branches, fmt.Sprintf(`
			SELECT
				'model'::text AS source,
				('ul_' || LPAD(id::text, 20, '0')) AS sort_key,
				id AS ul_id,
				''::text AS rh_id,
				created_at
			FROM usage_logs
			%s`, buildWhere(ulConds)))
	}

	if incAIApp {
		rhConds, rhArgs := buildRHTasksUsageWhere(len(args)+1, filters)
		args = append(args, rhArgs...)
		branches = append(branches, fmt.Sprintf(`
			SELECT
				'ai_app'::text AS source,
				('rh_' || rt.id::text) AS sort_key,
				0::bigint AS ul_id,
				rt.id::text AS rh_id,
				rt.created_at
			FROM runninghub_tasks rt
			LEFT JOIN runninghub_workflows w ON w.webapp_id = rt.app_id
			%s`, buildWhere(rhConds)))
	}

	unionSQL := strings.Join(branches, "\nUNION ALL\n")
	sortDir := strings.ToUpper(params.NormalizedSortOrder(pagination.SortOrderDesc))

	// Total count across selected branches (before cursor window).
	var total int64
	countSQL := fmt.Sprintf("SELECT COUNT(*) FROM (%s) merged_count", unionSQL)
	if err := scanSingleRow(ctx, r.sql, countSQL, args, &total); err != nil {
		return nil, nil, err
	}

	var outerConds []string
	listArgs := append([]any{}, args...)
	useCursor := false
	if curTime, curKey, ok := decodeUsageCursor(filters.Cursor); ok {
		useCursor = true
		tPos := len(listArgs) + 1
		kPos := len(listArgs) + 2
		listArgs = append(listArgs, curTime, curKey)
		if sortDir == "ASC" {
			outerConds = append(outerConds, fmt.Sprintf("(merged.created_at > $%d OR (merged.created_at = $%d AND merged.sort_key > $%d))", tPos, tPos, kPos))
		} else {
			outerConds = append(outerConds, fmt.Sprintf("(merged.created_at < $%d OR (merged.created_at = $%d AND merged.sort_key < $%d))", tPos, tPos, kPos))
		}
	}

	limit := params.Limit()
	offset := params.Offset()
	if useCursor {
		offset = 0
	}
	limPos := len(listArgs) + 1
	offPos := len(listArgs) + 2
	// Fetch limit + 1 to know whether another page exists for next_cursor.
	listArgs = append(listArgs, limit+1, offset)

	pageSQL := fmt.Sprintf(`
		SELECT merged.source, merged.sort_key, merged.ul_id, merged.rh_id, merged.created_at
		FROM (%s) merged
		%s
		ORDER BY merged.created_at %s, merged.sort_key %s
		LIMIT $%d OFFSET $%d`,
		unionSQL, buildWhere(outerConds), sortDir, sortDir, limPos, offPos)

	rows, err := r.sql.QueryContext(ctx, pageSQL, listArgs...)
	if err != nil {
		return nil, nil, err
	}
	var idxRows []mergedUsageIndexRow
	for rows.Next() {
		var ir mergedUsageIndexRow
		if err := rows.Scan(&ir.source, &ir.sortKey, &ir.ulID, &ir.rhID, &ir.createdAt); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		idxRows = append(idxRows, ir)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}

	hasMore := false
	if len(idxRows) > limit {
		hasMore = true
		idxRows = idxRows[:limit]
	}

	var ulIDs []int64
	var rhIDs []string
	for _, ir := range idxRows {
		if ir.source == UsageSourceModel && ir.ulID > 0 {
			ulIDs = append(ulIDs, ir.ulID)
		} else if ir.source == UsageSourceAIApp && ir.rhID != "" {
			rhIDs = append(rhIDs, ir.rhID)
		}
	}

	ulMap := map[int64]service.UsageLog{}
	if len(ulIDs) > 0 {
		ulQuery := fmt.Sprintf("SELECT %s FROM usage_logs WHERE id = ANY($1)", usageLogSelectColumns)
		ulLogs, err := r.queryUsageLogs(ctx, ulQuery, pq.Array(ulIDs))
		if err != nil {
			return nil, nil, err
		}
		if r.client != nil {
			if err := r.hydrateUsageLogAssociations(ctx, ulLogs); err != nil {
				return nil, nil, err
			}
		}
		for _, l := range ulLogs {
			l.Source = UsageSourceModel
			l.RecordID = strconv.FormatInt(l.ID, 10)
			ulMap[l.ID] = l
		}
	}

	rhMap := map[string]service.UsageLog{}
	if len(rhIDs) > 0 {
		rhLogs, err := r.loadAIAppUsageByIDs(ctx, rhIDs, false)
		if err != nil {
			return nil, nil, err
		}
		for _, l := range rhLogs {
			rhMap[l.RequestID] = l
		}
	}

	ordered := make([]service.UsageLog, 0, len(idxRows))
	for _, ir := range idxRows {
		if ir.source == UsageSourceModel {
			if l, ok := ulMap[ir.ulID]; ok {
				ordered = append(ordered, l)
			}
		} else {
			if l, ok := rhMap[ir.rhID]; ok {
				ordered = append(ordered, l)
			}
		}
	}

	pageRes := paginationResultFromTotal(total, params)
	if hasMore && len(idxRows) > 0 {
		last := idxRows[len(idxRows)-1]
		pageRes.NextCursor = encodeUsageCursor(last.createdAt, last.sortKey)
	}
	return ordered, pageRes, nil
}

func mapRHTaskStatusToUsageStatus(rawStatus string, pointsCharged float64) string {
	switch strings.ToLower(strings.TrimSpace(rawStatus)) {
	case "succeeded", "success":
		return "succeeded"
	case "cancelled", "canceled":
		return "cancelled"
	case "failed", "timeout":
		if pointsCharged <= 0 {
			return "failed_refunded"
		}
		return "failed"
	default:
		return rawStatus
	}
}

func (r *usageLogRepository) loadAIAppUsageByIDs(ctx context.Context, ids []string, includeDetail bool) ([]service.UsageLog, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	q := `
		SELECT
			rt.id::text,
			rt.user_id,
			rt.group_id,
			rt.app_id,
			COALESCE(NULLIF(w.name, ''), rt.app_id) AS app_name,
			rt.status,
			COALESCE(rt.actual_rh, 0) AS points_charged,
			rt.rate_multiplier,
			rt.upstream_points,
			rt.cost_seconds,
			rt.account_id,
			COALESCE(a.name, '') AS pool_account_name,
			rt.inputs_json,
			rt.outputs_json,
			rt.created_at
		FROM runninghub_tasks rt
		LEFT JOIN runninghub_workflows w ON w.webapp_id = rt.app_id
		LEFT JOIN runninghub_accounts a ON a.id = rt.account_id
		WHERE rt.id = ANY($1::uuid[])
		  AND ` + settledRHTaskConsumptionCondition

	rows, err := r.sql.QueryContext(ctx, q, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []service.UsageLog
	userIDSet := map[int64]struct{}{}
	groupIDSet := map[int64]struct{}{}

	for rows.Next() {
		var (
			taskID          string
			userID          int64
			groupID         sql.NullInt64
			appID           string
			appName         string
			rawStatus       string
			pointsCharged   float64
			rateMult        float64
			upstreamPts     sql.NullFloat64
			costSeconds     sql.NullInt64
			poolAccID       sql.NullInt64
			poolAccName     string
			inputsRaw       []byte
			outputsRaw      []byte
			createdAt       time.Time
		)
		if err := rows.Scan(
			&taskID, &userID, &groupID, &appID, &appName, &rawStatus,
			&pointsCharged, &rateMult, &upstreamPts, &costSeconds,
			&poolAccID, &poolAccName, &inputsRaw, &outputsRaw, &createdAt,
		); err != nil {
			return nil, err
		}

		billingMode := "rh_points"
		endpoint := "/api/v1/rh/v1/apps/" + appID + "/tasks"
		pts := pointsCharged

		ul := service.UsageLog{
			ID:             0,
			Source:         UsageSourceAIApp,
			RecordID:       "rh_" + taskID,
			AppID:          appID,
			UserID:         userID,
			RequestID:      taskID,
			Model:          appName,
			RequestedModel: appName,
			InboundEndpoint: &endpoint,
			BillingMode:    &billingMode,
			PointsCharged:  &pts,
			RateMultiplier: rateMult,
			RequestType:    service.RequestTypeSync,
			TaskStatus:     mapRHTaskStatusToUsageStatus(rawStatus, pointsCharged),
			CreatedAt:      createdAt,
			// USD cost fields intentionally remain 0 (§3.12: never mix points and USD balance).
			TotalCost:  0,
			ActualCost: 0,
		}
		userIDSet[userID] = struct{}{}
		if groupID.Valid && groupID.Int64 > 0 {
			gid := groupID.Int64
			ul.GroupID = &gid
			groupIDSet[gid] = struct{}{}
		}
		if costSeconds.Valid {
			ms := int(costSeconds.Int64 * 1000)
			ul.DurationMs = &ms
		}
		if upstreamPts.Valid {
			v := upstreamPts.Float64
			ul.UpstreamPoints = &v
		}
		if poolAccID.Valid && poolAccID.Int64 > 0 {
			aid := poolAccID.Int64
			ul.PoolAccountID = &aid
			if strings.TrimSpace(poolAccName) != "" {
				nm := strings.TrimSpace(poolAccName)
				ul.PoolAccountName = &nm
			}
		}

		if len(outputsRaw) > 0 {
			var files []service.RunningHubOutputFile
			if json.Unmarshal(outputsRaw, &files) == nil && len(files) > 0 {
				vidCount := 0
				var maxDur int
				var resStr string
				for i := range files {
					files[i].Index = i
					if files[i].ObjectKey != "" {
						files[i].URL = ""
						files[i].DownloadURL = fmt.Sprintf("/api/v1/rh/v1/tasks/%s/outputs/%d", taskID, i)
					}
					ft := strings.ToLower(files[i].FileType)
					if ft == "mp4" || ft == "mov" || ft == "webm" || strings.HasPrefix(strings.ToLower(files[i].MimeType), "video/") {
						vidCount++
					}
					if files[i].DurationSeconds != nil && *files[i].DurationSeconds > 0 {
						d := int(math.Round(*files[i].DurationSeconds))
						if d > maxDur {
							maxDur = d
						}
					}
					if resStr == "" && files[i].Width != nil && files[i].Height != nil && *files[i].Width > 0 && *files[i].Height > 0 {
						resStr = fmt.Sprintf("%dx%d", *files[i].Width, *files[i].Height)
					}
				}
				if vidCount > 0 {
					ul.VideoCount = vidCount
				} else {
					ul.ImageCount = len(files)
				}
				if maxDur > 0 {
					ul.VideoDurationSeconds = &maxDur
				}
				if resStr != "" {
					ul.VideoResolution = &resStr
				}
				if includeDetail {
					ul.TaskOutputs = files
				}
			}
		}

		if includeDetail && len(inputsRaw) > 0 {
			var summary map[string]any
			if json.Unmarshal(inputsRaw, &summary) == nil {
				ul.InputsSummary = summary
			}
		}

		out = append(out, ul)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if r.client != nil && len(out) > 0 {
		users, _ := r.loadUsers(ctx, setToSlice(userIDSet))
		groups, _ := r.loadGroups(ctx, setToSlice(groupIDSet))
		for i := range out {
			if u, ok := users[out[i].UserID]; ok {
				out[i].User = u
			}
			if out[i].GroupID != nil {
				if g, ok := groups[*out[i].GroupID]; ok {
					out[i].Group = g
				}
			}
		}
	}

	if includeDetail {
		for i := range out {
			out[i].TaskLedger = r.loadTaskCreditLedger(ctx, out[i].RequestID)
		}
	}
	return out, nil
}

func (r *usageLogRepository) loadTaskCreditLedger(ctx context.Context, taskID string) []service.RunningHubCreditLedgerEntry {
	rows, err := r.sql.QueryContext(ctx,
		`SELECT id, user_id, task_id::text, op, amount, balance_after, request_id, note, created_at
		 FROM runninghub_credit_ledger
		 WHERE task_id = $1::uuid
		 ORDER BY id ASC`, taskID)
	if err != nil {
		return nil
	}
	defer func() { _ = rows.Close() }()
	var list []service.RunningHubCreditLedgerEntry
	for rows.Next() {
		var e service.RunningHubCreditLedgerEntry
		var tid sql.NullString
		if rows.Scan(&e.ID, &e.UserID, &tid, &e.Op, &e.Amount, &e.BalanceAfter, &e.RequestID, &e.Note, &e.CreatedAt) == nil {
			if tid.Valid {
				s := tid.String
				e.TaskID = &s
			}
			list = append(list, e)
		}
	}
	return list
}

// GetAIAppUsageByTaskID resolves GET /api/v1/usage/:id for an AI app task record (with or without rh_ prefix).
func (r *usageLogRepository) GetAIAppUsageByTaskID(ctx context.Context, rawID string) (*service.UsageLog, error) {
	if !r.hasRunningHubTasksTable(ctx) {
		return nil, service.ErrUsageLogNotFound
	}
	clean := strings.TrimPrefix(strings.TrimSpace(rawID), "rh_")
	if _, err := uuid.Parse(clean); err != nil {
		return nil, service.ErrUsageLogNotFound
	}
	logs, err := r.loadAIAppUsageByIDs(ctx, []string{clean}, true)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, service.ErrUsageLogNotFound
		}
		return nil, err
	}
	if len(logs) == 0 {
		return nil, service.ErrUsageLogNotFound
	}
	item := logs[0]
	return &item, nil
}

func (r *usageLogRepository) mergeAIAppStats(ctx context.Context, stats *usagestats.UsageStats, filters UsageLogFilters) error {
	if stats == nil || !r.hasRunningHubTasksTable(ctx) || !aiAppMatchesUsageFilters(filters) {
		return nil
	}
	conds, args := buildRHTasksUsageWhere(1, filters)
	q := fmt.Sprintf(`
		SELECT
			COUNT(*),
			COALESCE(SUM(COALESCE(rt.actual_rh, 0)), 0),
			COALESCE(SUM(COALESCE(rt.upstream_points, 0)), 0),
			COALESCE(AVG(COALESCE(rt.cost_seconds, 0) * 1000.0), 0)
		FROM runninghub_tasks rt
		LEFT JOIN runninghub_workflows w ON w.webapp_id = rt.app_id
		%s`, buildWhere(conds))

	var aiCount int64
	var ptsCharged, upPts, avgDur float64
	if err := scanSingleRow(ctx, r.sql, q, args, &aiCount, &ptsCharged, &upPts, &avgDur); err != nil {
		return err
	}
	stats.AIAppRequests = aiCount
	stats.TotalPointsCharged = ptsCharged
	stats.TotalUpstreamPoints = &upPts

	if normalizeUsageSourceFilter(filters.Source) == UsageSourceAIApp {
		stats.TotalRequests = aiCount
		stats.AverageDurationMs = avgDur
	} else if aiCount > 0 {
		prevReq := stats.TotalRequests
		totalReq := prevReq + aiCount
		if totalReq > 0 {
			stats.AverageDurationMs = (stats.AverageDurationMs*float64(prevReq) + avgDur*float64(aiCount)) / float64(totalReq)
		}
		stats.TotalRequests = totalReq
	}
	return nil
}
