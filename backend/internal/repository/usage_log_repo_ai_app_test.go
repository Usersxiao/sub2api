package repository

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/pkg/usagestats"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestUsageAIApp_CursorEncodeDecodeAndSourceFilters(t *testing.T) {
	ts := time.Date(2026, 11, 19, 8, 30, 15, 123456789, time.UTC)
	cur := encodeUsageCursor(ts, "rh_019a0000-0000-7000-8000-000000000001")
	gotTS, gotKey, ok := decodeUsageCursor(cur)
	require.True(t, ok)
	require.True(t, ts.Equal(gotTS))
	require.Equal(t, "rh_019a0000-0000-7000-8000-000000000001", gotKey)

	require.True(t, modelMatchesUsageFilters(usagestats.UsageLogFilters{Source: "all"}))
	require.True(t, aiAppMatchesUsageFilters(usagestats.UsageLogFilters{Source: "all"}))
	require.False(t, modelMatchesUsageFilters(usagestats.UsageLogFilters{Source: "ai_app"}))
	require.False(t, aiAppMatchesUsageFilters(usagestats.UsageLogFilters{Source: "model"}))
	require.False(t, modelMatchesUsageFilters(usagestats.UsageLogFilters{RequestID: "rh_abc"}))
	require.False(t, aiAppMatchesUsageFilters(usagestats.UsageLogFilters{APIKeyID: 99}))
}

func TestOpsErrorLogsWhere_SourceAndRHRequestIDFilters(t *testing.T) {
	whereAI, argsAI := buildOpsErrorLogsWhere(&service.OpsErrorLogFilter{
		Platform:  "runninghub",
		RequestID: "rh_11111111-2222-3333-4444-555555555555",
	})
	require.Contains(t, whereAI, "e.platform = $")
	require.Contains(t, whereAI, "COALESCE(e.request_id,'') = $")
	require.Equal(t, []any{"runninghub", "11111111-2222-3333-4444-555555555555"}, argsAI)

	whereModel, argsModel := buildOpsErrorLogsWhere(&service.OpsErrorLogFilter{
		ExcludePlatform: "runninghub",
	})
	require.Contains(t, whereModel, "COALESCE(e.platform, '') <> $")
	require.Equal(t, []any{"runninghub"}, argsModel)
}

func rhUsageTestDSNWithSchema(dsn, schema string) string {
	if strings.Contains(dsn, "://") {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		return dsn + sep + "search_path=" + schema
	}
	return dsn + " search_path=" + schema
}

func TestUsageAIApp_MergedPaginationStatsOwnershipAndOpsErrors(t *testing.T) {
	dsn := os.Getenv("RH_TEST_DSN")
	if dsn == "" {
		t.Skip("RH_TEST_DSN not set")
	}
	ctx := context.Background()
	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	schema := "rh_usage_" + strings.ReplaceAll(uuid.New().String()[:8], "-", "")
	_, err = admin.ExecContext(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close()
	})

	db, err := sql.Open("postgres", rhUsageTestDSNWithSchema(dsn, schema))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Create core gateway tables required by usageLogRepository and opsRepository.
	_, err = db.ExecContext(ctx, `
		CREATE TABLE users (
			id BIGINT PRIMARY KEY,
			email TEXT NOT NULL DEFAULT '',
			concurrency INT NOT NULL DEFAULT 5
		);
		CREATE TABLE groups (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			platform TEXT NOT NULL DEFAULT ''
		);
		CREATE TABLE accounts (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			platform TEXT NOT NULL DEFAULT ''
		);
		CREATE TABLE api_keys (
			id BIGINT PRIMARY KEY,
			user_id BIGINT NOT NULL,
			name TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL DEFAULT 'api_key',
			deleted_at TIMESTAMPTZ
		);
		CREATE TABLE usage_logs (
			id BIGSERIAL PRIMARY KEY,
			user_id BIGINT NOT NULL,
			api_key_id BIGINT NOT NULL DEFAULT 1,
			account_id BIGINT NOT NULL DEFAULT 1,
			request_id TEXT,
			model TEXT NOT NULL,
			requested_model TEXT,
			upstream_model TEXT,
			upstream_response_model TEXT,
			upstream_model_mismatch BOOLEAN,
			group_id BIGINT,
			subscription_id BIGINT,
			input_tokens INT NOT NULL DEFAULT 0,
			output_tokens INT NOT NULL DEFAULT 0,
			cache_creation_tokens INT NOT NULL DEFAULT 0,
			cache_read_tokens INT NOT NULL DEFAULT 0,
			cache_creation_5m_tokens INT NOT NULL DEFAULT 0,
			cache_creation_1h_tokens INT NOT NULL DEFAULT 0,
			image_output_tokens INT NOT NULL DEFAULT 0,
			image_output_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			image_input_tokens INT NOT NULL DEFAULT 0,
			image_input_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			input_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			output_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			cache_creation_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			cache_read_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			total_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			actual_cost NUMERIC(20,8) NOT NULL DEFAULT 0,
			rate_multiplier NUMERIC(10,4) NOT NULL DEFAULT 1.0,
			account_rate_multiplier NUMERIC(10,4),
			billing_type SMALLINT NOT NULL DEFAULT 0,
			request_type SMALLINT NOT NULL DEFAULT 1,
			stream BOOLEAN NOT NULL DEFAULT FALSE,
			openai_ws_mode BOOLEAN NOT NULL DEFAULT FALSE,
			duration_ms INT,
			first_token_ms INT,
			user_agent TEXT,
			ip_address TEXT,
			image_count INT NOT NULL DEFAULT 0,
			image_size TEXT,
			image_input_size TEXT,
			image_output_size TEXT,
			image_size_source TEXT,
			image_size_breakdown TEXT,
			video_count INT NOT NULL DEFAULT 0,
			video_resolution TEXT,
			video_duration_seconds INT,
			service_tier TEXT,
			reasoning_effort TEXT,
			requested_reasoning_effort TEXT,
			inbound_endpoint TEXT,
			upstream_endpoint TEXT,
			cache_ttl_overridden BOOLEAN NOT NULL DEFAULT FALSE,
			long_context_billing_applied BOOLEAN NOT NULL DEFAULT FALSE,
			channel_id BIGINT,
			model_mapping_chain TEXT,
			billing_tier TEXT,
			billing_mode TEXT,
			account_stats_cost NUMERIC(20,8),
			upstream_request_id TEXT,
			session_id TEXT,
			native_compaction_v2 BOOLEAN NOT NULL DEFAULT FALSE,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE ops_error_logs (
			id BIGSERIAL PRIMARY KEY,
			request_id VARCHAR(128),
			client_request_id VARCHAR(128),
			user_id BIGINT,
			api_key_id BIGINT,
			account_id BIGINT,
			group_id BIGINT,
			client_ip INET,
			platform VARCHAR(64),
			model VARCHAR(128),
			requested_model VARCHAR(128),
			upstream_model VARCHAR(128),
			request_path VARCHAR(256),
			inbound_endpoint VARCHAR(256),
			upstream_endpoint VARCHAR(256),
			stream BOOLEAN NOT NULL DEFAULT FALSE,
			user_agent TEXT,
			request_type SMALLINT,
			error_phase VARCHAR(64) NOT NULL DEFAULT '',
			error_type VARCHAR(64) NOT NULL DEFAULT '',
			severity VARCHAR(16) NOT NULL DEFAULT 'error',
			status_code INT,
			is_business_limited BOOLEAN NOT NULL DEFAULT FALSE,
			is_count_tokens BOOLEAN NOT NULL DEFAULT FALSE,
			error_message TEXT,
			error_body TEXT,
			error_source VARCHAR(64),
			error_owner VARCHAR(64),
			upstream_status_code INT,
			upstream_error_message TEXT,
			upstream_error_detail TEXT,
			upstream_errors JSONB,
			auth_latency_ms BIGINT,
			routing_latency_ms BIGINT,
			upstream_latency_ms BIGINT,
			response_latency_ms BIGINT,
			time_to_first_token_ms BIGINT,
			api_key_prefix TEXT,
			resolved BOOLEAN NOT NULL DEFAULT FALSE,
			resolved_at TIMESTAMPTZ,
			resolved_by_user_id BIGINT,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	require.NoError(t, err)

	for _, f := range []string{
		"243_runninghub.sql",
		"244_runninghub_workflows.sql",
		"245_runninghub_avg_running.sql",
		"246_runninghub_cover_url.sql",
		"247_runninghub_workflow_category.sql",
		"275_runninghub_p0_billing_and_security.sql",
		"276_runninghub_p1_platform.sql",
	} {
		b, rerr := os.ReadFile("../../migrations/" + f)
		require.NoError(t, rerr)
		_, err = db.ExecContext(ctx, string(b))
		require.NoError(t, err, f)
	}

	// Seed users, gateway account, RH pool account, and RH workflow.
	_, err = db.ExecContext(ctx, `
		INSERT INTO users(id, email) VALUES (1, 'u1@example.com'), (2, 'u2@example.com');
		INSERT INTO accounts(id, name, platform) VALUES (10, 'gw-acc-1', 'openai');
		INSERT INTO api_keys(id, user_id, name, kind) VALUES (100, 1, 'k1', 'api_key'), (200, 2, 'k2', 'api_key');
		INSERT INTO runninghub_accounts(id, name, tier, api_key, max_concurrency) VALUES (55, 'rh-pool-alpha', 'consumer', '', 3);
		INSERT INTO runninghub_workflows(webapp_id, name, status, enabled) VALUES ('2006270540499128322', '数字人稳定版', 'enabled', TRUE);
	`)
	require.NoError(t, err)

	base := time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)
	t1 := base.Add(1 * time.Minute)
	t2 := base.Add(2 * time.Minute) // Shared identical timestamp between a model row and an AI app row!
	t3 := base.Add(3 * time.Minute)
	t4 := base.Add(4 * time.Minute)

	// User 1 model calls: $1.25 at t1, $2.50 at t2 (total model USD = $3.75).
	var ul1, ul2, ulOther int64
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO usage_logs(user_id, api_key_id, account_id, request_id, model, requested_model, input_tokens, output_tokens, total_cost, actual_cost, duration_ms, created_at)
		 VALUES (1, 100, 10, 'req-m1', 'gpt-5', 'gpt-5', 100, 50, 1.25, 1.25, 800, $1) RETURNING id`, t1).Scan(&ul1))
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO usage_logs(user_id, api_key_id, account_id, request_id, model, requested_model, input_tokens, output_tokens, total_cost, actual_cost, duration_ms, created_at)
		 VALUES (1, 100, 10, 'req-m2', 'gpt-5', 'gpt-5', 200, 80, 2.50, 2.50, 1200, $1) RETURNING id`, t2).Scan(&ul2))
	// User 2 model call ($9.00 at t4) - must NEVER leak into user 1 queries!
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO usage_logs(user_id, api_key_id, account_id, request_id, model, requested_model, input_tokens, output_tokens, total_cost, actual_cost, duration_ms, created_at)
		 VALUES (2, 200, 10, 'req-u2', 'claude-4', 'claude-4', 50, 50, 9.00, 9.00, 500, $1) RETURNING id`, t4).Scan(&ulOther))

	// User 1 settled AI app tasks:
	// 1. rhTaskSameTS at t2 (identical timestamp to ul2!), succeeded, 80 charged pts, 80 upstream pts.
	// 2. rhTaskDispatchedRefund at t3, failed upstream & refunded (actual_rh=0, account_id=55, upstream_task_id='up-99') -> MUST appear as failed_refunded (§3.12 line 485)!
	// 3. rhTaskNeverDispatched at t4, failed in local queue before dispatch (actual_rh=0, account_id=NULL, upstream_task_id='pending:x') -> must NOT appear in consumption records (§3.12 line 485)!
	// 4. rhTaskSucceeded2 at t4, succeeded, 152.3 charged pts, 152.3 upstream pts.
	// 5. User 2 AI app task rhTaskUser2 at t4 -> must NOT leak into user 1 queries!
	rhTaskSameTS := "11111111-1111-4111-8111-111111111111"
	rhTaskDispatchedRefund := "22222222-2222-4222-8222-222222222222"
	rhTaskNeverDispatched := "33333333-3333-4333-8333-333333333333"
	rhTaskSucceeded2 := "44444444-4444-4444-8444-444444444444"
	rhTaskUser2 := "55555555-5555-4555-8555-555555555555"

	_, err = db.ExecContext(ctx, `
		INSERT INTO runninghub_tasks(
			id, user_id, account_id, app_id, upstream_task_id, status, queue_state, stage,
			reserved_rh, actual_rh, rate_multiplier, settle_mode, upstream_points, cost_seconds,
			outputs_json, created_at, settled_at
		) VALUES
		($1::uuid, 1, 55, '2006270540499128322', 'up-1', 'succeeded', 'dispatched', 'succeeded',
		 96, 80, 1.0, 'POINT', 80, 120,
		 '[{"file_type":"mp4","mime_type":"video/mp4","object_key":"runninghub/outputs/2026/11/a/0.mp4","size_bytes":1024,"duration_seconds":6.2,"width":832,"height":1280}]'::jsonb,
		 $6, $6),
		($2::uuid, 1, 55, '2006270540499128322', 'up-2', 'failed', 'dispatched', 'failed',
		 96, 0, 1.0, 'POINT', 0, 15, NULL, $7, $7),
		($3::uuid, 1, NULL, '2006270540499128322', 'pending:3', 'failed', 'waiting', 'failed',
		 96, 0, 1.0, '', NULL, NULL, NULL, $8, $8),
		($4::uuid, 1, 55, '2006270540499128322', 'up-4', 'succeeded', 'dispatched', 'succeeded',
		 180, 152.3, 1.0, 'POINT', 152.3, 300,
		 '[{"file_type":"mp4","mime_type":"video/mp4","object_key":"runninghub/outputs/2026/11/b/0.mp4","size_bytes":2048,"duration_seconds":12.0,"width":832,"height":1280}]'::jsonb,
		 $8, $8),
		($5::uuid, 2, 55, '2006270540499128322', 'up-5', 'succeeded', 'dispatched', 'succeeded',
		 100, 99, 1.0, 'POINT', 99, 90, NULL, $8, $8)
	`, rhTaskSameTS, rhTaskDispatchedRefund, rhTaskNeverDispatched, rhTaskSucceeded2, rhTaskUser2, t2, t3, t4)
	require.NoError(t, err)

	// Seed credit ledger for rhTaskSucceeded2 so detail endpoint returns hold/release/capture entries.
	_, err = db.ExecContext(ctx, `
		INSERT INTO runninghub_credit_ledger(user_id, task_id, op, amount, balance_after, request_id, note)
		VALUES
		(1, $1::uuid, 'hold', -180, 820, 'hold:4', 'hold'),
		(1, $1::uuid, 'release', 180, 1000, 'rel:4', 'release'),
		(1, $1::uuid, 'capture', -152.3, 847.7, 'cap:4', 'capture')
	`, rhTaskSucceeded2)
	require.NoError(t, err)

	repo := newUsageLogRepositoryWithSQL(nil, db)

	// 1. Interleaved cursor pagination (PageSize=2) for User 1 with Source="all".
	// Expected 5 records for User 1 (rhTaskNeverDispatched excluded, User 2 excluded):
	//   t4: rh_<rhTaskSucceeded2>
	//   t3: rh_<rhTaskDispatchedRefund>
	//   t2: ul_<ul2> then rh_<rhTaskSameTS> (because 'ul_...' > 'rh_...' in DESC sort_key!)
	//   t1: ul_<ul1>
	var seenIDs []string
	cursor := ""
	for page := 0; page < 5; page++ {
		items, pageRes, err := repo.ListWithFilters(ctx, pagination.PaginationParams{
			Page:      1,
			PageSize:  2,
			SortOrder: "desc",
		}, usagestats.UsageLogFilters{
			UserID: 1,
			Source: "all",
			Cursor: cursor,
		})
		require.NoError(t, err)
		require.Equal(t, int64(5), pageRes.Total)
		for _, it := range items {
			seenIDs = append(seenIDs, it.RecordID)
		}
		if pageRes.NextCursor == "" {
			break
		}
		cursor = pageRes.NextCursor
	}
	require.Equal(t, []string{
		"rh_" + rhTaskSucceeded2,
		"rh_" + rhTaskDispatchedRefund,
		"2", // ul2.ID == 2
		"rh_" + rhTaskSameTS,
		"1", // ul1.ID == 1
	}, seenIDs, "cursor pagination must preserve strict (created_at, sort_key) order without duplicates or skips")
	_ = ul1
	_ = ul2
	_ = ulOther

	// 2. Source filtering: "model" vs "ai_app", plus RequestID lookup with "rh_" prefix.
	modelOnly, modelPage, err := repo.ListWithFilters(ctx, pagination.PaginationParams{Page: 1, PageSize: 10}, usagestats.UsageLogFilters{
		UserID: 1,
		Source: "model",
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), modelPage.Total)
	for _, it := range modelOnly {
		require.Equal(t, "model", it.Source)
	}

	aiOnly, aiPage, err := repo.ListWithFilters(ctx, pagination.PaginationParams{Page: 1, PageSize: 10}, usagestats.UsageLogFilters{
		UserID: 1,
		Source: "ai_app",
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), aiPage.Total)
	for _, it := range aiOnly {
		require.Equal(t, "ai_app", it.Source)
		require.Zero(t, it.ActualCost, "AI app rows must NOT populate USD cost fields (§3.12)")
		require.Zero(t, it.TotalCost, "AI app rows must NOT populate USD cost fields (§3.12)")
	}
	// Verify failed-with-refund row status.
	require.Equal(t, "failed_refunded", aiOnly[1].TaskStatus)

	byReqID, _, err := repo.ListWithFilters(ctx, pagination.PaginationParams{Page: 1, PageSize: 10}, usagestats.UsageLogFilters{
		UserID:    1,
		RequestID: "rh_" + rhTaskSucceeded2,
	})
	require.NoError(t, err)
	require.Len(t, byReqID, 1)
	require.Equal(t, rhTaskSucceeded2, byReqID[0].RequestID)

	// 3. Separate points vs USD stats (§3.12: never convert or add together!).
	statsAll, err := repo.GetStatsWithFilters(ctx, usagestats.UsageLogFilters{
		UserID: 1,
		Source: "all",
	})
	require.NoError(t, err)
	require.Equal(t, int64(5), statsAll.TotalRequests) // 2 model + 3 ai_app
	require.Equal(t, int64(3), statsAll.AIAppRequests)
	require.InDelta(t, 3.75, statsAll.TotalActualCost, 1e-6, "USD cost must only sum model calls (1.25 + 2.50)")
	require.InDelta(t, 232.3, statsAll.TotalPointsCharged, 1e-6, "points must only sum AI app points (80 + 0 + 152.3)")
	require.NotNil(t, statsAll.TotalUpstreamPoints)
	require.InDelta(t, 232.3, *statsAll.TotalUpstreamPoints, 1e-6)

	statsAIOnly, err := repo.GetStatsWithFilters(ctx, usagestats.UsageLogFilters{
		UserID: 1,
		Source: "ai_app",
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), statsAIOnly.TotalRequests)
	require.Zero(t, statsAIOnly.TotalActualCost, "Source=ai_app stats must report 0 USD cost")
	require.InDelta(t, 232.3, statsAIOnly.TotalPointsCharged, 1e-6)

	// 4. Detail lookup & user ownership isolation vs admin fields.
	detail, err := repo.GetAIAppUsageByTaskID(ctx, "rh_"+rhTaskSucceeded2)
	require.NoError(t, err)
	require.Equal(t, int64(1), detail.UserID)
	require.Equal(t, "数字人稳定版", detail.Model)
	require.NotNil(t, detail.PointsCharged)
	require.InDelta(t, 152.3, *detail.PointsCharged, 1e-6)
	require.NotNil(t, detail.UpstreamPoints)
	require.InDelta(t, 152.3, *detail.UpstreamPoints, 1e-6)
	require.NotNil(t, detail.PoolAccountID)
	require.Equal(t, int64(55), *detail.PoolAccountID)
	require.NotNil(t, detail.PoolAccountName)
	require.Equal(t, "rh-pool-alpha", *detail.PoolAccountName)
	require.Len(t, detail.TaskOutputs, 1)
	require.Equal(t, "/api/v1/rh/v1/tasks/"+rhTaskSucceeded2+"/outputs/0", detail.TaskOutputs[0].DownloadURL)
	require.Len(t, detail.TaskLedger, 3)

	// User 2 query sees only User 2's 2 records (1 model + 1 ai_app).
	u2Items, u2Page, err := repo.ListWithFilters(ctx, pagination.PaginationParams{Page: 1, PageSize: 10}, usagestats.UsageLogFilters{
		UserID: 2,
		Source: "all",
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), u2Page.Total)
	for _, it := range u2Items {
		require.Equal(t, int64(2), it.UserID)
	}

	// 5. Ops error log repository filtering by Source ("ai_app" vs "model") and RequestID ("rh_<uuid>").
	opsRepo := NewOpsRepository(db)
	uid1 := int64(1)
	upMsg := "Node 284 LoadImage invalid image header"
	_, err = opsRepo.InsertErrorLog(ctx, &service.OpsInsertErrorLogInput{
		RequestID:            rhTaskDispatchedRefund,
		UserID:               &uid1,
		Platform:             "runninghub",
		Model:                "数字人稳定版",
		RequestedModel:       "数字人稳定版",
		RequestPath:          "/api/v1/rh/v1/apps/2006270540499128322/tasks",
		InboundEndpoint:      "/api/v1/rh/v1/apps/2006270540499128322/tasks",
		ErrorPhase:           "upstream",
		ErrorType:            service.RHErrorTypeTaskFailed,
		Severity:             "error",
		StatusCode:           502,
		ErrorMessage:         "生成任务执行失败，官方未扣费，冻结积分已全额退回",
		ErrorBody:            `{"refunded":true,"points_charged":0,"points_refunded":96,"pool_account_id":55}`,
		ErrorSource:          "runninghub",
		ErrorOwner:           "provider",
		UpstreamErrorMessage: &upMsg,
		CreatedAt:            t3,
	})
	require.NoError(t, err)

	_, err = opsRepo.InsertErrorLog(ctx, &service.OpsInsertErrorLogInput{
		RequestID:       "req-gw-err-1",
		UserID:          &uid1,
		Platform:        "openai",
		Model:           "gpt-5",
		RequestedModel:  "gpt-5",
		RequestPath:     "/v1/chat/completions",
		InboundEndpoint: "/v1/chat/completions",
		ErrorPhase:      "upstream",
		ErrorType:       "upstream_error",
		Severity:        "error",
		StatusCode:      500,
		ErrorMessage:    "upstream 500",
		ErrorSource:     "gateway",
		ErrorOwner:      "provider",
		CreatedAt:       t4,
	})
	require.NoError(t, err)

	aiErrList, err := opsRepo.ListErrorLogs(ctx, &service.OpsErrorLogFilter{
		UserID:    &uid1,
		View:      "all",
		Platform:  "runninghub",
		RequestID: "rh_" + rhTaskDispatchedRefund,
	})
	require.NoError(t, err)
	require.Equal(t, 1, aiErrList.Total)
	require.Equal(t, "runninghub", aiErrList.Errors[0].Platform)
	require.Equal(t, rhTaskDispatchedRefund, aiErrList.Errors[0].RequestID)

	modelErrList, err := opsRepo.ListErrorLogs(ctx, &service.OpsErrorLogFilter{
		UserID:          &uid1,
		View:            "all",
		ExcludePlatform: "runninghub",
	})
	require.NoError(t, err)
	require.Equal(t, 1, modelErrList.Total)
	require.Equal(t, "openai", modelErrList.Errors[0].Platform)
}
