//go:build integration

package service

// Integration tests for the RunningHub pool, credit lots/ledger, form_schema
// whitelist, key encryption, and settlement.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// ── fake RunningHub ───────────────────────────────────────────────────────────

type fakeRH struct {
	mu           sync.Mutex
	full         map[string]bool   // apiKey -> answers run with 421
	insufficient map[string]bool   // apiKey -> answers run with 605
	status       map[string]string // upstream taskId -> QUEUED/RUNNING/SUCCESS/FAILED
	outputs      map[string]string // upstream taskId -> outputs data JSON
	runs         []fakeRun
	uploads      []string // "apiKey:filename"
	cancelled    []string
	seq          int
}

type fakeRun struct {
	Key            string
	Nodes          []rhNode
	Inst           string
	AccessPassword string
}

func newFakeRH() *fakeRH {
	return &fakeRH{
		full:         map[string]bool{},
		insufficient: map[string]bool{},
		status:       map[string]string{},
		outputs:      map[string]string{},
	}
}

func (f *fakeRH) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := func(code int, msg string, data any) (*http.Response, error) {
		b, _ := json.Marshal(map[string]any{"code": code, "msg": msg, "data": data})
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(b)), Header: http.Header{}}, nil
	}
	if r.URL.Path == "/task/openapi/upload" {
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			return nil, err
		}
		key := r.FormValue("apiKey")
		_, fh, err := r.FormFile("file")
		if err != nil {
			return nil, err
		}
		f.uploads = append(f.uploads, key+":"+fh.Filename)
		return reply(0, "ok", map[string]string{"fileName": "api/" + key + "-" + fh.Filename})
	}
	var body struct {
		APIKey         string   `json:"apiKey"`
		TaskID         string   `json:"taskId"`
		NodeInfoList   []rhNode `json:"nodeInfoList"`
		InstanceType   string   `json:"instanceType"`
		AccessPassword string   `json:"accessPassword"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	switch r.URL.Path {
	case "/task/openapi/ai-app/run":
		if f.insufficient[body.APIKey] {
			return reply(605, "NOT_ENOUGH_BALANCE", nil)
		}
		if f.full[body.APIKey] {
			return reply(421, "TASK_QUEUE_MAXED", nil)
		}
		f.seq++
		id := fmt.Sprintf("up-%d", f.seq)
		f.status[id] = "RUNNING"
		f.runs = append(f.runs, fakeRun{
			Key:            body.APIKey,
			Nodes:          body.NodeInfoList,
			Inst:           body.InstanceType,
			AccessPassword: body.AccessPassword,
		})
		return reply(0, "ok", map[string]string{"taskId": id})
	case "/task/openapi/status":
		return reply(0, "ok", f.status[body.TaskID])
	case "/task/openapi/outputs":
		if o, ok := f.outputs[body.TaskID]; ok {
			return reply(0, "ok", json.RawMessage(o))
		}
		return reply(804, "RUNNING", nil)
	case "/task/openapi/cancel":
		f.cancelled = append(f.cancelled, body.TaskID)
		return reply(0, "ok", nil)
	}
	return reply(404, "not found", nil)
}

func (f *fakeRH) finish(id, status, outputs string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status[id] = status
	if outputs != "" {
		f.outputs[id] = outputs
	}
}

// ── harness ───────────────────────────────────────────────────────────────────

type rhEnv struct {
	t      *testing.T
	db     *sql.DB
	s      *RunningHubService
	rh     *fakeRH
	ctx    context.Context
	clock  time.Time
	clockM sync.Mutex
}

var rhMigrationFiles = []string{
	"243_runninghub.sql",
	"244_runninghub_workflows.sql",
	"245_runninghub_avg_running.sql",
	"246_runninghub_cover_url.sql",
	"247_runninghub_workflow_category.sql",
	"275_runninghub_p0_billing_and_security.sql",
}

func newRHEnv(t *testing.T) *rhEnv {
	t.Helper()
	dsn := os.Getenv("RH_TEST_DSN")
	if dsn == "" {
		t.Skip("RH_TEST_DSN not set")
	}
	ctx := context.Background()
	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	schema := "rh_it_" + strings.ReplaceAll(uuid.New().String()[:8], "-", "")
	_, err = admin.ExecContext(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close()
	})

	db, err := sql.Open("postgres", rhDSNWithSchema(dsn, schema))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.ExecContext(ctx, `CREATE TABLE users (id BIGINT PRIMARY KEY, concurrency INT NOT NULL DEFAULT 5)`)
	require.NoError(t, err)
	for _, f := range rhMigrationFiles {
		b, err := os.ReadFile("../../migrations/" + f)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, string(b))
		require.NoError(t, err, f)
	}

	rh := newFakeRH()
	s := NewRunningHubService(db)
	s.baseURL = "http://rh.test"
	s.httpClient = &http.Client{Transport: rh}
	s.mediaDir = t.TempDir()

	env := &rhEnv{t: t, db: db, s: s, rh: rh, ctx: ctx, clock: time.Date(2026, 11, 19, 2, 0, 0, 0, time.UTC)}
	s.now = func() time.Time {
		env.clockM.Lock()
		defer env.clockM.Unlock()
		return env.clock
	}
	return env
}

func (e *rhEnv) advanceClock(d time.Duration) {
	e.clockM.Lock()
	e.clock = e.clock.Add(d)
	e.clockM.Unlock()
}

func (e *rhEnv) user(id int64, credits float64) {
	_, err := e.db.ExecContext(e.ctx, `INSERT INTO users(id) VALUES($1)`, id)
	require.NoError(e.t, err)
	if credits > 0 {
		_, err = e.s.GrantRH(e.ctx, id, credits)
		require.NoError(e.t, err)
	}
}

func (e *rhEnv) account(name, tier string, maxConc int) int64 {
	id, err := e.s.AddAccount(e.ctx, name, tier, "key-"+name, maxConc)
	require.NoError(e.t, err)
	return id
}

func (e *rhEnv) settings(consumer, enterprise bool, yuanToCoin float64) {
	_, err := e.s.UpdateSettings(e.ctx, RunningHubSettings{ConsumerEnabled: consumer, EnterpriseEnabled: enterprise, YuanToCoin: yuanToCoin})
	require.NoError(e.t, err)
}

// workflow inserts an enabled catalog entry with draft form_schema & fixed_nodes
// (upload nodes exposed, non-upload nodes fixed, hold_factor = 1.0 unless overridden).
func (e *rhEnv) workflow(webappID string, estimated float64, nodes []rhNode) {
	formSchema, fixedNodes := generateDraftFormAndFixed(nodes)
	// Allow optional sample fallback in tests that submit empty overrides.
	for i := range formSchema.Fields {
		formSchema.Fields[i].Required = false
	}
	_, err := e.db.ExecContext(e.ctx,
		`INSERT INTO runninghub_workflows
		    (webapp_id, name, estimated_rh, hold_factor, node_info_list, form_schema, fixed_nodes, status, enabled, instance_type)
		 VALUES($1, $1, $2, 1.0, $3::jsonb, $4::jsonb, $5::jsonb, 'enabled', true, 'plus')`,
		webappID, estimated, string(mustRHJSON(nodes)), string(mustRHJSON(formSchema)), string(mustRHJSON(fixedNodes)))
	require.NoError(e.t, err)
}

func (e *rhEnv) credits(uid int64) float64 {
	c, err := e.s.Credits(e.ctx, uid)
	require.NoError(e.t, err)
	e.assertLedgerInvariant(uid, c.RH)
	return c.RH
}

// assertLedgerInvariant verifies that the credit ledger sum, latest balance_after,
// and unexpired lot remaining minus debt all equal the cached rh_credits balance.
func (e *rhEnv) assertLedgerInvariant(uid int64, expectedBal float64) {
	e.t.Helper()
	var ledgerCount int
	var ledgerSum float64
	require.NoError(e.t, e.db.QueryRowContext(e.ctx,
		`SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM runninghub_credit_ledger WHERE user_id = $1`, uid).
		Scan(&ledgerCount, &ledgerSum))
	require.InDelta(e.t, expectedBal, ledgerSum, 1e-5, "sum(ledger.amount) must equal rh_credits")

	if ledgerCount > 0 {
		var latestAfter float64
		require.NoError(e.t, e.db.QueryRowContext(e.ctx,
			`SELECT balance_after FROM runninghub_credit_ledger WHERE user_id = $1 ORDER BY id DESC LIMIT 1`, uid).
			Scan(&latestAfter))
		require.InDelta(e.t, expectedBal, latestAfter, 1e-5, "latest ledger balance_after must equal rh_credits")
	}

	var debt float64
	_ = e.db.QueryRowContext(e.ctx, `SELECT COALESCE(debt, 0) FROM runninghub_user_credits WHERE user_id = $1`, uid).Scan(&debt)
	unexpired, err := sumUnexpiredRemainingTx(e.ctx, e.db, uid, e.s.nowUTC())
	require.NoError(e.t, err)
	require.InDelta(e.t, expectedBal, unexpired-debt, 1e-5, "unexpired lots - debt must equal rh_credits")
}

func (e *rhEnv) inFlight(accountID int64) int {
	var n int
	require.NoError(e.t, e.db.QueryRowContext(e.ctx,
		`SELECT in_flight FROM runninghub_accounts WHERE id=$1`, accountID).Scan(&n))
	return n
}

func (e *rhEnv) upstreamID(taskID string) string {
	var id string
	require.NoError(e.t, e.db.QueryRowContext(e.ctx,
		`SELECT upstream_task_id FROM runninghub_tasks WHERE id=$1`, taskID).Scan(&id))
	return id
}

func rhDSNWithSchema(dsn, schema string) string {
	if strings.Contains(dsn, "://") {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		return dsn + sep + "search_path=" + schema
	}
	return dsn + " search_path=" + schema
}

var rhTestNodes = []rhNode{
	{"nodeId": "12", "fieldName": "image", "fieldValue": "default.png", "fieldType": "IMAGE"},
	{"nodeId": "20", "fieldName": "value", "fieldValue": "832", "fieldType": "LIST"},
}

// ── P0: settlement & point billing ────────────────────────────────────────────

func TestRHIT_SuccessPointMember1To1AndHoldFactor(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	acc := e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 250, rhTestNodes)
	// Configure default 1.2 hold_factor (§3.1, §3.3).
	_, err := e.db.ExecContext(e.ctx, `UPDATE runninghub_workflows SET hold_factor = 1.2 WHERE webapp_id = 'app1'`)
	require.NoError(t, err)

	// Default group multiplier is 1.0: hold = 250 * 1.0 * 1.2 = 300.
	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	require.InDelta(t, 300, task.ReservedRH, 1e-6)
	require.InDelta(t, 700, e.credits(1), 1e-6)

	// Upstream returns consumer point-plan settleMode="POINT", chargedPoint="232.3", taskCostTime="1010".
	e.rh.finish(e.upstreamID(task.ID), "SUCCESS",
		`[{"fileUrl":"https://o/a.mp4","fileType":"mp4","settleMode":"POINT","chargedPoint":"232.3","taskCostTime":"1010","consumeMoney":null,"consumeCoins":null}]`)
	got, err := e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusSuccess, got.Status)
	require.Equal(t, "POINT", got.SettleMode)
	require.NotNil(t, got.UpstreamPoints)
	require.InDelta(t, 232.3, *got.UpstreamPoints, 1e-6)
	require.NotNil(t, got.CostSeconds)
	require.Equal(t, 1010, *got.CostSeconds)
	require.NotNil(t, got.ActualRH)
	require.InDelta(t, 232.3, *got.ActualRH, 1e-6) // 1:1 with upstream!
	require.InDelta(t, 1000-232.3, e.credits(1), 1e-6)
	require.Equal(t, 0, e.inFlight(acc))

	// Internal test group with explicit multiplier = 0 charges 0 points (§3.3).
	zeroRate := 0.0
	taskZero, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{RateMultiplierPtr: &zeroRate})
	require.NoError(t, err)
	require.Zero(t, taskZero.ReservedRH)
	e.rh.finish(e.upstreamID(taskZero.ID), "SUCCESS",
		`[{"fileUrl":"https://o/b.mp4","fileType":"mp4","settleMode":"POINT","chargedPoint":"100"}]`)
	gotZero, err := e.s.Query(e.ctx, 1, taskZero.ID)
	require.NoError(t, err)
	require.Zero(t, *gotZero.ActualRH)
	require.InDelta(t, 1000-232.3, e.credits(1), 1e-6)
}

func TestRHIT_SuccessConsumerCoins(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	acc := e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 100, rhTestNodes)

	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{RateMultiplier: 1.5})
	require.NoError(t, err)
	require.InDelta(t, 150, task.ReservedRH, 1e-6)
	require.InDelta(t, 850, e.credits(1), 1e-6)
	require.Equal(t, 1, e.inFlight(acc))
	require.Equal(t, "plus", e.rh.runs[0].Inst)

	got, err := e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusRunning, got.Status)
	require.Nil(t, got.SettledAt)

	e.rh.finish(e.upstreamID(task.ID), "SUCCESS", `[{"fileUrl":"https://o/a.mp4","fileType":"mp4","consumeCoins":"40"}]`)
	got, err = e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusSuccess, got.Status)
	require.NotNil(t, got.ActualRH)
	require.InDelta(t, 60, *got.ActualRH, 1e-6) // 40 coins × 1.5
	require.Len(t, got.Outputs, 1)
	require.InDelta(t, 940, e.credits(1), 1e-6)
	require.Equal(t, 0, e.inFlight(acc))

	_, err = e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.InDelta(t, 940, e.credits(1), 1e-6)
}

func TestRHIT_SuccessEnterpriseMoneyUsesYuanToCoin(t *testing.T) {
	e := newRHEnv(t)
	e.settings(false, true, 10)
	e.user(1, 500)
	e.account("e1", RunningHubTierEnterprise, 5)
	e.workflow("app1", 60, rhTestNodes)

	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	e.rh.finish(e.upstreamID(task.ID), "SUCCESS", `[{"fileUrl":"u","consumeMoney":"2.421","consumeCoins":null}]`)
	got, err := e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.InDelta(t, 24.21, *got.ActualRH, 1e-6)
	require.InDelta(t, 500-24.21, e.credits(1), 1e-6)
}

func TestRHIT_ChargeAboveReservationGoesNegativeAndBlocksNextSubmit(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 60)
	e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 60, rhTestNodes)

	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	require.InDelta(t, 0, e.credits(1), 1e-6)
	e.rh.finish(e.upstreamID(task.ID), "SUCCESS", `[{"fileUrl":"u","chargedPoint":"90"}]`)
	_, err = e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.InDelta(t, -30, e.credits(1), 1e-6)

	// Next task must be refused while balance is negative (§3.3).
	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.ErrorIs(t, err, ErrRunningHubInsufficient)

	// Top-up pays down the -30 overdraft first, leaving +70 available in the new lot.
	_, err = e.s.GrantRH(e.ctx, 1, 100)
	require.NoError(t, err)
	require.InDelta(t, 70, e.credits(1), 1e-6)
}

func TestRHIT_FailedAndCancelledFollowUpstreamBilling(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 500)
	acc := e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 60, rhTestNodes)

	// 1. Failed task where upstream refunded points (chargedPoint=0) -> user charged 0.
	t1, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{RateMultiplier: 1.5})
	require.NoError(t, err)
	e.rh.finish(e.upstreamID(t1.ID), "FAILED",
		`{"failedReason":{"exception_message":"CUDA out of memory"},"settleMode":"POINT","chargedPoint":"0"}`)
	got1, err := e.s.Query(e.ctx, 1, t1.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusFailed, got1.Status)
	require.Equal(t, "CUDA out of memory", got1.Error)
	require.InDelta(t, 0, *got1.ActualRH, 1e-9)
	require.InDelta(t, 500, e.credits(1), 1e-6)
	require.Equal(t, 0, e.inFlight(acc))

	// 2. Failed task where upstream DID deduct points (chargedPoint=20) -> user charged 20 × 1.5 = 30.
	t2, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{RateMultiplier: 1.5})
	require.NoError(t, err)
	e.rh.finish(e.upstreamID(t2.ID), "FAILED",
		`{"failedReason":{"exception_message":"Node execution failed"},"settleMode":"POINT","chargedPoint":"20"}`)
	got2, err := e.s.Query(e.ctx, 1, t2.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusFailed, got2.Status)
	require.InDelta(t, 30, *got2.ActualRH, 1e-6)
	require.InDelta(t, 470, e.credits(1), 1e-6)

	// 3. Cancel where upstream outputs reports 0 / not billed -> user charged 0.
	t3, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	got3, err := e.s.Cancel(e.ctx, 1, t3.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusCancelled, got3.Status)
	require.Contains(t, e.rh.cancelled, e.upstreamID(t3.ID))
	require.InDelta(t, 0, *got3.ActualRH, 1e-6)
	require.InDelta(t, 470, e.credits(1), 1e-6)

	// 4. Cancel where upstream outputs reports partial consumption (chargedPoint=12) -> user charged 12 × 2 = 24.
	t4, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{RateMultiplier: 2.0})
	require.NoError(t, err)
	e.rh.finish(e.upstreamID(t4.ID), "RUNNING", `[{"settleMode":"POINT","chargedPoint":"12"}]`)
	got4, err := e.s.Cancel(e.ctx, 1, t4.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusCancelled, got4.Status)
	require.InDelta(t, 24, *got4.ActualRH, 1e-6)
	require.InDelta(t, 446, e.credits(1), 1e-6)
}

func TestRHIT_TimeoutRefundsViaSettlerAndCancelsUpstream(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 100)
	acc := e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 60, rhTestNodes)

	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	e.advanceClock(7 * time.Hour)

	e.s.settleOpenTasks()
	got, err := e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusTimeout, got.Status)
	require.Contains(t, e.rh.cancelled, e.upstreamID(task.ID))
	require.InDelta(t, 100, e.credits(1), 1e-6)
	require.Equal(t, 0, e.inFlight(acc))
}

func TestRHIT_ConcurrentSettleChargesOnce(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 100, rhTestNodes)

	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	e.rh.finish(e.upstreamID(task.ID), "SUCCESS", `[{"fileUrl":"u","chargedPoint":"30"}]`)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = e.s.Query(e.ctx, 1, task.ID) }()
	}
	wg.Add(1)
	go func() { defer wg.Done(); e.s.settleOpenTasks() }()
	wg.Wait()
	require.InDelta(t, 970, e.credits(1), 1e-6)
}

// ── P0: credit lots (31-day validity, earliest-expiry first, cross-lot hold, expiry) ──

func TestRHIT_CreditLots_EarliestFirstCrossLotAndMidTaskExpiry(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 0)
	e.account("c1", RunningHubTierConsumer, 5)
	e.workflow("app1", 80, rhTestNodes)

	// Issue Lot A (50 pts, valid 5 days) and Lot B (100 pts, valid 31 days).
	_, lotA, err := e.s.GrantRHLot(e.ctx, 1, "purchase", "ord-A", "req-A", 50, 5, "short lot")
	require.NoError(t, err)
	_, lotB, err := e.s.GrantRHLot(e.ctx, 1, "purchase", "ord-B", "req-B", 100, 31, "monthly lot")
	require.NoError(t, err)
	// Duplicate request_id / order_id must be idempotent!
	balDup, lotDup, err := e.s.GrantRHLot(e.ctx, 1, "purchase", "ord-B", "req-B", 100, 31, "monthly lot")
	require.NoError(t, err)
	require.Equal(t, lotB, lotDup)
	require.InDelta(t, 150, balDup, 1e-6)

	// 2 hours before Lot A's 5-day expiry (within the 3-day window), ExpiringSoon reports Lot A's 50 pts.
	e.advanceClock(4*24*time.Hour + 22*time.Hour)
	credInfo, err := e.s.Credits(e.ctx, 1)
	require.NoError(t, err)
	require.InDelta(t, 150, credInfo.RH, 1e-6)
	require.InDelta(t, 50, credInfo.ExpiringSoon, 1e-6)

	// Submit task reserving 80 pts -> must take all 50 from Lot A (earliest) + 30 from Lot B!
	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	require.InDelta(t, 70, e.credits(1), 1e-6)

	var remA, heldA, remB, heldB float64
	require.NoError(t, e.db.QueryRowContext(e.ctx, `SELECT remaining, held FROM runninghub_credit_lots WHERE id=$1`, lotA).Scan(&remA, &heldA))
	require.NoError(t, e.db.QueryRowContext(e.ctx, `SELECT remaining, held FROM runninghub_credit_lots WHERE id=$1`, lotB).Scan(&remB, &heldB))
	require.InDelta(t, 0, remA, 1e-6)
	require.InDelta(t, 50, heldA, 1e-6)
	require.InDelta(t, 70, remB, 1e-6)
	require.InDelta(t, 30, heldB, 1e-6)

	// Advance clock by 3 hours (< 6h task timeout): Lot A has now expired WHILE task is still running!
	// Hourly ExpireLots must NOT wipe heldA=50 while the task is open (§3.3, §3.11).
	e.advanceClock(3 * time.Hour)
	_, err = e.s.ExpireLots(e.ctx, e.s.nowUTC())
	require.NoError(t, err)
	require.NoError(t, e.db.QueryRowContext(e.ctx, `SELECT held FROM runninghub_credit_lots WHERE id=$1`, lotA).Scan(&heldA))
	require.InDelta(t, 50, heldA, 1e-6)

	// Task settles with actual = 35 pts:
	//   - Earliest held Lot A covers all 35 pts;
	//   - Remaining 15 pts of Lot A is unused, and because Lot A expired during the task, those 15 pts expire immediately!
	//   - All 30 pts held from still-valid Lot B return to Lot B (70 + 30 = 100)!
	e.rh.finish(e.upstreamID(task.ID), "SUCCESS", `[{"fileUrl":"u","settleMode":"POINT","chargedPoint":"35"}]`)
	settled, err := e.s.Query(e.ctx, 1, task.ID)
	require.NoError(t, err)
	require.Equal(t, rhStatusSuccess, settled.Status)

	require.InDelta(t, 100, e.credits(1), 1e-6)
	require.NoError(t, e.db.QueryRowContext(e.ctx, `SELECT remaining, held FROM runninghub_credit_lots WHERE id=$1`, lotA).Scan(&remA, &heldA))
	require.NoError(t, e.db.QueryRowContext(e.ctx, `SELECT remaining, held FROM runninghub_credit_lots WHERE id=$1`, lotB).Scan(&remB, &heldB))
	require.Zero(t, remA)
	require.Zero(t, heldA)
	require.InDelta(t, 100, remB, 1e-6)
	require.Zero(t, heldB)

	// Advance past 31 days: hourly ExpireLots zeroes Lot B's remaining 100 pts and writes op='expire' ledger entry.
	e.advanceClock(27 * 24 * time.Hour)
	expiredCount, err := e.s.ExpireLots(e.ctx, e.s.nowUTC())
	require.NoError(t, err)
	require.Equal(t, 1, expiredCount)
	require.InDelta(t, 0, e.credits(1), 1e-6)

	items, total, err := e.s.ListCreditLedger(e.ctx, 1, 50, 0)
	require.NoError(t, err)
	require.Equal(t, len(items), total)
	ops := make([]string, 0, len(items))
	for _, it := range items {
		ops = append(ops, it.Op)
	}
	require.Contains(t, ops, RHLedgerOpPurchase)
	require.Contains(t, ops, RHLedgerOpHold)
	require.Contains(t, ops, RHLedgerOpRelease)
	require.Contains(t, ops, RHLedgerOpCapture)
	require.Contains(t, ops, RHLedgerOpExpire)
}

// ── P0: encrypted API keys & migration from plaintext ─────────────────────────

func TestRHIT_AccountKeysEncryptedAtRestAndLegacyMigrated(t *testing.T) {
	e := newRHEnv(t)
	accID, err := e.s.AddAccount(e.ctx, "enc-acc", RunningHubTierConsumer, "secret-key-abcd9876", 3)
	require.NoError(t, err)

	var plainCol, last4 string
	var encCol []byte
	require.NoError(t, e.db.QueryRowContext(e.ctx,
		`SELECT COALESCE(api_key, ''), api_key_enc, api_key_last4 FROM runninghub_accounts WHERE id=$1`, accID).
		Scan(&plainCol, &encCol, &last4))
	require.Empty(t, plainCol, "plaintext column must remain empty for newly added accounts")
	require.NotEmpty(t, encCol, "api_key_enc must hold AES-GCM ciphertext")
	require.NotContains(t, string(encCol), "abcd9876")
	require.Equal(t, "9876", last4)

	// ListAccounts exposes only api_key_last4.
	listed, err := e.s.ListAccounts(e.ctx)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, "9876", listed[0].APIKeyLast4)

	// Simulate a pre-migration legacy row with plaintext api_key and NULL api_key_enc.
	var legacyID int64
	require.NoError(t, e.db.QueryRowContext(e.ctx,
		`INSERT INTO runninghub_accounts(name, tier, api_key, max_concurrency)
		 VALUES('legacy', 'consumer', 'legacy-plain-5544', 3) RETURNING id`).Scan(&legacyID))
	require.NoError(t, e.s.MigrateAccountKeys(e.ctx))

	require.NoError(t, e.db.QueryRowContext(e.ctx,
		`SELECT COALESCE(api_key, ''), api_key_enc, api_key_last4 FROM runninghub_accounts WHERE id=$1`, legacyID).
		Scan(&plainCol, &encCol, &last4))
	require.Empty(t, plainCol, "MigrateAccountKeys must clear plaintext api_key after verifying decryption")
	require.NotEmpty(t, encCol)
	require.Equal(t, "5544", last4)
}

// ── pool scheduling ───────────────────────────────────────────────────────────

func TestRHIT_QueueMaxedAndInsufficientBalanceRotateToNextAccount(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	a1 := e.account("c1", RunningHubTierConsumer, 20)
	a2 := e.account("c2", RunningHubTierConsumer, 20)
	a3 := e.account("c3", RunningHubTierConsumer, 20)
	e.rh.full["key-c1"] = true
	e.rh.insufficient["key-c2"] = true
	e.workflow("app1", 10, rhTestNodes)

	for i := 0; i < 3; i++ {
		_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
		require.NoError(t, err)
	}
	for _, r := range e.rh.runs {
		require.Equal(t, "key-c3", r.Key)
	}
	require.Equal(t, 0, e.inFlight(a1))
	require.Equal(t, 0, e.inFlight(a2))
	require.Equal(t, 3, e.inFlight(a3))
}

func TestRHIT_RoundRobinAndOverflowToEnterprise(t *testing.T) {
	e := newRHEnv(t)
	e.settings(true, true, 1)
	e.user(1, 1000)
	c1 := e.account("c1", RunningHubTierConsumer, 2)
	c2 := e.account("c2", RunningHubTierConsumer, 2)
	ent := e.account("e1", RunningHubTierEnterprise, 10)
	e.workflow("app1", 10, rhTestNodes)

	for i := 0; i < 6; i++ {
		_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
		require.NoError(t, err)
	}
	require.Equal(t, 2, e.inFlight(c1))
	require.Equal(t, 2, e.inFlight(c2))
	require.Equal(t, 2, e.inFlight(ent))
	require.Equal(t, []string{"key-c1", "key-c2", "key-c1", "key-c2", "key-e1", "key-e1"},
		[]string{e.rh.runs[0].Key, e.rh.runs[1].Key, e.rh.runs[2].Key, e.rh.runs[3].Key, e.rh.runs[4].Key, e.rh.runs[5].Key})
}

func TestRHIT_PoolBusyRefunds(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 100)
	e.account("c1", RunningHubTierConsumer, 1)
	e.workflow("app1", 30, rhTestNodes)

	_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.ErrorIs(t, err, ErrRunningHubPoolBusy)
	require.InDelta(t, 70, e.credits(1), 1e-6)

	e.account("e1", RunningHubTierEnterprise, 5)
	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.ErrorIs(t, err, ErrRunningHubPoolBusy)
}

func TestRHIT_ConcurrentSubmitsRespectMaxConcurrency(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 10000)
	acc := e.account("c1", RunningHubTierConsumer, 5)
	e.workflow("app1", 1, rhTestNodes)

	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, busy := 0, 0
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if errors.Is(err, ErrRunningHubPoolBusy) {
				busy++
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 5, ok)
	require.Equal(t, 15, busy)
	require.Equal(t, 5, e.inFlight(acc))
	require.InDelta(t, 10000-5, e.credits(1), 1e-6)
}

func TestRHIT_InsufficientCredits(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 10)
	e.account("c1", RunningHubTierConsumer, 3)
	e.workflow("app1", 60, rhTestNodes)
	_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.ErrorIs(t, err, ErrRunningHubInsufficient)
	require.Empty(t, e.rh.runs)
	require.InDelta(t, 10, e.credits(1), 1e-6)
}

func TestRHIT_ReconcileInFlight(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	acc := e.account("c1", RunningHubTierConsumer, 5)
	e.workflow("app1", 1, rhTestNodes)
	for i := 0; i < 2; i++ {
		_, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
		require.NoError(t, err)
	}
	_, err := e.db.ExecContext(e.ctx, `UPDATE runninghub_accounts SET in_flight=4 WHERE id=$1`, acc)
	require.NoError(t, err)
	e.s.reconcileInFlight(e.ctx)
	require.Equal(t, 2, e.inFlight(acc))
}

// ── media & form_schema whitelist ─────────────────────────────────────────────

func TestRHIT_MediaUploadedPerAccountAndCached(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	e.account("c1", RunningHubTierConsumer, 20)
	e.account("c2", RunningHubTierConsumer, 20)
	e.workflow("app1", 1, rhTestNodes)

	m, err := e.s.StageMedia(e.ctx, 1, false, strings.NewReader("png-bytes"), "face.png", "image/png")
	require.NoError(t, err)
	require.Equal(t, "image", m.FileType)
	req := RunningHubSubmitRequest{Inputs: map[string]any{"image": m.Ref}}

	for i := 0; i < 4; i++ {
		_, err := e.s.Submit(e.ctx, 1, "app1", req)
		require.NoError(t, err)
	}
	require.ElementsMatch(t, []string{"key-c1:face.png", "key-c2:face.png"}, e.rh.uploads, "one upload per account")
	for _, r := range e.rh.runs {
		require.Equal(t, "api/"+r.Key+"-face.png", r.Nodes[0]["fieldValue"])
		require.Equal(t, "832", r.Nodes[1]["fieldValue"], "fixed node must be filled by server")
	}
}

func TestRHIT_MediaReuploadedWhenFirstAccountFull(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	e.account("c1", RunningHubTierConsumer, 20)
	e.account("c2", RunningHubTierConsumer, 20)
	e.rh.full["key-c1"] = true
	e.workflow("app1", 1, rhTestNodes)
	m, err := e.s.StageMedia(e.ctx, 1, false, strings.NewReader("x"), "a.wav", "")
	require.NoError(t, err)

	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{
		Nodes: []RunningHubNodeOverride{{NodeID: "12", FieldName: "image", FieldValue: m.Ref}}})
	require.NoError(t, err)
	require.Len(t, e.rh.runs, 1)
	require.Equal(t, "api/key-c2-a.wav", e.rh.runs[0].Nodes[0]["fieldValue"])
}

func TestRHIT_MediaOwnershipAndFormWhitelistEnforcement(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	e.user(2, 1000)
	e.account("c1", RunningHubTierConsumer, 20)
	e.workflow("app1", 1, rhTestNodes)

	private, err := e.s.StageMedia(e.ctx, 1, false, strings.NewReader("x"), "p.png", "")
	require.NoError(t, err)
	public, err := e.s.StageMedia(e.ctx, 1, true, strings.NewReader("x"), "pub.png", "")
	require.NoError(t, err)
	use := func(ref string) RunningHubSubmitRequest {
		return RunningHubSubmitRequest{Nodes: []RunningHubNodeOverride{{NodeID: "12", FieldName: "image", FieldValue: ref}}}
	}

	_, err = e.s.Submit(e.ctx, 1, "app1", use(private.Ref))
	require.NoError(t, err)
	_, err = e.s.Submit(e.ctx, 2, "app1", use(private.Ref))
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)
	require.InDelta(t, 1000, e.credits(2), 1e-6, "refused submit must not deduct credits")

	_, err = e.s.Submit(e.ctx, 2, "app1", use(public.Ref))
	require.NoError(t, err)

	_, err = e.s.Submit(e.ctx, 2, "app1", use("media:not-a-uuid"))
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)

	// Attempting to override fixed node 20 (resolution) must be rejected!
	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{
		Nodes: []RunningHubNodeOverride{{NodeID: "20", FieldName: "value", FieldValue: "1280"}},
	})
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)
}

func TestRHIT_SubmitValidation(t *testing.T) {
	e := newRHEnv(t)
	e.user(1, 1000)
	e.account("c1", RunningHubTierConsumer, 20)
	e.workflow("app1", 1, rhTestNodes)
	_, err := e.db.ExecContext(e.ctx, `INSERT INTO runninghub_workflows(webapp_id,name) VALUES('hidden','hidden')`)
	require.NoError(t, err)

	_, err = e.s.Submit(e.ctx, 1, "hidden", RunningHubSubmitRequest{})
	require.ErrorIs(t, err, ErrRunningHubNotFound, "disabled workflows are not runnable")

	_, err = e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{
		Nodes: []RunningHubNodeOverride{{NodeID: "99", FieldName: "evil", FieldValue: "x"}}})
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)
	require.Empty(t, e.rh.runs)
	require.InDelta(t, 1000, e.credits(1), 1e-6)

	e.user(2, 0)
	task, err := e.s.Submit(e.ctx, 1, "app1", RunningHubSubmitRequest{})
	require.NoError(t, err)
	_, err = e.s.Query(e.ctx, 2, task.ID)
	require.ErrorIs(t, err, ErrRunningHubNotFound)
	_, err = e.s.Cancel(e.ctx, 2, task.ID)
	require.ErrorIs(t, err, ErrRunningHubNotFound)
	list, err := e.s.ListTasks(e.ctx, 2, 10)
	require.NoError(t, err)
	require.Empty(t, list)
}

func TestRHIT_WorkflowCreateUpdateRefreshAndDriftBroken(t *testing.T) {
	e := newRHEnv(t)
	e.account("c1", RunningHubTierConsumer, 3)
	demo := `{"code":0,"msg":"ok","data":{"nodeInfoList":[{"nodeId":"12","fieldName":"image","fieldType":"IMAGE","description":"上传人像","fieldValue":"d.png"},{"nodeId":"20","fieldName":"value","fieldType":"LIST","description":"清晰度","fieldValue":"832"}]}}`
	detail := `{"code":0,"msg":"ok","data":{"name":"InfiniteTalk","instanceType":"plus","avgRunningSeconds":1010}}`
	e.s.httpClient = stubRH(func(r *http.Request) string {
		if r.URL.Path == "/api/webapp/detail" {
			return detail
		}
		return demo
	})

	w, err := e.s.CreateWorkflow(e.ctx, RunningHubWorkflowCreate{WebappID: " app9 ", AccessPassword: "enc-pass-123"})
	require.NoError(t, err)
	require.Equal(t, "app9", w.WebappID)
	require.False(t, w.Enabled, "new workflows start as draft/disabled")
	require.Equal(t, RHWorkflowStatusDraft, w.Status)
	require.True(t, w.HasAccessPassword)
	require.Equal(t, "InfiniteTalk", w.Name)
	require.Equal(t, "plus", w.InstanceType)
	require.Equal(t, 1010, w.AvgRunningSeconds)
	require.InDelta(t, 232.3, w.EstimatedRH, 1e-6, "plus tier bills 0.23 points/second (§2.2)")
	require.Len(t, w.FormSchema.Fields, 1, "upload node open by default")
	require.Equal(t, "image", w.FormSchema.Fields[0].Type)
	require.Len(t, w.FixedNodes, 1, "non-upload node fixed by default")
	require.Equal(t, "20", w.FixedNodes[0].NodeID)

	detail = `{"code":500,"msg":"boom","data":null}`
	w2, err := e.s.CreateWorkflow(e.ctx, RunningHubWorkflowCreate{WebappID: "app10"})
	require.NoError(t, err)
	require.Equal(t, "app10", w2.Name)
	require.InDelta(t, 60, w2.EstimatedRH, 1e-9)
	require.NoError(t, e.s.DeleteWorkflow(e.ctx, w2.ID))

	on := true
	w, err = e.s.UpdateWorkflow(e.ctx, w.ID, RunningHubWorkflowUpdate{
		Enabled:      &on,
		NodeInfoList: &[]rhNode{{"nodeId": "20", "fieldName": "value", "fieldValue": "1280"}},
	})
	require.NoError(t, err)
	require.True(t, w.Enabled)
	require.Equal(t, RHWorkflowStatusEnabled, w.Status)
	require.Equal(t, "1280", w.NodeInfoList[1]["fieldValue"])

	// Description-only change on an enabled workflow must NOT mark it broken (§3.2).
	demo = `{"code":0,"msg":"ok","data":{"nodeInfoList":[{"nodeId":"12","fieldName":"image","fieldType":"IMAGE","description":"新说明文案","fieldValue":"d.png"},{"nodeId":"20","fieldName":"value","fieldType":"LIST","description":"新清晰度说明","fieldValue":"832"}]}}`
	w, err = e.s.RefreshWorkflowNodes(e.ctx, w.ID)
	require.NoError(t, err)
	require.Equal(t, RHWorkflowStatusEnabled, w.Status)
	require.True(t, w.Enabled)

	// Upstream removes open node 12 -> enabled workflow transitions to broken and hides from user catalog!
	demo = `{"code":0,"msg":"ok","data":{"nodeInfoList":[{"nodeId":"20","fieldName":"value","fieldType":"LIST","fieldValue":"832"}]}}`
	w, err = e.s.RefreshWorkflowNodes(e.ctx, w.ID)
	require.NoError(t, err)
	require.Equal(t, RHWorkflowStatusBroken, w.Status)
	require.False(t, w.Enabled)

	list, err := e.s.ListWorkflows(e.ctx, true)
	require.NoError(t, err)
	require.Empty(t, list)

	require.NoError(t, e.s.DeleteWorkflow(e.ctx, w.ID))
	require.ErrorIs(t, e.s.DeleteWorkflow(e.ctx, w.ID), ErrRunningHubNotFound)
}
