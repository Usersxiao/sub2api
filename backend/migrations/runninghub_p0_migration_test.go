package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunningHubP0MigrationIsAdditiveAndDefinesLotsAndLedger(t *testing.T) {
	content, err := FS.ReadFile("275_runninghub_p0_billing_and_security.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS api_key_enc BYTEA")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_credit_lots")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_task_lot_holds")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_credit_ledger")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS form_schema JSONB")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS fixed_nodes JSONB")
	// Rollback safety (§8): additive migration must not drop columns or tables.
	require.NotContains(t, strings.ToUpper(sql), "DROP COLUMN")
	require.NotContains(t, strings.ToUpper(sql), "DROP TABLE")
}

func TestRunningHubP1MigrationIsAdditiveAndDefinesPlatformTables(t *testing.T) {
	content, err := FS.ReadFile("276_runninghub_p1_platform.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS point_balance")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS member_expires_at")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS queue_state")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS webhook_secret_hash")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_app_grants")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_spend_daily")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_point_packages")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_account_renewals")
	require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS runninghub_account_reconciliations")
	require.NotContains(t, strings.ToUpper(sql), "DROP COLUMN")
	require.NotContains(t, strings.ToUpper(sql), "DROP TABLE")
	require.NotContains(t, strings.ToUpper(sql), "DROP INDEX")
}

func TestRunningHubFailureReasonMigrationIsAdditive(t *testing.T) {
	content, err := FS.ReadFile("277_runninghub_failure_reason_and_pending_mirror.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS failure_reason TEXT NOT NULL DEFAULT ''")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS mirror_pending BOOLEAN NOT NULL DEFAULT false")
	require.NotContains(t, strings.ToUpper(sql), "DROP COLUMN")
	require.NotContains(t, strings.ToUpper(sql), "DROP TABLE")
}

func TestModelUsagePointsMigrationKeepsExistingLedgerOps(t *testing.T) {
	content, err := FS.ReadFile("278_model_usage_points.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql, "ADD COLUMN IF NOT EXISTS model_points_per_cny NUMERIC(12,4) NOT NULL DEFAULT 80")
	for _, op := range []string{"purchase", "grant", "hold", "capture", "release", "refund", "refund_purchase", "expire", "adjust", "model"} {
		require.Contains(t, sql, "'"+op+"'")
	}
	require.NotContains(t, strings.ToUpper(sql), "DROP COLUMN")
	require.NotContains(t, strings.ToUpper(sql), "DROP TABLE")
}
