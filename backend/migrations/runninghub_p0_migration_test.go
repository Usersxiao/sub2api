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
