-- RunningHub P0: credit lots & ledger (31-day validity, earliest-expiry first),
-- workflow form_schema / fixed_nodes whitelist, encrypted account keys, and
-- point-settlement columns. Additive-only migration (no column drops; see §8).

-- 1. Account key encryption columns (plaintext api_key column kept nullable for
--    safe rollback; service startup encrypts existing plaintext into api_key_enc
--    and clears api_key, with physical column drop deferred to final post-verify migration).
ALTER TABLE runninghub_accounts
    ADD COLUMN IF NOT EXISTS api_key_enc BYTEA,
    ADD COLUMN IF NOT EXISTS api_key_last4 TEXT NOT NULL DEFAULT '';

ALTER TABLE runninghub_accounts
    ALTER COLUMN api_key DROP NOT NULL,
    ALTER COLUMN api_key SET DEFAULT '';

-- 2. Workflow form whitelist, fixed nodes, encrypted access password, hold factor & stats.
ALTER TABLE runninghub_workflows
    ADD COLUMN IF NOT EXISTS form_schema JSONB NOT NULL DEFAULT '{"version":1,"fields":[]}'::jsonb,
    ADD COLUMN IF NOT EXISTS fixed_nodes JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS upstream_hash TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'draft',
    ADD COLUMN IF NOT EXISTS access_password_enc BYTEA,
    ADD COLUMN IF NOT EXISTS hold_factor NUMERIC(12,6) NOT NULL DEFAULT 1.2,
    ADD COLUMN IF NOT EXISTS limits JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS stats JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS example_media JSONB NOT NULL DEFAULT '{}'::jsonb;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'runninghub_workflows_status_check'
    ) THEN
        ALTER TABLE runninghub_workflows
            ADD CONSTRAINT runninghub_workflows_status_check
            CHECK (status IN ('draft', 'enabled', 'disabled', 'broken'));
    END IF;
END $$;

UPDATE runninghub_workflows
SET status = 'enabled'
WHERE enabled = TRUE AND status = 'draft';

UPDATE runninghub_workflows
SET instance_type = 'standard'
WHERE btrim(instance_type) = '';

ALTER TABLE runninghub_workflows
    ALTER COLUMN instance_type SET DEFAULT 'standard';

-- 3. Task point-settlement metadata & user input snapshot.
ALTER TABLE runninghub_tasks
    ADD COLUMN IF NOT EXISTS inputs_json JSONB,
    ADD COLUMN IF NOT EXISTS settle_mode TEXT,
    ADD COLUMN IF NOT EXISTS upstream_points NUMERIC(20,6),
    ADD COLUMN IF NOT EXISTS cost_seconds INTEGER;

-- 4. User credit summary overdraft tracking + credit lots + per-task lot holds + credit ledger.
ALTER TABLE runninghub_user_credits
    ADD COLUMN IF NOT EXISTS debt NUMERIC(20,6) NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS runninghub_credit_lots (
    id          BIGSERIAL PRIMARY KEY,
    user_id     BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    source      TEXT NOT NULL CHECK (source IN ('purchase', 'grant', 'migration', 'adjust')),
    order_id    TEXT,
    points      NUMERIC(20,6) NOT NULL CHECK (points > 0),
    remaining   NUMERIC(20,6) NOT NULL CHECK (remaining >= 0),
    held        NUMERIC(20,6) NOT NULL DEFAULT 0 CHECK (held >= 0),
    expires_at  TIMESTAMPTZ NOT NULL,
    expired_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_runninghub_credit_lots_user_expires
    ON runninghub_credit_lots (user_id, expires_at ASC, id ASC);

CREATE INDEX IF NOT EXISTS idx_runninghub_credit_lots_expirable
    ON runninghub_credit_lots (expires_at)
    WHERE remaining > 0 OR expired_at IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_runninghub_credit_lots_source_order
    ON runninghub_credit_lots (source, order_id)
    WHERE order_id IS NOT NULL AND order_id <> '';

CREATE TABLE IF NOT EXISTS runninghub_task_lot_holds (
    task_id    UUID NOT NULL,
    lot_id     BIGINT NOT NULL REFERENCES runninghub_credit_lots(id) ON DELETE CASCADE,
    amount     NUMERIC(20,6) NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (task_id, lot_id)
);

CREATE INDEX IF NOT EXISTS idx_runninghub_task_lot_holds_lot
    ON runninghub_task_lot_holds (lot_id);

CREATE TABLE IF NOT EXISTS runninghub_credit_ledger (
    id            BIGSERIAL PRIMARY KEY,
    user_id       BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    task_id       UUID,
    op            TEXT NOT NULL CHECK (op IN ('purchase', 'grant', 'hold', 'capture', 'release', 'refund', 'refund_purchase', 'expire', 'adjust')),
    amount        NUMERIC(20,6) NOT NULL,
    balance_after NUMERIC(20,6) NOT NULL,
    request_id    TEXT NOT NULL UNIQUE,
    note          TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_runninghub_credit_ledger_user_created
    ON runninghub_credit_ledger (user_id, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_runninghub_credit_ledger_task
    ON runninghub_credit_ledger (task_id)
    WHERE task_id IS NOT NULL;

-- Backfill pre-existing positive runninghub_user_credits into a 31-day migration lot
-- and matching initial ledger entry so cached balances and lots start consistent.
INSERT INTO runninghub_credit_lots (user_id, source, order_id, points, remaining, expires_at)
SELECT uc.user_id,
       'migration',
       'migration:' || uc.user_id::text,
       uc.rh_credits,
       uc.rh_credits,
       NOW() + INTERVAL '31 days'
FROM runninghub_user_credits uc
WHERE uc.rh_credits > 0
  AND NOT EXISTS (SELECT 1 FROM runninghub_credit_lots l WHERE l.user_id = uc.user_id)
ON CONFLICT DO NOTHING;

INSERT INTO runninghub_credit_ledger (user_id, op, amount, balance_after, request_id, note)
SELECT uc.user_id,
       'grant',
       uc.rh_credits,
       uc.rh_credits,
       'migration:ledger:' || uc.user_id::text,
       'initial credit migration'
FROM runninghub_user_credits uc
WHERE uc.rh_credits > 0
  AND NOT EXISTS (SELECT 1 FROM runninghub_credit_ledger lg WHERE lg.user_id = uc.user_id)
ON CONFLICT (request_id) DO NOTHING;

UPDATE runninghub_user_credits
SET debt = -rh_credits
WHERE rh_credits < 0 AND debt = 0;
