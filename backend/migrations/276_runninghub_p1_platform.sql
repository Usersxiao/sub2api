-- RunningHub P1: pool scheduling metadata, task queueing & webhook columns,
-- media inspection & moderation columns, app group grants, daily spend caps,
-- monthly point packages, account renewals, and daily account reconciliations.
-- Strictly additive migration (no column/table/index drops; see §3.1, §8).

-- 1. Pool account metadata: cached point balance, upstream concurrency, membership plan & expiry, pause reason.
ALTER TABLE runninghub_accounts
    ADD COLUMN IF NOT EXISTS point_balance NUMERIC(20,6),
    ADD COLUMN IF NOT EXISTS point_checked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS upstream_task_counts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS member_plan TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS member_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS paused_reason TEXT NOT NULL DEFAULT '';

-- 2. Task queueing, stage, idempotency, batching, webhook secret hash & portrait authorization.
ALTER TABLE runninghub_tasks
    ALTER COLUMN account_id DROP NOT NULL,
    ALTER COLUMN upstream_task_id SET DEFAULT '';

ALTER TABLE runninghub_tasks
    ADD COLUMN IF NOT EXISTS idempotency_key TEXT,
    ADD COLUMN IF NOT EXISTS queue_state TEXT NOT NULL DEFAULT 'dispatched',
    ADD COLUMN IF NOT EXISTS stage TEXT NOT NULL DEFAULT 'waiting',
    ADD COLUMN IF NOT EXISTS batch_id UUID,
    ADD COLUMN IF NOT EXISTS estimated_seconds INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS webhook_secret_hash TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS webhook_received_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS portrait_authorized BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS group_id BIGINT,
    ADD COLUMN IF NOT EXISTS error_code TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS retry_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ;

CREATE UNIQUE INDEX IF NOT EXISTS idx_rh_tasks_user_idempotency
    ON runninghub_tasks (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_rh_tasks_queue_waiting
    ON runninghub_tasks (queue_state, created_at ASC)
    WHERE settled_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_rh_tasks_user_inflight
    ON runninghub_tasks (user_id)
    WHERE queue_state = 'dispatched' AND settled_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_rh_tasks_batch_id
    ON runninghub_tasks (batch_id)
    WHERE batch_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_rh_tasks_settled_created
    ON runninghub_tasks (created_at DESC, id DESC)
    WHERE settled_at IS NOT NULL;

-- 3. Media probe metadata & moderation hook (§3.4, §3.9).
ALTER TABLE runninghub_media
    ADD COLUMN IF NOT EXISTS duration_seconds NUMERIC(12,3),
    ADD COLUMN IF NOT EXISTS width INTEGER,
    ADD COLUMN IF NOT EXISTS height INTEGER,
    ADD COLUMN IF NOT EXISTS moderation_status TEXT NOT NULL DEFAULT 'passed';

-- 4. Platform pricing, feature gating & daily limit settings (§3.5, §3.11).
ALTER TABLE runninghub_settings
    ADD COLUMN IF NOT EXISTS point_cost_cny NUMERIC(12,6) NOT NULL DEFAULT 0.010,
    ADD COLUMN IF NOT EXISTS point_markup NUMERIC(10,4) NOT NULL DEFAULT 0.20,
    ADD COLUMN IF NOT EXISTS daily_platform_limit NUMERIC(20,6) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS default_user_daily_limit NUMERIC(20,6) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_account_points_threshold NUMERIC(20,6) NOT NULL DEFAULT 500,
    ADD COLUMN IF NOT EXISTS feature_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS feature_group_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS webhook_base_url TEXT NOT NULL DEFAULT '';

-- 5. Per-app group authorization (§3.2, §3.5): empty grants for an app means visible to all groups.
CREATE TABLE IF NOT EXISTS runninghub_app_grants (
    app_id     BIGINT NOT NULL REFERENCES runninghub_workflows(id) ON DELETE CASCADE,
    group_id   BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (app_id, group_id)
);

CREATE INDEX IF NOT EXISTS idx_runninghub_app_grants_group
    ON runninghub_app_grants (group_id);

-- 6. Daily user spend tracking (§3.5).
CREATE TABLE IF NOT EXISTS runninghub_spend_daily (
    user_id    BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    day        DATE NOT NULL,
    points     NUMERIC(20,6) NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, day)
);

CREATE INDEX IF NOT EXISTS idx_runninghub_spend_daily_day
    ON runninghub_spend_daily (day);

-- 7. Monthly point packages (§3.11).
CREATE TABLE IF NOT EXISTS runninghub_point_packages (
    id            BIGSERIAL PRIMARY KEY,
    name          TEXT NOT NULL,
    description   TEXT NOT NULL DEFAULT '',
    points        NUMERIC(20,6) NOT NULL CHECK (points > 0),
    bonus_points  NUMERIC(20,6) NOT NULL DEFAULT 0 CHECK (bonus_points >= 0),
    price_cny     NUMERIC(12,2) NOT NULL CHECK (price_cny > 0),
    validity_days INTEGER NOT NULL DEFAULT 31 CHECK (validity_days > 0),
    enabled       BOOLEAN NOT NULL DEFAULT TRUE,
    sale_paused   BOOLEAN NOT NULL DEFAULT FALSE,
    sort_order    INTEGER NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO runninghub_point_packages (name, description, points, bonus_points, price_cny, validity_days, enabled, sale_paused, sort_order)
SELECT v.name, v.description, v.points, v.bonus_points, v.price_cny, v.validity_days, TRUE, FALSE, v.sort_order
FROM (VALUES
    ('体验包', '约可生成 4 条 20 秒数字人视频', 1000::numeric, 0::numeric, 12.00::numeric, 31, 10),
    ('标准包', '约可生成 21 条 20 秒数字人视频', 5000::numeric, 0::numeric, 60.00::numeric, 31, 20),
    ('进阶包', '约可生成 28 分钟数字人视频', 20000::numeric, 0::numeric, 240.00::numeric, 31, 30)
) AS v(name, description, points, bonus_points, price_cny, validity_days, sort_order)
WHERE NOT EXISTS (SELECT 1 FROM runninghub_point_packages);

-- 8. Pool account renewals & expiry-loss ledger (§3.8, §3.11).
CREATE TABLE IF NOT EXISTS runninghub_account_renewals (
    id                  BIGSERIAL PRIMARY KEY,
    account_id          BIGINT NOT NULL REFERENCES runninghub_accounts(id) ON DELETE CASCADE,
    member_plan         TEXT NOT NULL DEFAULT '',
    points_purchased    NUMERIC(20,6) NOT NULL DEFAULT 0,
    cost_cny            NUMERIC(12,2) NOT NULL DEFAULT 0,
    expired_loss_points NUMERIC(20,6) NOT NULL DEFAULT 0,
    expires_at          TIMESTAMPTZ,
    note                TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_runninghub_account_renewals_account
    ON runninghub_account_renewals (account_id, created_at DESC);

-- 9. Daily pool account reconciliation records (§3.8, §3.10).
CREATE TABLE IF NOT EXISTS runninghub_account_reconciliations (
    id                   BIGSERIAL PRIMARY KEY,
    account_id           BIGINT NOT NULL REFERENCES runninghub_accounts(id) ON DELETE CASCADE,
    day                  DATE NOT NULL,
    start_balance        NUMERIC(20,6),
    end_balance          NUMERIC(20,6),
    purchased_points     NUMERIC(20,6) NOT NULL DEFAULT 0,
    expired_points       NUMERIC(20,6) NOT NULL DEFAULT 0,
    task_upstream_points NUMERIC(20,6) NOT NULL DEFAULT 0,
    diff_points          NUMERIC(20,6) NOT NULL DEFAULT 0,
    diff_ratio           NUMERIC(10,6) NOT NULL DEFAULT 0,
    alerted              BOOLEAN NOT NULL DEFAULT FALSE,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, day)
);

CREATE INDEX IF NOT EXISTS idx_runninghub_account_reconciliations_day
    ON runninghub_account_reconciliations (day DESC);
