-- Platform text and image model calls are billed in AI points: each settled
-- call's USD cost becomes points at model_usd_to_cny x model_points_per_cny
-- (1 yuan = 80 points by default) and is debited like any other spend.
-- Strictly additive apart from widening the ledger op whitelist.

ALTER TABLE runninghub_settings
    ADD COLUMN IF NOT EXISTS model_points_enabled BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS model_points_per_cny NUMERIC(12,4) NOT NULL DEFAULT 80,
    ADD COLUMN IF NOT EXISTS model_usd_to_cny NUMERIC(12,4) NOT NULL DEFAULT 7.2;

ALTER TABLE runninghub_credit_ledger DROP CONSTRAINT IF EXISTS runninghub_credit_ledger_op_check;
ALTER TABLE runninghub_credit_ledger ADD CONSTRAINT runninghub_credit_ledger_op_check
    CHECK (op IN ('purchase', 'grant', 'hold', 'capture', 'release', 'refund', 'refund_purchase', 'expire', 'adjust', 'model'));
