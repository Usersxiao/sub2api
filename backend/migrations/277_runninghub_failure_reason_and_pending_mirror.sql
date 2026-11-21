-- RunningHub: keep the upstream failure reason on the task, and track results
-- whose copy into our storage is still pending (the user was charged and gets
-- the RunningHub URL until the background mirror finishes).
-- Strictly additive migration (no column/table/index drops; see §3.1, §8).

ALTER TABLE runninghub_tasks
    ADD COLUMN IF NOT EXISTS failure_reason TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS mirror_pending BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX IF NOT EXISTS idx_runninghub_tasks_mirror_pending
    ON runninghub_tasks (next_attempt_at)
    WHERE mirror_pending;
