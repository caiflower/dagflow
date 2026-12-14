-- Migration: add logical dispatch shard_id column and composite scan index (SQLite).
-- Apply before upgrading to a release containing model.Task.ShardID.

ALTER TABLE task ADD COLUMN shard_id INT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_task_shard_status_state_exec
    ON task(shard_id, status, state, execute_time);

ALTER TABLE task_archive ADD COLUMN shard_id INT NOT NULL DEFAULT 0;
