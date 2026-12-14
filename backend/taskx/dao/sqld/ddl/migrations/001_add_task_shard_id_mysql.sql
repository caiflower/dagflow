-- Migration: add logical dispatch shard_id column and composite scan index (MySQL).
-- Apply before upgrading to a release containing model.Task.ShardID.

ALTER TABLE `task`
    ADD COLUMN `shard_id` INT NOT NULL DEFAULT 0 COMMENT 'logical dispatch shard id';

CREATE INDEX `idx_shard_status_state_exec`
    ON `task` (`shard_id`, `status`, `state`, `execute_time`);

ALTER TABLE `task_archive`
    ADD COLUMN `shard_id` INT NOT NULL DEFAULT 0 COMMENT 'logical dispatch shard id';
