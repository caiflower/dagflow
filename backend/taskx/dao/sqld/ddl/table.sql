-- Task table
CREATE TABLE IF NOT EXISTS `task` (
    `id`                VARCHAR(50)  NOT NULL COMMENT '任务ID',
    `request_id`        VARCHAR(255) NOT NULL DEFAULT '' COMMENT '请求ID',
    `task_name`         VARCHAR(255) NOT NULL DEFAULT '' COMMENT '任务名称',
    `worker`            VARCHAR(128) NOT NULL DEFAULT '' COMMENT '执行任务的工作节点',
    `urgent`            TINYINT(1)   NOT NULL DEFAULT 0 COMMENT '是否紧急任务(0:否, 1:是)',
    `state`             VARCHAR(20)  NOT NULL DEFAULT '' COMMENT '任务状态',
    `create_time`       TIMESTAMP(3) NULL COMMENT '创建时间',
    `last_run_time`     TIMESTAMP(3) NULL COMMENT '最后执行时间',
    `execute_time`      TIMESTAMP(3) NULL COMMENT '定时执行时间',
    `first_run_time`    TIMESTAMP(3) NULL COMMENT '首次开始执行时间',
    `finish_time`       TIMESTAMP(3) NULL COMMENT '进入终态时间',
    `affinity_type`     VARCHAR(20)  NOT NULL DEFAULT '' COMMENT '亲和性类型(random, force_same_node, prefer_same_node)',
    `primary_worker`    VARCHAR(128) NOT NULL DEFAULT '' COMMENT '主要执行节点',
    `rollback_strategy` VARCHAR(20)  NOT NULL DEFAULT 'rollback_all' COMMENT '回滚策略(rollback_all, rollback_failed, rollback_custom)',
    `shard_id`          INT          NOT NULL DEFAULT 0 COMMENT '逻辑调度分片ID',
    PRIMARY KEY (`id`),
    INDEX idx_state_create_time (`state`, `create_time`),
    INDEX idx_shard_state_exec (`shard_id`, `state`, `execute_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- SubTask table
CREATE TABLE IF NOT EXISTS `subtask` (
    `id`             VARCHAR(50)   NOT NULL COMMENT '子任务ID',
    `task_id`        VARCHAR(50)   NOT NULL DEFAULT '' COMMENT '所属任务ID',
    `task_name`      VARCHAR(255)  NOT NULL DEFAULT '' COMMENT '子任务名称',
    `trigger_mode`   VARCHAR(20)   NOT NULL DEFAULT 'all_predecessor' COMMENT '触发模式(all_predecessor, any_predecessor)',
    `priority`       INT           NOT NULL DEFAULT 0 COMMENT '优先级',
    `timeout`        INT           NOT NULL DEFAULT 0 COMMENT '超时时间(秒)',
    `input`          TEXT          COMMENT '子任务输入参数',
    `output`         TEXT          COMMENT '子任务输出结果',
    `state`          VARCHAR(20)   NOT NULL DEFAULT '' COMMENT '子任务状态',
    `worker`         VARCHAR(128)  NOT NULL DEFAULT '' COMMENT '执行子任务的工作节点',
    `retry`          TINYINT       NOT NULL DEFAULT 0 COMMENT '剩余重试次数',
    `retry_interval` INT           NOT NULL DEFAULT 0 COMMENT '重试间隔(秒)',
    `rollback`       VARCHAR(20)   NOT NULL DEFAULT '' COMMENT '回滚策略',
    `last_run_time`  TIMESTAMP(3)  NULL COMMENT '最后执行时间',
    `ready_time`     TIMESTAMP(3)  NULL COMMENT '前置依赖收敛可调度时间',
    `start_time`     TIMESTAMP(3)  NULL COMMENT '首次开始执行时间',
    `finish_time`    TIMESTAMP(3)  NULL COMMENT '进入终态时间',
    `settings`       VARCHAR(4096) NOT NULL DEFAULT '' COMMENT '扩展JSON配置(branch_config等)',
    `callback_token` VARCHAR(64)   NOT NULL DEFAULT '' COMMENT '异步回调围栏令牌',
    PRIMARY KEY (`id`),
    INDEX idx_task_id (`task_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- TaskEdge table
CREATE TABLE IF NOT EXISTS `task_edge` (
    `id`              VARCHAR(50) NOT NULL COMMENT '边ID',
    `task_id`         VARCHAR(50) NOT NULL COMMENT '所属任务ID',
    `from_subtask_id` VARCHAR(50) NOT NULL COMMENT '源子任务ID',
    `to_subtask_id`   VARCHAR(50) NOT NULL COMMENT '目标子任务ID',
    `edge_type`       VARCHAR(20) NOT NULL DEFAULT 'control+data' COMMENT '边类型(control, data, control+data)',
    `field_mappings`  TEXT        COMMENT '字段映射JSON',
    PRIMARY KEY (`id`),
    INDEX idx_task_id (`task_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- Task archive table (partitioned daily by archive_time; partitions are auto-created and dropped by ArchivePartitionManager)
CREATE TABLE IF NOT EXISTS `task_archive` (
    `id`                VARCHAR(50)  NOT NULL COMMENT '任务ID',
    `request_id`        VARCHAR(255) NOT NULL DEFAULT '' COMMENT '请求ID',
    `task_name`         VARCHAR(255) NOT NULL DEFAULT '' COMMENT '任务名称',
    `worker`            VARCHAR(128) NOT NULL DEFAULT '' COMMENT '执行任务的工作节点',
    `urgent`            TINYINT(1)   NOT NULL DEFAULT 0 COMMENT '是否紧急任务(0:否, 1:是)',
    `state`             VARCHAR(20)  NOT NULL DEFAULT '' COMMENT '任务状态',
    `create_time`       TIMESTAMP(3) NULL COMMENT '创建时间',
    `last_run_time`     TIMESTAMP(3) NULL COMMENT '最后执行时间',
    `execute_time`      TIMESTAMP(3) NULL COMMENT '定时执行时间',
    `first_run_time`    TIMESTAMP(3) NULL COMMENT '首次开始执行时间',
    `finish_time`       TIMESTAMP(3) NULL COMMENT '进入终态时间',
    `affinity_type`     VARCHAR(20)  NOT NULL DEFAULT '' COMMENT '亲和性类型(random, force_same_node, prefer_same_node)',
    `primary_worker`    VARCHAR(128) NOT NULL DEFAULT '' COMMENT '主要执行节点',
    `rollback_strategy` VARCHAR(20)  NOT NULL DEFAULT 'rollback_all' COMMENT '回滚策略(rollback_all, rollback_failed, rollback_custom)',
    `shard_id`          INT          NOT NULL DEFAULT 0 COMMENT '逻辑调度分片ID',
    `archive_time`      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '归档时间(分区键)',
    PRIMARY KEY (`id`, `archive_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
PARTITION BY RANGE COLUMNS (`archive_time`) (
    PARTITION p_init VALUES LESS THAN ('2026-01-01 00:00:00')
);

-- SubTask archive table (partitioned daily by archive_time)
CREATE TABLE IF NOT EXISTS `subtask_archive` (
    `id`             VARCHAR(50)   NOT NULL COMMENT '子任务ID',
    `task_id`        VARCHAR(50)   NOT NULL DEFAULT '' COMMENT '所属任务ID',
    `task_name`      VARCHAR(255)  NOT NULL DEFAULT '' COMMENT '子任务名称',
    `trigger_mode`   VARCHAR(20)   NOT NULL DEFAULT 'all_predecessor' COMMENT '触发模式(all_predecessor, any_predecessor)',
    `priority`       INT           NOT NULL DEFAULT 0 COMMENT '优先级',
    `timeout`        INT           NOT NULL DEFAULT 0 COMMENT '超时时间(秒)',
    `input`          TEXT          COMMENT '子任务输入参数',
    `output`         TEXT          COMMENT '子任务输出结果',
    `state`          VARCHAR(20)   NOT NULL DEFAULT '' COMMENT '子任务状态',
    `worker`         VARCHAR(128)  NOT NULL DEFAULT '' COMMENT '执行子任务的工作节点',
    `retry`          TINYINT       NOT NULL DEFAULT 0 COMMENT '剩余重试次数',
    `retry_interval` INT           NOT NULL DEFAULT 0 COMMENT '重试间隔(秒)',
    `rollback`       VARCHAR(20)   NOT NULL DEFAULT '' COMMENT '回滚策略',
    `last_run_time`  TIMESTAMP(3)  NULL COMMENT '最后执行时间',
    `ready_time`     TIMESTAMP(3)  NULL COMMENT '前置依赖收敛可调度时间',
    `start_time`     TIMESTAMP(3)  NULL COMMENT '首次开始执行时间',
    `finish_time`    TIMESTAMP(3)  NULL COMMENT '进入终态时间',
    `settings`       VARCHAR(4096) NOT NULL DEFAULT '' COMMENT '扩展JSON配置(branch_config等)',
    `callback_token` VARCHAR(64)   NOT NULL DEFAULT '' COMMENT '异步回调围栏令牌',
    `archive_time`   DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '归档时间(分区键)',
    PRIMARY KEY (`id`, `archive_time`),
    INDEX idx_task_id (`task_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
PARTITION BY RANGE COLUMNS (`archive_time`) (
    PARTITION p_init VALUES LESS THAN ('2026-01-01 00:00:00')
);

-- TaskEdge archive table (partitioned daily by archive_time)
CREATE TABLE IF NOT EXISTS `task_edge_archive` (
    `id`              VARCHAR(50) NOT NULL COMMENT '边ID',
    `task_id`         VARCHAR(50) NOT NULL COMMENT '所属任务ID',
    `from_subtask_id` VARCHAR(50) NOT NULL COMMENT '源子任务ID',
    `to_subtask_id`   VARCHAR(50) NOT NULL COMMENT '目标子任务ID',
    `edge_type`       VARCHAR(20) NOT NULL DEFAULT 'control+data' COMMENT '边类型(control, data, control+data)',
    `field_mappings`  TEXT        COMMENT '字段映射JSON',
    `archive_time`    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '归档时间(分区键)',
    PRIMARY KEY (`id`, `archive_time`),
    INDEX idx_task_id (`task_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
PARTITION BY RANGE COLUMNS (`archive_time`) (
    PARTITION p_init VALUES LESS THAN ('2026-01-01 00:00:00')
);
