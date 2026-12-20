-- DAGFlow schema (MySQL)
-- Matches bun models in internal/dao/model/flow.go and execution_record.go.

-- Flow definition table
CREATE TABLE IF NOT EXISTS `flow` (
    `id`          VARCHAR(64)  NOT NULL                COMMENT 'Flow ID',
    `name`        VARCHAR(255) NOT NULL                COMMENT 'Flow 名称',
    `description` VARCHAR(512) NOT NULL DEFAULT ''     COMMENT 'Flow 描述',
    `nodes_json`  TEXT                                 COMMENT '节点定义 JSON（FlowNode[]）',
    `edges_json`  TEXT                                 COMMENT '边定义 JSON（FlowEdge[]）',
    `version`     INT          NOT NULL DEFAULT 1      COMMENT '版本号',
    `status`      TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `create_time` TIMESTAMP(3) NULL                    COMMENT '创建时间',
    `update_time` TIMESTAMP(3) NULL                    COMMENT '更新时间',
    PRIMARY KEY (`id`),
    INDEX idx_name (`name`),
    INDEX idx_status (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- Execution record table (partitioned daily by created_at; partitions are auto-created and dropped by ArchivePartitionManager)
CREATE TABLE IF NOT EXISTS `execution_record` (
    `id`              VARCHAR(64)  NOT NULL                COMMENT '执行记录 ID',
    `flow_id`         VARCHAR(64)  NOT NULL                COMMENT 'Flow ID',
    `flow_name`       VARCHAR(128) NOT NULL                COMMENT 'Flow 名称',
    `task_id`         VARCHAR(64)  NOT NULL                COMMENT 'taskx Task ID',
    `idempotency_key` VARCHAR(64)  NULL                    COMMENT '幂等键',
    `created_at`      DATETIME     NOT NULL                COMMENT '创建时间(分区键)',
    PRIMARY KEY (`id`, `created_at`),
    INDEX idx_idempotency_key (`idempotency_key`),
    INDEX idx_flow_created (`flow_id`, `created_at` DESC),
    INDEX idx_created_at (`created_at` DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
PARTITION BY RANGE COLUMNS (`created_at`) (
    PARTITION p_init VALUES LESS THAN ('2026-01-01 00:00:00')
);
