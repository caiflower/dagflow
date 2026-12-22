-- DAGFlow schema (MySQL)
-- Matches bun models in internal/dao/model/flow.go, execution_record.go, and auth.go.

-- Flow definition table
CREATE TABLE IF NOT EXISTS `flow` (
    `id`          VARCHAR(64)  NOT NULL                COMMENT 'Flow ID',
    `group_id`    VARCHAR(64)  NOT NULL DEFAULT 'default' COMMENT '所属组 ID',
    `name`        VARCHAR(255) NOT NULL                COMMENT 'Flow 名称',
    `description` VARCHAR(512) NOT NULL DEFAULT ''     COMMENT 'Flow 描述',
    `nodes_json`  TEXT                                 COMMENT '节点定义 JSON（FlowNode[]）',
    `edges_json`  TEXT                                 COMMENT '边定义 JSON（FlowEdge[]）',
    `version`     INT          NOT NULL DEFAULT 1      COMMENT '版本号',
    `status`      TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `created_by`  VARCHAR(64)  NOT NULL DEFAULT ''     COMMENT '创建人用户 ID',
    `create_time` TIMESTAMP(3) NULL                    COMMENT '创建时间',
    `update_time` TIMESTAMP(3) NULL                    COMMENT '更新时间',
    PRIMARY KEY (`id`),
    INDEX idx_group_status (`group_id`, `status`),
    INDEX idx_group_name (`group_id`, `name`),
    INDEX idx_name (`name`),
    INDEX idx_status (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- Execution record table (partitioned daily by created_at; partitions are auto-created and dropped by ArchivePartitionManager)
CREATE TABLE IF NOT EXISTS `execution_record` (
    `id`              VARCHAR(64)  NOT NULL                COMMENT '执行记录 ID',
    `group_id`        VARCHAR(64)  NOT NULL DEFAULT 'default' COMMENT '所属组 ID',
    `flow_id`         VARCHAR(64)  NOT NULL                COMMENT 'Flow ID',
    `flow_name`       VARCHAR(128) NOT NULL                COMMENT 'Flow 名称',
    `task_id`         VARCHAR(64)  NOT NULL                COMMENT 'taskx Task ID',
    `idempotency_key` VARCHAR(64)  NULL                    COMMENT '幂等键',
    `created_at`      DATETIME     NOT NULL                COMMENT '创建时间(分区键)',
    PRIMARY KEY (`id`, `created_at`),
    INDEX idx_group_idempotency (`group_id`, `idempotency_key`),
    INDEX idx_group_created (`group_id`, `created_at` DESC),
    INDEX idx_flow_created (`flow_id`, `created_at` DESC),
    INDEX idx_created_at (`created_at` DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
PARTITION BY RANGE COLUMNS (`created_at`) (
    PARTITION p_init VALUES LESS THAN ('2026-01-01 00:00:00')
);

-- System user table (sole built-in local admin + JIT provisioned SSO users)
CREATE TABLE IF NOT EXISTS `sys_user` (
    `id`             VARCHAR(64)  NOT NULL                COMMENT '用户 ID',
    `username`       VARCHAR(128) NOT NULL                COMMENT '登录用户名（全局唯一）',
    `display_name`   VARCHAR(128) NOT NULL DEFAULT ''     COMMENT '展示名称',
    `email`          VARCHAR(255) NOT NULL DEFAULT ''     COMMENT '邮箱',
    `auth_type`      VARCHAR(16)  NOT NULL                COMMENT '认证来源(local:本地admin, sso:单点登录)',
    `password_hash`  VARCHAR(255) NOT NULL DEFAULT ''     COMMENT '密码哈希(bcrypt，仅 local admin 非空)',
    `sso_provider`   VARCHAR(64)  NOT NULL DEFAULT ''     COMMENT 'SSO 插件标识',
    `sso_subject`    VARCHAR(255) NOT NULL DEFAULT ''     COMMENT 'SSO 外部唯一用户 ID',
    `is_super_admin` TINYINT      NOT NULL DEFAULT 0      COMMENT '是否超级管理员(0:否, 1:是)',
    `status`         TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `last_login_at`  TIMESTAMP(3) NULL                    COMMENT '最近登录时间',
    `create_time`    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time`    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_username (`username`),
    UNIQUE KEY uk_sso_identity (`sso_provider`, `sso_subject`),
    INDEX idx_status (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='系统用户表';

-- Business group table
CREATE TABLE IF NOT EXISTS `sys_group` (
    `id`          VARCHAR(64)  NOT NULL                COMMENT '组 ID（默认组 default）',
    `code`        VARCHAR(64)  NOT NULL                COMMENT '组唯一编码',
    `name`        VARCHAR(128) NOT NULL                COMMENT '组名称',
    `description` VARCHAR(512) NOT NULL DEFAULT ''     COMMENT '组描述',
    `status`      TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `create_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_code (`code`),
    INDEX idx_status (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='业务组表';

-- Role definition table (group_id='' for global reusable roles, non-empty for group-scoped roles)
CREATE TABLE IF NOT EXISTS `sys_role` (
    `id`          VARCHAR(64)  NOT NULL                COMMENT '角色 ID',
    `group_id`    VARCHAR(64)  NOT NULL DEFAULT ''     COMMENT '所属组 ID（空字符串表示全局通用角色）',
    `code`        VARCHAR(64)  NOT NULL                COMMENT '角色编码（如 rd/pm/viewer）',
    `name`        VARCHAR(128) NOT NULL                COMMENT '角色名称（如 研发/产品/只读）',
    `description` VARCHAR(512) NOT NULL DEFAULT ''     COMMENT '角色描述',
    `is_builtin`  TINYINT      NOT NULL DEFAULT 0      COMMENT '是否内置模板(0:否, 1:是)',
    `status`      TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `create_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_group_role_code (`group_id`, `code`),
    INDEX idx_group_id (`group_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='角色定义表';

-- Role menu permission table
CREATE TABLE IF NOT EXISTS `sys_role_menu` (
    `id`          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    `role_id`     VARCHAR(64)  NOT NULL                COMMENT '角色 ID',
    `menu_key`    VARCHAR(64)  NOT NULL                COMMENT '菜单标识',
    `create_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_role_menu (`role_id`, `menu_key`),
    INDEX idx_menu_key (`menu_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='角色菜单权限表';

-- User-group-role membership table
CREATE TABLE IF NOT EXISTS `sys_user_group` (
    `id`          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    `user_id`     VARCHAR(64)  NOT NULL                COMMENT '用户 ID',
    `group_id`    VARCHAR(64)  NOT NULL                COMMENT '组 ID',
    `role_id`     VARCHAR(64)  NOT NULL                COMMENT '组内角色 ID',
    `create_time` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_user_group (`user_id`, `group_id`),
    INDEX idx_group_id (`group_id`),
    INDEX idx_role_id (`role_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='用户与组角色关联表';

-- Client SDK AK/SK credential table
CREATE TABLE IF NOT EXISTS `sys_access_key` (
    `id`                VARCHAR(64)  NOT NULL                COMMENT '凭证记录 ID',
    `name`              VARCHAR(128) NOT NULL                COMMENT '凭证名称/用途说明',
    `access_key`        VARCHAR(64)  NOT NULL                COMMENT 'Access Key（全局唯一）',
    `secret_key_cipher` VARCHAR(512) NOT NULL                COMMENT 'Secret Key 密文（AES-256-GCM）',
    `group_id`          VARCHAR(64)  NOT NULL                COMMENT '绑定的组 ID',
    `scopes_json`       VARCHAR(512) NOT NULL DEFAULT '["*"]' COMMENT '能力范围 JSON',
    `status`            TINYINT      NOT NULL DEFAULT 1      COMMENT '状态(0:禁用, 1:启用)',
    `expires_at`        TIMESTAMP(3) NULL                    COMMENT '过期时间',
    `last_used_at`      TIMESTAMP(3) NULL                    COMMENT '最近使用时间',
    `created_by`        VARCHAR(64)  NOT NULL DEFAULT ''     COMMENT '创建人用户 ID',
    `create_time`       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time`       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY uk_access_key (`access_key`),
    INDEX idx_group_status (`group_id`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Client SDK AK/SK 凭证表';

-- Group 级加密环境变量表
CREATE TABLE IF NOT EXISTS `group_env_var` (
    `id` VARCHAR(64) NOT NULL COMMENT '变量ID',
    `group_id` VARCHAR(64) NOT NULL COMMENT '所属分组ID',
    `env_key` VARCHAR(128) NOT NULL COMMENT '环境变量名',
    `value_cipher` TEXT NOT NULL COMMENT 'AES-256-GCM 加密后的变量值',
    `description` VARCHAR(512) NOT NULL DEFAULT '' COMMENT '变量说明',
    `created_by` VARCHAR(64) NOT NULL DEFAULT '' COMMENT '创建人',
    `create_time` DATETIME NOT NULL COMMENT '创建时间',
    `update_time` DATETIME NOT NULL COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_group_env_key` (`group_id`, `env_key`),
    KEY `idx_group_id` (`group_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Group 级加密环境变量表';
