-- 1. Task table
CREATE TABLE IF NOT EXISTS task (
    id VARCHAR(50) PRIMARY KEY /* 任务ID */,
    request_id VARCHAR(255) NOT NULL DEFAULT '' /* 请求ID */,
    task_name VARCHAR(255) NOT NULL DEFAULT '' /* 任务名称 */,
    worker VARCHAR(128) NOT NULL DEFAULT '' /* 执行任务的工作节点 */,
    urgent TINYINT NOT NULL DEFAULT 0 /* 是否紧急任务(0:否, 1:是) */,
    state VARCHAR(20) NOT NULL DEFAULT '' /* 任务状态 */,
    create_time TIMESTAMP(3) /* 创建时间，保留3位毫秒 */,
    last_run_time TIMESTAMP(3) /* 最后执行时间，保留3位毫秒 */,
    execute_time TIMESTAMP(3) /* 定时执行时间，保留3位毫秒 */,
    first_run_time TIMESTAMP(3) /* 首次开始执行时间，保留3位毫秒 */,
    finish_time TIMESTAMP(3) /* 进入终态时间，保留3位毫秒 */,
    affinity_type VARCHAR(20) NOT NULL DEFAULT '' /* 亲和性类型(random, force_same_node, prefer_same_node) */,
    primary_worker VARCHAR(128) NOT NULL DEFAULT '' /* 主要执行节点 */,
    rollback_strategy VARCHAR(20) NOT NULL DEFAULT 'rollback_all' /* 回滚策略(rollback_all, rollback_failed, rollback_custom) */,
    shard_id INT NOT NULL DEFAULT 0 /* 逻辑调度分片ID */
);

CREATE INDEX IF NOT EXISTS idx_task_state_create_time ON task(state, create_time);
CREATE INDEX IF NOT EXISTS idx_task_shard_state_exec ON task(shard_id, state, execute_time);

-- 2. Subtask table
CREATE TABLE IF NOT EXISTS subtask (
    id VARCHAR(50) PRIMARY KEY /* 子任务ID */,
    task_id VARCHAR(50) NOT NULL DEFAULT '' /* 所属任务ID */,
    task_name VARCHAR(255) NOT NULL DEFAULT '' /* 子任务名称 */,
    trigger_mode VARCHAR(20) NOT NULL DEFAULT 'all_predecessor' /* 触发模式(all_predecessor, any_predecessor) */,
    priority INT NOT NULL DEFAULT 0 /* 优先级 */,
    timeout INT NOT NULL DEFAULT 0 /* 超时时间(秒) */,
    input TEXT /* 子任务输入参数 */,
    output TEXT /* 子任务输出结果 */,
    state VARCHAR(20) NOT NULL DEFAULT '' /* 子任务状态 */,
    worker VARCHAR(128) NOT NULL DEFAULT '' /* 执行子任务的工作节点 */,
    retry TINYINT NOT NULL DEFAULT 0 /* 剩余重试次数 */,
    retry_interval INT NOT NULL DEFAULT 0 /* 重试间隔(秒) */,
    rollback VARCHAR(20) NOT NULL DEFAULT '' /* 回滚策略 */,
    last_run_time TIMESTAMP(3) /* 最后执行时间，保留3位毫秒 */,
    ready_time TIMESTAMP(3) /* 前置依赖收敛可调度时间，保留3位毫秒 */,
    start_time TIMESTAMP(3) /* 首次开始执行时间，保留3位毫秒 */,
    finish_time TIMESTAMP(3) /* 进入终态时间，保留3位毫秒 */,
    settings VARCHAR(4096) NOT NULL DEFAULT '' /* 扩展JSON配置(branch_config等) */,
    callback_token VARCHAR(64) NOT NULL DEFAULT '' /* 异步回调围栏令牌 */
);

CREATE INDEX IF NOT EXISTS idx_subtask_task_id ON subtask(task_id);

-- 3. TaskEdge table
CREATE TABLE IF NOT EXISTS task_edge (
    id VARCHAR(50) PRIMARY KEY /* 边ID */,
    task_id VARCHAR(50) NOT NULL /* 所属任务ID */,
    from_subtask_id VARCHAR(50) NOT NULL /* 源子任务ID */,
    to_subtask_id VARCHAR(50) NOT NULL /* 目标子任务ID */,
    edge_type VARCHAR(20) NOT NULL DEFAULT 'control+data' /* 边类型(control, data, control+data) */,
    field_mappings TEXT /* 字段映射JSON */
);

CREATE INDEX IF NOT EXISTS idx_task_edge_task_id ON task_edge(task_id);

-- 4. Task archive table
CREATE TABLE IF NOT EXISTS task_archive (
    id VARCHAR(50) NOT NULL /* 任务ID */,
    request_id VARCHAR(255) NOT NULL DEFAULT '' /* 请求ID */,
    task_name VARCHAR(255) NOT NULL DEFAULT '' /* 任务名称 */,
    worker VARCHAR(128) NOT NULL DEFAULT '' /* 执行任务的工作节点 */,
    urgent TINYINT NOT NULL DEFAULT 0 /* 是否紧急任务(0:否, 1:是) */,
    state VARCHAR(20) NOT NULL DEFAULT '' /* 任务状态 */,
    create_time TIMESTAMP(3) /* 创建时间，保留3位毫秒 */,
    last_run_time TIMESTAMP(3) /* 最后执行时间，保留3位毫秒 */,
    execute_time TIMESTAMP(3) /* 定时执行时间，保留3位毫秒 */,
    first_run_time TIMESTAMP(3) /* 首次开始执行时间，保留3位毫秒 */,
    finish_time TIMESTAMP(3) /* 进入终态时间，保留3位毫秒 */,
    affinity_type VARCHAR(20) NOT NULL DEFAULT '' /* 亲和性类型(random, force_same_node, prefer_same_node) */,
    primary_worker VARCHAR(128) NOT NULL DEFAULT '' /* 主要执行节点 */,
    rollback_strategy VARCHAR(20) NOT NULL DEFAULT 'rollback_all' /* 回滚策略(rollback_all, rollback_failed, rollback_custom) */,
    shard_id INT NOT NULL DEFAULT 0 /* 逻辑调度分片ID */,
    archive_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP /* 归档时间 */,
    PRIMARY KEY (id, archive_time)
);

-- 5. Subtask archive table
CREATE TABLE IF NOT EXISTS subtask_archive (
    id VARCHAR(50) NOT NULL /* 子任务ID */,
    task_id VARCHAR(50) NOT NULL DEFAULT '' /* 所属任务ID */,
    task_name VARCHAR(255) NOT NULL DEFAULT '' /* 子任务名称 */,
    trigger_mode VARCHAR(20) NOT NULL DEFAULT 'all_predecessor' /* 触发模式(all_predecessor, any_predecessor) */,
    priority INT NOT NULL DEFAULT 0 /* 优先级 */,
    timeout INT NOT NULL DEFAULT 0 /* 超时时间(秒) */,
    input TEXT /* 子任务输入参数 */,
    output TEXT /* 子任务输出结果 */,
    state VARCHAR(20) NOT NULL DEFAULT '' /* 子任务状态 */,
    worker VARCHAR(128) NOT NULL DEFAULT '' /* 执行子任务的工作节点 */,
    retry TINYINT NOT NULL DEFAULT 0 /* 剩余重试次数 */,
    retry_interval INT NOT NULL DEFAULT 0 /* 重试间隔(秒) */,
    rollback VARCHAR(20) NOT NULL DEFAULT '' /* 回滚策略 */,
    last_run_time TIMESTAMP(3) /* 最后执行时间，保留3位毫秒 */,
    ready_time TIMESTAMP(3) /* 前置依赖收敛可调度时间，保留3位毫秒 */,
    start_time TIMESTAMP(3) /* 首次开始执行时间，保留3位毫秒 */,
    finish_time TIMESTAMP(3) /* 进入终态时间，保留3位毫秒 */,
    settings VARCHAR(4096) NOT NULL DEFAULT '' /* 扩展JSON配置(branch_config等) */,
    callback_token VARCHAR(64) NOT NULL DEFAULT '' /* 异步回调围栏令牌 */,
    archive_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP /* 归档时间 */,
    PRIMARY KEY (id, archive_time)
);

CREATE INDEX IF NOT EXISTS idx_subtask_archive_task_id ON subtask_archive(task_id);

-- 6. TaskEdge archive table
CREATE TABLE IF NOT EXISTS task_edge_archive (
    id VARCHAR(50) NOT NULL /* 边ID */,
    task_id VARCHAR(50) NOT NULL /* 所属任务ID */,
    from_subtask_id VARCHAR(50) NOT NULL /* 源子任务ID */,
    to_subtask_id VARCHAR(50) NOT NULL /* 目标子任务ID */,
    edge_type VARCHAR(20) NOT NULL DEFAULT 'control+data' /* 边类型(control, data, control+data) */,
    field_mappings TEXT /* 字段映射JSON */,
    archive_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP /* 归档时间 */,
    PRIMARY KEY (id, archive_time)
);

CREATE INDEX IF NOT EXISTS idx_task_edge_archive_task_id ON task_edge_archive(task_id);
