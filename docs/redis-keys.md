# DAGFlow Redis Key 设计与内容说明

本文档完整说明 DAGFlow 中所有 Redis Key 的命名规范、统一前缀配置、数据结构、存储内容、生命周期（TTL / 清理策略）以及在不同存储模式（`sql` / `both`）下的行为差异，便于开发排障与线上运维。

---

## 1. 命名规范与统一前缀配置

### 1.1 配置文件统一管理

全部 Redis Key 的命名空间由 `backend/etc/config.yaml` 中的 `redis_keys` 统一管理，多环境共享同一 Redis 实例时只需修改 `redis_keys.prefix` 即可隔离全部 12 类 Key，同时支持按模块单独覆写：

```yaml
redis_keys:
  prefix: "dagflow"
  # 以下子前缀均为可选，留空时基于 prefix 自动派生（首尾多余冒号会自动裁剪）：
  # taskx: ""         # 默认 "{prefix}:taskx"（prefix 为空时默认 "taskx"）
  # node: ""          # 默认 "{prefix}:node"（prefix 为空时默认 "dagflow:node"）
  # func: ""          # 默认 "{prefix}:func"（prefix 为空时默认 "dagflow:func"）
  # submit_idem: ""   # 默认 "{prefix}:submit:idem"（prefix 为空时默认 "dagflow:submit:idem"）
```

**派生与兼容优先级：**

| 模块 | 配置项 | 生效优先级与默认值 |
| :--- | :--- | :--- |
| `taskx` DAO 缓存 & 异步租约 | `redis_keys.taskx` | `redis_keys.taskx` > 旧字段 `storage.redis_key_prefix` > `"{redis_keys.prefix}:taskx"` > `"taskx"` |
| `noderegistry` 节点信息 | `redis_keys.node` | `redis_keys.node` > `"{redis_keys.prefix}:node"`（`prefix` 为空时为 `"dagflow:node"`） |
| `noderegistry` 函数索引 | `redis_keys.func` | `redis_keys.func` > `"{redis_keys.prefix}:func"`（`prefix` 为空时为 `"dagflow:func"`） |
| `execution_service` 提交幂等锁 | `redis_keys.submit_idem` | `redis_keys.submit_idem` > `"{redis_keys.prefix}:submit:idem"`（`prefix` 为空时为 `"dagflow:submit:idem"`） |

### 1.2 命名规范与存储模式差异

- **`taskx` DAO 与异步租约 Key**均以 `{taskx_prefix}`（下文简写 `{prefix}`）为前缀，默认值为 `dagflow:taskx`（当 `redis_keys.prefix: "dagflow"` 且未覆写 `redis_keys.taskx` 时）。
- **实体与任务索引 Key** 采用 Redis Cluster Hash Tag（`{id}`），保证同一 `taskID` 下的 `task:{taskID}`、`task:{taskID}:subtasks`、`task:{taskID}:edges` 落在同一 Hash Slot。
- **存储模式差异**：
  - `storage.backend: "sql"`：不使用 `taskx` DAO 缓存 Key；若主服务配置了 Redis，仍会使用 `{prefix}:async:*`、`{node_prefix}:*`、`{func_prefix}:*`、`{submit_idem_prefix}:*`。
  - `storage.backend: "redis"`：已下线，配置后启动时直接报错。纯 Redis 无法在取消任务时原子地检查子任务状态，请改用 `"sql"` 或 `"both"`。
  - `storage.backend: "both"`：SQL 作为持久化真源，Redis 作为 Write-Through 缓存层；仅缓存活跃表（`Task` / `Subtask` / `TaskEdge`），归档表（`*_archive`）直连 SQL；任务进入终态后由 `TerminalTTL` 自动过期，并由 `HybridBackupManager` 归档时顺带清理残留 Key。

---

## 2. Redis Key 总览表

| Key 模板 | 类型 | 用途 | 适用模式 | TTL / 清理策略 |
| :--- | :--- | :--- | :--- | :--- |
| `{prefix}:task:{taskID}` | Hash | 单个 DAG 任务实体详情 | `both` | 活跃期无 TTL；终态设 `terminal_ttl`（默认 `5m`）；归档时删除 |
| `{prefix}:subtask:{subtaskID}` | Hash | 单个子任务节点详情 | `both` | 同所属任务 |
| `{prefix}:todo:shard:{shardID}` | ZSet | 分片待调度队列（按执行时间排序） | `both` | 无 TTL；终态 `ZREM`，重试重新 `ZADD` |
| `{prefix}:task:{taskID}:subtasks` | Set | 任务到子任务 ID 的关联索引 | `both` | 同所属任务 |
| `{prefix}:task:{taskID}:edges` | String | 任务的全部 DAG 边列表（JSON 数组，空边为 `"[]"`） | `both` | 同所属任务 |
| `{prefix}:cache:warmed` | String | 缓存预热完成哨兵与时间戳 | `both` | 无 TTL；Redis 重启/清空后消失并触发自动预热 |
| `{prefix}:cache:warmup:lock` | String | 集群预热分布式互斥锁 | `both` | `warmup_lock_ttl`（默认 `30s`）；预热结束由 Lua 校验 owner 后释放 |
| `{prefix}:async:lease` | ZSet | 异步长任务租约过期索引（按过期时间排序） | 全部模式（配置 Redis 时） | 无 TTL；`ReportProgress` 续期 `ZADD`，终态/超时 `ZREM` |
| `{prefix}:async:meta:{subtaskID}` | Hash | 异步长任务元数据、实时进度与取消标记 | 全部模式（配置 Redis 时） | `deadline + 10m`（至少 `10m`）；终态/超时主动 `DEL` |
| `{node_prefix}:{nodeID}` | String | 远程执行器节点注册信息（`noderegistry`，默认 `dagflow:node:{nodeID}`） | 全部模式 | `5m`（心跳续期） |
| `{func_prefix}:{funcName}` | Set | 函数名到注册节点 ID 的映射（`noderegistry`，默认 `dagflow:func:{funcName}`） | 全部模式 | 随节点注册/反注册维护 |
| `{submit_idem_prefix}:{key}` | String | 异步提交幂等锁（`execution_service`，默认 `dagflow:submit:idem:{key}`） | 全部模式 | `idempotency_ttl`（防并发重复提交） |

---

## 3. 实体数据 Key（Hash）详解

实体 Hash 均通过 `redisd.toHash` / `fromHash` 序列化：Go 结构体先按 `json` tag 转为扁平 `map[string]string`，**JSON 字符串类型字段会自动去除外层双引号**以便 Lua 脚本直接做等值比对（如 CAS 校验 `worker`）。

**大字段压缩**：长度不小于 `128` 字节的字符串字段（如 `input`、`output`、`settings`、`description`、`edges` JSON）在写入 Redis 前会使用 gzip 压缩并进行 base64 编码，存储为 `dfgz1:<base64>`；读取时由 `fromHash` / `decodeEdgesJSON` 透明解压。压缩后未变小的值保持明文，历史明文数据无需迁移即可兼容读取；`worker`、`state`、`callbackToken` 等 Lua 脚本参与 CAS 的小字段不会被压缩。`base64` 编码保证批量 Lua 脚本（JSON 序列化参数）传输二进制安全。

### 3.1 `{prefix}:task:{taskID}`（Hash）
存储 `model.Task` 的完整字段：

| Field | 类型说明 | 含义 |
| :--- | :--- | :--- |
| `id` | string | 任务唯一 ID |
| `requestID` | string | 外部请求幂等 ID |
| `taskName` | string | 所属 Flow / 任务名称 |
| `input` | string | 任务输入参数（通常为 JSON 字符串） |
| `output` | string | 任务输出结果（通常为 JSON 字符串） |
| `worker` | string | 当前抢占执行该任务的节点名（CAS 比较字段） |
| `retry` | int8 | 剩余重试次数 |
| `retryInterval` | int32 | 重试间隔（秒） |
| `urgent` | bool | 是否紧急任务（`"true"` / `"false"`） |
| `state` | string | 任务状态：`pending` / `running` / `succeeded` / `failed` / `cancelled` |
| `description` | string | 任务描述 |
| `createTime` | string | 创建时间（`basic.Time` 序列化字符串） |
| `firstRunTime` | string | 首次开始执行时间（监控指标以 SQL 为准，不参与 Redis CAS 增量写） |
| `lastRunTime` | string | 最后执行时间 |
| `finishTime` | string | 任务进入终态时间（监控指标以 SQL 为准，不参与 Redis CAS 增量写） |
| `executeTime` | string | 计划执行时间（用于计算 ZSet Score） |
| `status` | int8 | 逻辑状态：`1` 启用、`0` 禁用、`-1` 软删除（读时过滤 `status <= 0`） |
| `affinityType` | string | 节点亲和性策略：`SameNode` / `ForceSameNode` / `Random` |
| `primaryWorker` | string | 亲和性主节点名 |
| `rollbackStrategy` | string | 回滚策略：`rollback_all` / `rollback_failed` / `rollback_custom` |
| `shardID` | int32 | 所属逻辑分片编号（`0 .. shardCount-1`） |

### 3.2 `{prefix}:subtask:{subtaskID}`（Hash）
存储 `model.Subtask` 的完整字段：

| Field | 类型说明 | 含义 |
| :--- | :--- | :--- |
| `id` | string | 子任务唯一 ID |
| `taskID` | string | 所属主任务 ID |
| `preSubtaskID` | string | 前置子任务 ID 列表 |
| `taskName` | string | 子任务节点名称 |
| `triggerMode` | string | 触发模式：`all_predecessor` / `any_predecessor` |
| `priority` | int | 调度优先级 |
| `timeout` | int | 执行超时时间（秒） |
| `input` | string | 子任务输入参数 |
| `output` | string | 子任务输出结果 |
| `state` | string | 子任务状态：`pending` / `running` / `waiting` / `succeeded` / `failed` / `skipped` / `cancelled` |
| `worker` | string | 当前抢占执行该子任务的节点名（CAS 比较字段） |
| `retry` | int8 | 剩余重试次数 |
| `retryInterval` | int32 | 重试间隔（秒） |
| `rollback` | string | 回滚状态 / 策略 |
| `readyTime` | string | 前置依赖就绪时间（监控指标以 SQL 为准，不参与 Redis CAS 增量写） |
| `startTime` | string | 首次开始执行时间（监控指标以 SQL 为准，不参与 Redis CAS 增量写） |
| `lastRunTime` | string | 最后执行时间（更新时写入 `2006-01-02 15:04:05`） |
| `finishTime` | string | 子任务进入终态时间（监控指标以 SQL 为准，不参与 Redis CAS 增量写） |
| `status` | int8 | 逻辑状态：`1` 启用、`0` 禁用、`-1` 软删除 |
| `settings` | string | 扩展配置 JSON（如 `branch_config`、`protocol`、`protocolConfig`） |
| `callbackToken` | string | 异步长任务回调 Fencing Token（仅异步执行期间有效，终态/重试时清空） |

---

## 4. 调度与关联索引 Key（ZSet / Set / String）详解

### 4.1 `{prefix}:todo:shard:{shardID}`（ZSet）
- **作用**：分片级待调度任务索引，支持 `master` 模式（扫描全部分片）与 `sharded` 模式（节点只扫描自己拥有的分片）的高效到期扫描。
- **内容**：
  - `Member`：`taskID`
  - `Score`：`task.ExecuteTime.Time().Unix()`（秒级 Unix 时间戳；若 `ExecuteTime` 为零值则 `Score = 0`，表示立即调度）。
- **变更时机**：
  - 任务写入时入队（`both` 模式下若写入时已是终态则不入队）；
  - 任务状态变更为 `succeeded` / `failed` 时执行 `ZREM` 移出队列；
  - 任务重试状态变更为 `pending` / `running` 时重新 `ZADD` 放回队列；
  - 归档清理时执行 `ZREM` 兜底清理。

### 4.2 `{prefix}:task:{taskID}:subtasks`（Set）
- **作用**：按 `taskID` 快速反查其下所有子任务（支撑 `SubtaskDAO.GetByTaskID` 以及终态 TTL / 清理时的整组级联操作）。
- **内容**：`Member` 为各个 `subtaskID`。

### 4.3 `{prefix}:task:{taskID}:edges`（String）
- **作用**：将单个 DAG 任务的全部边打包为单个 JSON 数组（`[]model.TaskEdge`）存储，消除每条边独立的 `edge:{edgeID}` Hash Key，典型 DAG 可减少 40%~50% 的总 Key 数量，且读取只需 1 次 `GET`（批量为 1 次 Pipeline `GET`）。
- **内容**：
  - 正常情况：JSON 数组，元素包含 `id`、`taskID`、`fromSubtaskID`、`toSubtaskID`、`edgeType`、`fieldMappings`、`createTime`；JSON 长度不小于 128 字节时同样按 `dfgz1:<base64(gzip)>` 压缩存储，读取时透明解压；
  - **0 条边（空数组 `"[]"`）**：单节点 DAG 写入 `"[]"`；读取时 Key 存在且值为 `"[]"` 表示“缓存命中且确实 0 条边”，Key 不存在（`redis.Nil`）表示“缓存未命中（需回源 SQL）”，天然防穿透且无需额外哨兵值。

### 4.4 `{prefix}:async:lease`（ZSet）
- **作用**：异步长任务（`execMode=async`，状态为 `waiting`）的租约过期索引，由 `AsyncLeaseStore`（`backend/taskx/async_lease.go`）管理。将「进度保活超时（`heartbeatTimeout`）」与「总超时（`taskTimeout`）」合并为单一截止时间戳，使过期巡检 `ZRANGEBYSCORE -inf now LIMIT 0 100` 只命中真正已过期的任务，避免全量扫描活跃长任务。
- **内容**：
  - `Member`：`{taskID}|{subtaskID}`
  - `Score`：`leaseExpireAt.Unix()`（秒级 Unix 时间戳，取 `min(now + heartbeatTimeout, deadline)`）
- **变更时机**：
  - 异步节点 `Submit` 受理并进入 `waiting` 时 `ZADD`；
  - 每次 `ReportProgress` 校验 token 通过后更新 `Score`（纯写 Redis，零 SQL 写入）；
  - 收到 `ReportResult` 终态、失败重试或超时回收时执行 `ZREM` 清理；
  - 巡检遇到畸形 member 时自动 `ZREM` 清除，防止阻塞头部。

### 4.5 `{prefix}:async:meta:{subtaskID}`（Hash）
- **作用**：存储单个在途异步长任务的鉴权 Token、超时参数、最新进度与取消标记。采用 `{subtaskID}` Hash Tag，由单 Key Lua 脚本 `scriptAsyncReportProgress` 原子执行校验与更新，在 Redis Cluster 模式下无 `CROSSSLOT` 问题。
- **字段说明**：

| Field | 类型说明 | 含义 |
| :--- | :--- | :--- |
| `taskId` | string | 所属主任务 ID（权威值，用于校验与拼接 `lease` ZSet member） |
| `token` | string | 当前执行轮次的 `callbackToken`（Fencing Token） |
| `heartbeatTimeoutSec` | int64 | 心跳/进度保活超时秒数（默认 `120`） |
| `deadlineUnix` | int64 | 任务总超时截止时间戳（Unix 秒，限制续租上限） |
| `heartbeatAt` | int64 | 最近一次有效 `ReportProgress` 的 Unix 秒级时间戳 |
| `progress` | int32 | 最新进度百分比（`0..100`） |
| `message` | string | 最新阶段文案（如 `"transcoding 60%"`） |
| `cancelled` | int | 取消标记：`0` 正常、`1` 已取消（Task 失败时写入，供客户端下次 `ReportProgress` 感知并提前停算） |

- **TTL 与恢复**：
  - 创建时设置 `EXPIRE = max(deadline - now + 10m, 10m)`，任务终态或超时回收时立即 `DEL`；
  - 若 Redis 重启导致 Key 丢失，下次 `ReportProgress` 命中 `NOT_FOUND` 时会自动回查持久化存储（`SubtaskDAO.GetByID`）校验 `callback_token` 并重建该 Hash 与 `lease` ZSet；对已完成/非法任务由进程内有界负缓存（`missCache`，TTL `30s`，上限 `4096`）抑制重复回源。

---

## 5. 缓存协调与预热控制 Key（仅 `both` 模式）

### 5.1 `{prefix}:cache:warmed`（String）
- **作用**：
  1. **调度扫描零开销哨兵**：`get_todo_by_shards` Lua 脚本以 `KEYS[1]` 校验该 Key 是否存在；若不存在（冷启动或 Redis 重启清空），直接返回 `NOT_WARMED`，调度器立刻回退 SQL 并异步触发预热，杜绝空缓存导致漏调待执行任务。
  2. **多节点防重复预热**：保存最近一次预热完成的纳秒级 Unix 时间戳（如 `"1797243351025033000"`）。当其他节点在 Redis 恢复后准备预热时，若发现该时间戳晚于自身最后一次降级/失步时间，直接清零 `needRewarm` 并跳过冗余预热。
- **TTL**：无过期时间（仅在 Redis 重启或人工清空时消失）。

### 5.2 `{prefix}:cache:warmup:lock`（String）
- **作用**：分布式互斥锁，防止 Redis 重启或多节点同时启动时并发全量预热打爆 SQL。
- **内容**：128-bit 加密随机十六进制字符串（如 `"a3f8..."`）作为锁持有者 `owner`。
- **TTL 与释放**：通过 `SET ... NX EX <warmup_lock_ttl>`（默认 `30s`）加锁，结束时通过 Lua 脚本 `unlock_if_owner` 原子比对 `owner` 后删除，防止超时误删其他节点的锁。

---

## 6. Key 生命周期与 TTL / 清理机制（`both` 模式）

```text
[任务提交 RunInTx]
  SQL Commit 成功 ──▶ batch_exec 写入 task / subtasks / edges / 索引 Set / todo:shard ZSet（无 TTL）
                             │
                             ▼
[执行流转 CAS / SetOutput / SetInput / SetRetry]
  SQL 更新成功 ──▶ hset_if_exists 条件更新（若 Key 已被驱逐则跳过，绝不写入残缺 Hash）
                             │
                             ▼
[任务进入终态 succeeded / failed]
  SQL 更新成功 ──▶ task_set_state_single + ZREM 移出 todo:shard
                ──▶ task_expire_bundle 对 task + subtasks 索引 Set + 全部 subtask + edges Key 统一设置 EXPIRE = terminal_ttl
                             │
             ┌───────────────┴───────────────┐
             ▼                               ▼
[任务被重试 pending / running]       [归档任务 HybridBackupManager]
  • 若 Key 未过期：PERSIST 取消 TTL    • SQL 迁移至 *_archive 表并删主表
    并重新 ZADD 回 todo:shard          • task_delete_bundle 幂等删除 Redis 残留 Key
  • 若 Key 已过期：SyncTask 从 SQL     • 后续详情查询由 SQLTaskQueryService 自动回退归档表
    重新回填完整任务（无 TTL）
```

> **历史终态回源保护**：若终态任务已按 `terminal_ttl` 过期但尚未归档，后续读取 `GetByID` / `GetByTaskID` 回源 SQL 主表命中后，回填 Redis 时会自动附带 `terminal_ttl`，避免历史查询造成 Redis 内存持续膨胀。

---

## 7. Redis Cluster 与 Lua 脚本管理说明

- `redisd` / `cached` 的原子 CAS 与复合写批处理均由 `common-tools/redis/v2` 的 `v2.ScriptManager` 统一管理（`EVALSHA` + `NOSCRIPT` 自动回退 `EVAL` 并异步重载）；批量多 Key 只读查询（如 `GetByTaskIDs` 边读取与 Cluster 模式批量 `HGETALL`）通过 `Pipeline` 单次 RTT 完成。
- **单机 / 哨兵模式**：跨 Key 批量操作通过单次 Lua 脚本完成（`ExecBatch` 按单批最多 200 条命令分块，防止阻塞或超包限制）。
- **Redis Cluster 模式**：由于 `subtask:{subtaskID}`、`todo:shard:{shardID}` 与 `task:{taskID}` 分属不同 Slot，`ScriptExecutor` 会自动检测 `*redis.ClusterClient`，按 CRC16-CCITT Hash Slot（`redisd.HashSlot`）分桶执行同 Slot Lua 脚本，并在初始化时通过 `ForEachMaster` 预加载脚本到所有 Master 节点。`task:{taskID}:edges` 因带有 `{taskID}` Hash Tag，与 `task:{taskID}` 和 `task:{taskID}:subtasks` 天然落在同一 Slot。

---

## 8. 附录：非 `taskx` 模块的 Redis Key（`noderegistry` / `execution_service`）

主服务中的远程执行器注册中心（`backend/internal/noderegistry/registry.go`）与异步提交幂等控制（`backend/internal/service/execution_service.go`）同样通过 `redis_keys` 统一配置（默认前缀基于 `redis_keys.prefix: "dagflow"` 派生，也可通过 `redis_keys.node`、`redis_keys.func`、`redis_keys.submit_idem` 分别覆写）：

| Key 模板 | 类型 | 内容与作用 | TTL |
| :--- | :--- | :--- | :--- |
| `{node_prefix}:{nodeID}` | String | JSON 序列化的 `NodeInfo`（`nodeId`、`address`、`functions`、`lastHeartbeat`、`maxConcurrency`、`activeCount`、`funcMaxConcurrency`、`funcActiveCounts`），记录在线远程执行器节点及两级并发容量/实时负载 | `5m`（心跳超时阈值 `30s`） |
| `{func_prefix}:{funcName}` | Set | 注册了该远程函数的所有 `nodeID` 集合，用于按函数名发现可用执行节点 | 无 TTL（随注册/注销维护） |
| `{submit_idem_prefix}:{key}` | String | 异步提交幂等分布式锁（写入执行 ID / 占位值），防止 Kafka 重投或并发请求重复创建执行记录 | `idempotency_ttl`（默认由提交配置控制） |
