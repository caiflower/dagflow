# DAGFlow

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

DAGFlow 是一个可视化工作流平台，通过 DAG（有向无环图）编排分布式任务，支持多协议执行、异步长任务管理、远程节点调度和运行监控。

## 核心功能

### 1. 可视化 DAG 编排
- 拖拽式编辑画布，支持起始节点、任务节点、条件分支节点和结束节点，可在线编排并保存流程。
- 支持基于上游输出的条件分支路由，以及节点间的字段映射和参数传递。
- 内置 DAG 校验，保存或运行前检测环路、孤立节点和必填配置缺失。

### 2. 多协议任务执行
- 内置 HTTP、gRPC 和 RemoteFunc 三种执行协议，可在控制台查看协议列表与配置说明。
- 支持同步执行与异步长任务模式，异步任务支持实时进度上报、心跳保活和结果回调。

### 3. 分布式调度与运行控制
- 支持主从调度和分片并行调度两种模式。
- 支持失败重试、执行超时、运行中取消、多种回滚策略和节点亲和性调度。
- 支持提交幂等去重，历史终态任务可自动归档并按分区清理。

### 4. RemoteFunc 远程节点管理
- Worker 节点启动后自动注册所提供的函数并定期发送心跳，控制台可查看节点状态与已注册函数。
- 支持节点级和单函数级两级并发限制；节点过载时自动退避重排并尝试故障转移到其他可用节点。

### 5. 多入口触发与执行追踪
- 可通过 Web 控制台手动运行，也支持通过 HTTP、gRPC 或 Kafka 异步提交任务。
- 执行详情页展示任务整体状态、完成进度，以及每个节点的输入、输出、耗时和错误信息。

### 6. 三维监控中心（Monitor Center）
- 任务维度：查看排队时间与执行时间（P50 / P95 / P99）、实时并发度、吞吐量和成功率。
- 子任务维度：查看排队时间（排除上游依赖等待）、同步与异步执行耗时、运行/等待并发度、过载重排速率以及慢节点 Top 10。
- RemoteFunc Worker 维度：查看在线节点数、心跳延迟、两级并发水位、调用耗时与错误率以及故障转移统计。
- 提供两种监控数据源：内置 SQL 聚合模式（无需额外部署时序数据库），以及 Prometheus + Grafana 对接模式。

### 7. 本地启动与多环境隔离
- 本地默认使用 SQLite 和内置 Redis，启动时自动建表并创建索引；生产环境可切换为 MySQL 和外部 Redis。
- 支持在配置文件中统一设置数据库表前缀和 Redis Key 前缀，方便多环境共用数据库或 Redis 实例。

## 快速开始

### 1. 启动后端服务

```bash
cd backend
go run ./cmd/server
```

默认使用 SQLite 和内置 Redis，启动后监听 `http://localhost:8080`（HTTP）和 `:50051`（gRPC）。

### 2. 启动前端控制台

```bash
cd frontend
npm install
npm run dev
```

浏览器访问 `http://localhost:3000` 即可使用 Flow 管理、DAG 编辑器、执行记录、节点注册中心和监控中心。

### 3. 运行示例 Worker 与监控数据（可选）

```bash
# 启动示例 RemoteFunc Worker
./examples/start-workers.sh

# 生成监控演示数据
./examples/seed-monitor-data.sh
```

更多示例说明见 [examples/README.md](examples/README.md)。

## 相关文档

- [示例与演示指南](examples/README.md)
- [Redis Key 设计与前缀配置说明](docs/redis-keys.md)

## License

本项目基于 Apache License 2.0 开源。
