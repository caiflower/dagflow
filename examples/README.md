# DAGFlow 示例与本地调试套件

本目录提供开箱即用的示例 Worker 与 Flow 模板，覆盖 **同步 `remoteFunc`、异步长任务 `remoteFunc`、异步长任务 `http`、同步 `http` 以及并行扇出/汇聚** 常见编排场景，方便本地体验与调试。

## 场景拓扑：AIGC 视频制作流水线

```text
开始
 ↓
脚本校验与分镜拆解  (remoteFunc · sync · worker-media:18081)
 ├──→ AI 视频渲染    (remoteFunc · async 长任务 · 默认 12s · worker-render:18082)
 └──→ 语音合成与字幕  (http · async 长任务 · 默认 8s · mock-http:18090)
         ↓ (并行汇聚)
音画合成与质检      (remoteFunc · sync · worker-media:18081)
 ↓
推送发布通知        (http · sync · mock-http:18090)
 ↓
结束
```

## 快速使用

1. **启动前后端**（若尚未启动）：
   - 后端：`cd backend && go run ./cmd/server`（HTTP `:8080`，gRPC `:50051`）
   - 前端：`cd frontend && npm run dev`（`http://localhost:3000`）
2. **启动示例 Worker 节点**：
   ```bash
   ./examples/start-workers.sh
   ```
   启动后会自动注册两个远程节点到引擎：
   - `worker-media-1` (`127.0.0.1:18081`)：提供 `validate_script`、`merge_and_qc`
   - `worker-render-1` (`127.0.0.1:18082`)：提供异步函数 `render_video`
   同时在 `http://127.0.0.1:18090` 启动 Mock HTTP 服务（`POST /api/tts/async`、`POST /api/notify`）。
3. **导入示例 Flow 模板**：
   ```bash
   ./examples/seed-flows.sh
   # 如需覆盖重建：
   ./examples/seed-flows.sh --reset
   ```
4. **生成监控中心演示数据（可选，配合 `monitor.provider: "builtin"` 开箱即用）**：
   ```bash
   ./examples/seed-monitor-data.sh
   # 可指定生成的历史分钟数（默认 90 分钟）：
   ./examples/seed-monitor-data.sh 180
   ```
5. **打开前端查看与运行**：
   - 在「节点管理」页可看到 `worker-media-1` 与 `worker-render-1` 在线。
   - 在「Flow 列表」打开 **AIGC 视频制作流水线 (本地调试)** 查看画布与异步参数配置。
   - 点击「运行」或在「执行记录」页触发执行，实时观察两个并行长任务的 `waiting` 状态与进度条推进。

## 自定义调试参数

由于节点间通过 `control+data` 边传递数据，只需在运行弹窗中为首节点 **「脚本校验与分镜拆解」** 传入 JSON，即可透传控制下游长任务行为：

- **拉长或缩短下游长任务耗时**：`{"title": "新品发布会宣传片", "durationSec": 25}`
- **模拟下游异步长任务中途失败并触发重试**：`{"durationSec": 6, "downstreamFail": true}`
- **模拟首节点校验失败**：`{"fail": true}`
