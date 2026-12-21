# OpsPi

基于 **Go 控制面 + 官方 Pi (TS) Sidecar + Speculative Fork-Join 并行调度** 的微服务 AIOps 故障根因排查 Agent 平台。

完整 4 周工程规划与架构设计见 [docs/PLAN.md](docs/PLAN.md)。

## 快速开始（第 3 周：官方 Pi SDK + Fork-Join + Artifact 卸载已就绪）

### 1. 安装 Sidecar 依赖与运行全链路竞态测试
```bash
cd sidecar-pi && npm install && cd ..
make test
make build
```

### 2. 启动本地微服务故障靶场（无需 Docker）
```bash
# 终端 1：一键拉起 gateway(:8081) -> order(:8082) -> inventory(:8083)
make lab-up

# 终端 2：注入慢 SQL 故障并制造真实告警日志
make chaos FAULT=slow_sql
curl -i http://127.0.0.1:8081/api/checkout
```

### 3. 启动 Go 控制面（支持三种 Sidecar 模式）
- **脚本化真实 Pi SDK 模式（零 API Key，驱动真实 `@earendil-works/pi-coding-agent@1.10.0`）**：
  ```bash
  OPSPI_SIDECAR_MODE=pi-scripted make run-server
  ```
- **真实 LLM 模式（OpenAI 兼容 / DeepSeek / Anthropic / Gemini）**：
  ```bash
  OPSPI_SIDECAR_MODE=pi LLM_PROVIDER=deepseek LLM_MODEL=deepseek-chat LLM_API_KEY=<YOUR_KEY> make run-server
  # 如使用自定义 OpenAI 兼容网关，可额外指定 LLM_BASE_URL=https://your-gateway/v1
  ```
- **零依赖轻量 Mock 模式**：
  ```bash
  make run-server
  ```

### 4. 打开内置单页运维控制台（零构建依赖 / 离线可用）
启动 `make run-server` 后，直接浏览器访问：
- `http://127.0.0.1:8090/`（或 `http://127.0.0.1:8090/index.html`）

控制台已通过 Go `//go:embed` 内置到控制面二进制中，支持：
- **实时靶场监控与一键演练**：查看 `gateway` / `order` / `inventory` 健康状态、延迟与错误数，一键「注入并打流」或「一键注入并排障」。
- **实时 SSE 事件流与断点续传**：基于 `fetch()` + `ReadableStream`，支持 `X-Tenant-ID`、可选 `Authorization: Bearer <key>`、按分支过滤及 `Last-Event-ID` 模拟断线续传。
- **Fork-Join Session Tree 可视化**：直观展示 `main` 主干分叉为并行 `hyp-*` 分支后的合并（`merged`）与剪枝（`pruned`）状态及 pinned 证据节点。
- **HITL 人工审批与 Artifact 审计**：在线批准/拒绝 `k8s_rollback` 等高危写操作并联动靶场自愈，点击 `artifact_id` 抽屉审计卸载的原始大日志与 `evidence_verification` 证据链校验结果。

### 5. 体验 Fork-Join 并行排查、剪枝、Artifact 回读与审批自愈
```bash
# 异步提交排障任务（202 Accepted，活跃态同指纹自动幂等去重）
curl -s -X POST http://127.0.0.1:8090/api/v1/incidents \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: team-a' \
  -d '{"alert_fingerprint":"order:slow_sql","alert_name":"CheckoutHighLatency","service":"gateway","severity":"P1","summary":"POST /api/checkout P99 > 1.5s"}'

# 订阅 SSE 事件流（观察 triage -> fork_started -> 多分支并发排查 -> fork_joined 剪枝 -> approval_required）
curl -N -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/events

# 审批通过（联动靶场 order 服务 reset 实现真实自愈！）
curl -s -X POST http://127.0.0.1:8090/api/v1/approvals/<APPROVAL_ID>/decision \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: team-a' \
  -d '{"decision":"approve","reviewer":"sre-alice","reason":"confirmed slow sql"}'

# 查看分叉与剪枝后的 Session Tree（可清晰看到 merged 与 pruned 分支共享同一个 parent_id）
curl -s -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/tree

# 审计超阈值自动卸载的大日志原始 Artifact
curl -s -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/artifacts/<ARTIFACT_ID>
```
