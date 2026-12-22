# OpsPi

基于 **Go 分布式控制面 + 官方 Pi (TS) Sidecar + Speculative Fork-Join 并行调度 + 垂直 AIOps Harness** 的微服务故障根因排查 Agent 平台。

- 总体架构与 4 周设计规划：[docs/PLAN.md](docs/PLAN.md)
- 当前已落地能力与交接清单：[docs/PROGRESS.md](docs/PROGRESS.md)

---

## 核心能力一览

- **Go 控制面与冷热存储**：`Store`（PostgreSQL + Memory）与 `EventBus`（Redis Stream + Memory）双后端；活跃态告警指纹幂等去重；多租户鉴权与令牌桶限流；`202 Accepted` 异步调度 + SSE `Last-Event-ID` 断线续传；邻接表持久化 `Session Tree`；HITL 高危写操作人工审批状态机与 `context.Context` 级联取消。
- **官方 Pi SDK + Speculative Fork-Join**：接入 `@earendil-works/pi-coding-agent@1.10.0` + `@earendil-works/pi-ai@1.10.0`（支持 `pi` / `pi-scripted` / `mock` 三模式），默认执行 `triage → 并行 investigate 分支 → merged/pruned 剪枝 → merge`，并支持按配置或按请求关闭 Fork-Join 切换单分支基线。
- **4 大垂直 Pi Harness 扩展（零构建 `.mjs`）**：
  - `phase-gate`：4 阶段 FSM 运行时拦截 + 动态工具掩码 + `AbortSignal` 预检；
  - `doom-loop-guard`：滑动窗口重复/失败熔断与换向纠偏；
  - `evidence-blackboard`：>2KB 大日志自动卸载 Artifact + 关键证据钉选 + Compaction 防丢失护栏；
  - `evidence-verifier`：分支结论与终态报告引用溯源校验，阻断编造引用。
- **全链路 Token / 步数 / 耗时计量**：Sidecar 按轮实时上报 `input`/`output`/`cache`/`total_tokens`、LLM 轮次、工具调用数与护栏拦截统计，控制面即时聚合落库并在控制台实时展示（含与模型平台一致的 `总输入 = 未缓存 + 缓存` 口径及阶段耗时分布）。
- **20 类无透题复杂故障靶场 + 自动化 A/B 评测闭环**：覆盖基础单点、多跳级联、大噪音日志（触发 Artifact 卸载）、假凶手发布干扰、多分支并发异常、慢探测超时与间歇性抖动共 7 大类 20 题，`opspi-eval` 一键对比 Vanilla Pi 基线与 OpsPi 完整版并输出 Markdown/JSON 报告。
- **生产可观测性与容错**：可配置 OpenTelemetry Tracing（`none` / `stdout` / `otlp`，串联 HTTP → Fork-Join 并发分支 → 工具网关与 HITL 审批 Span 树）以及控制面启动悬空任务/审批幂等恢复（严禁重放高危写审批）。

---

## 快速开始

### 1. 安装 Sidecar 依赖并验证基线
```bash
cd sidecar-pi && npm install && npm test && cd ..
go test -count=1 ./... && go vet ./... && make build
```

构建完成后会在 `bin/` 下生成 4 个二进制：`opspi-server`、`opspi-lab`、`opspi-chaos`、`opspi-eval`。

### 2. 启动本地微服务故障靶场（无需 Docker）
```bash
# 终端 1：一键拉起 gateway(:8081) -> order(:8082) -> inventory(:8083)
make lab-up

# 终端 2：查看全部 20 类无透题故障场景，注入并触发流量
./bin/opspi-chaos -list
make chaos FAULT=slow_sql
curl -i http://127.0.0.1:8081/api/checkout

# 恢复全部靶场服务至健康态
make chaos FAULT=reset
```

### 3. 启动 Go 控制面（支持 `.env` 与三种 Sidecar 模式）

- **真实 LLM 模式（推荐：通过 `.env` 加载配置）**：
  先复制 `.env.example` 为 `.env` 并填入 `LLM_PROVIDER` / `LLM_BASE_URL` / `LLM_MODEL` / `LLM_API_KEY`（`.env` 已在 `.gitignore` 中忽略）：
  ```bash
  cp .env.example .env
  # 编辑 .env 填入真实 LLM 配置后，一键导出环境变量并启动控制面：
  cd ~/Project/opspi && set -a && source .env && set +a && make run-server
  ```
  也可直接通过命令行环境变量临时指定：
  ```bash
  OPSPI_SIDECAR_MODE=pi LLM_PROVIDER=deepseek LLM_MODEL=deepseek-chat LLM_API_KEY=<YOUR_KEY> make run-server
  # 自定义 OpenAI 兼容网关可额外指定 LLM_BASE_URL=https://your-gateway/v1
  ```

- **脚本化真实 Pi SDK 模式（零 API Key，驱动真实 `@earendil-works/pi-coding-agent@1.10.0`）**：
  ```bash
  OPSPI_SIDECAR_MODE=pi-scripted make run-server
  ```

- **零依赖轻量 Mock 模式**：
  ```bash
  make run-server
  ```

### 4. 打开内置单页运维控制台（零构建依赖 / 离线可用）
启动 `make run-server` 后，直接浏览器访问：
- `http://127.0.0.1:8090/`（或 `http://127.0.0.1:8090/index.html`）

控制台通过 Go `//go:embed` 内置到控制面二进制中，支持：
- **实时靶场监控与 20 类场景一键演练**：查看 `gateway` / `order` / `inventory` 健康状态、延迟与错误数，按 7 大类分组选择 20 类故障一键「注入并打流」或「一键注入并排障」。
- **实时成本与耗时指标卡片**：任务运行与审批挂起期间实时刷新总 Token、`总输入（未缓存 + 缓存）`、输出、LLM 轮次、工具调用数、护栏介入次数、各阶段耗时条形图与阶段/分支明细表。
- **实时 SSE 事件流与断点续传**：基于 `fetch()` + `ReadableStream`，支持 `X-Tenant-ID`、可选 `Authorization: Bearer <key>`、按分支过滤及 `Last-Event-ID` 模拟断线续传。
- **Fork-Join Session Tree 可视化**：直观展示 `main` 主干分叉为并行 `hyp-*` 分支后的合并（`merged`）与剪枝（`pruned`）状态及 pinned 证据节点。
- **HITL 人工审批与 Artifact 审计**：在线批准/拒绝 `k8s_rollback` 等高危写操作并联动靶场自愈，点击 `artifact_id` 抽屉审计卸载的原始大日志与 `evidence_verification` 证据链校验结果。

### 5. 运行自动化 A/B 评测（`opspi-eval`）
保持终端 1 的 `make lab-up` 运行，即可一键对比 **Vanilla Pi 基线（关闭 Harness + 单分支串行）** 与 **OpsPi 完整版（Fork-Join + 4 大 Harness + Artifact 卸载）**：

```bash
# 查看 20 道基准评测题
./bin/opspi-eval -list

# 免 API Key 脚本化冒烟评测（快速验证评测闭环与报告生成）
./bin/opspi-eval -mode ab -sidecar-mode pi-scripted -cases slow_sql,code_500,noisy_log_oom,red_herring_deploy

# 使用 .env 中的真实 LLM 跑 A/B 对比评测（默认输出 eval-report.md 与 eval-report.json）
set -a && source .env && set +a && ./bin/opspi-eval -mode ab -sidecar-mode pi -limit 5

# 按类别筛选或跑满 20 题完整评测
set -a && source .env && set +a && ./bin/opspi-eval -mode ab -sidecar-mode pi -out-md eval-full.md -out-json eval-full.json
```

### 6. 通过 API 体验全链路排障、审批自愈与审计
```bash
# 查看靶场支持的全部 20 类场景元数据
curl -s -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/lab/scenarios

# 异步提交排障任务（202 Accepted，活跃态同指纹自动幂等去重；可传 fork_join/harness_enabled 按次覆盖）
curl -s -X POST http://127.0.0.1:8090/api/v1/incidents \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: team-a' \
  -d '{"alert_fingerprint":"order:slow_sql","alert_name":"CheckoutHighLatency","service":"gateway","severity":"P1","summary":"POST /api/checkout P99 > 1.5s"}'

# 订阅 SSE 事件流（观察 triage -> fork_started -> 多分支并发排查 -> fork_joined 剪枝 -> approval_required）
curl -N -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/events

# 审批通过（联动靶场服务 reset 实现真实自愈）
curl -s -X POST http://127.0.0.1:8090/api/v1/approvals/<APPROVAL_ID>/decision \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: team-a' \
  -d '{"decision":"approve","reviewer":"sre-alice","reason":"confirmed slow sql"}'

# 查看分叉与剪枝后的 Session Tree
curl -s -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/tree

# 审计超阈值自动卸载的大日志原始 Artifact
curl -s -H 'X-Tenant-ID: team-a' http://127.0.0.1:8090/api/v1/incidents/<INCIDENT_ID>/artifacts/<ARTIFACT_ID>
```

---

## 常用环境变量参考

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `OPSPI_SIDECAR_MODE` | `mock` | Sidecar 引擎模式：`pi`（真实 LLM）/ `pi-scripted`（零 Key 脚本化 Pi SDK）/ `mock` |
| `OPSPI_HARNESS_ENABLED` | `true` | 是否启用 4 个垂直 Pi Harness 护栏扩展；设 `false` 用于 Vanilla Pi 基线对照 |
| `OPSPI_FORK_JOIN_ENABLED` | `true` | 是否启用 Speculative Fork-Join 并行排查；设 `false` 切为单分支串行基线 |
| `LLM_PROVIDER` / `LLM_MODEL` / `LLM_API_KEY` / `LLM_BASE_URL` | - | `OPSPI_SIDECAR_MODE=pi` 时的真实 LLM 配置（推荐放入 `.env`） |
| `OPSPI_OTEL_EXPORTER` | `none` | OpenTelemetry 追踪导出器：`none`（零开销关闭）/ `stdout` / `otlp` |
| `OPSPI_OTEL_ENDPOINT` | - | `otlp` 模式下的 OTLP/HTTP Collector 或 Jaeger 地址（如 `127.0.0.1:4318`） |
| `OPSPI_RECOVERY_POLICY` | `terminate` | 重启恢复只读阶段中断任务策略：`terminate`（立即收口解锁指纹）/ `requeue`（安全续跑） |
| `OPSPI_PG_DSN` / `OPSPI_REDIS_ADDR` | 空（内存降级） | 可选 PostgreSQL 与 Redis 生产存储/事件总线地址 |
