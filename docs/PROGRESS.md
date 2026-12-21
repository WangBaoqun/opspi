# OpsPi 开发进度与跨会话交接文档

> **用途**：供新会话快速对齐项目当前真实状态、已落地入口与下一阶段待办（总体架构与设计背景见 [PLAN.md](./PLAN.md)）。  
> **同步基线**：`main` @ `53b88a5`（2026-12-21）

---

## 1. 一键验证命令（接手前先确认基线全绿）

```bash
# Sidecar Harness 扩展单测（11/11）
(cd sidecar-pi && npm test)

# Go 全量无缓存测试 + 静态检查 + 3 个二进制构建
go test -count=1 ./... && go vet ./... && make build
```

本地快速体验：
```bash
# 终端 1：启动微服务靶场（gateway:8081 -> order:8082 -> inventory:8083）
make lab-up

# 终端 2：启动 Go 控制面（pi-scripted 零 Key 体验，或配 .env 跑真实 LLM）
OPSPI_SIDECAR_MODE=pi-scripted make run-server
# 打开单页运维控制台：http://127.0.0.1:8090/
```

---

## 2. 已落地能力与关键入口

| 阶段 / 模块 | 已完成能力 | 关键文件入口 | 参考 Commit |
| :--- | :--- | :--- | :--- |
| **Go 控制面与存储** | `Store`（PG + Memory）与 `EventBus`（Redis Stream + Memory）双实现；活跃态指纹幂等去重；多租户鉴权与令牌桶限流；202 异步调度 + SSE `Last-Event-ID` 续传；冷热分层 Session Tree；HITL 审批挂起/唤醒与级联取消 | `internal/store/`、`internal/eventbus/`、`internal/middleware/middleware.go`、`internal/scheduler/scheduler.go`、`internal/api/server.go` | `b140dea` |
| **安全工具网关 & Artifact 卸载** | 凭据隔离、PII/Secret 脱敏、信号量并发背压、>2KB 大日志自动卸载落盘、`read_artifact` 跨分支分片回读与审计 API、审批通过触发靶场 `reset` 自愈 | `internal/gateway/gateway.go` | `b140dea` |
| **官方 Pi SDK + Fork-Join** | 接入 `@earendil-works/pi-coding-agent@1.10.0` + `@earendil-works/pi-ai@1.10.0`（支持 `pi` / `pi-scripted` / `mock` 三模式）；Go 协程池驱动 `triage → 并行 investigate → merged/pruned 剪枝 → merge` | `internal/sidecar/`、`sidecar-pi/src/rpc-bridge.mjs`、`sidecar-pi/src/pi-runner.mjs` | `b140dea` |
| **P0-1：靶场去透题 & 真实线索** | 移除 `/healthz`、`/debug/metrics` 的 `active_fault` 与 `/debug/logs` 故障注入控制日志；`git_recent_commits` 升级为三服务多提交结构化变更记录（含正常干扰提交） | `lab/services/cmd/labd/main.go`、`lab/services/cmd/labd/main_test.go`、`internal/gateway/gateway.go`、`internal/gateway/gateway_test.go` | `357ac45` |
| **P0-2：Pi Harness 底座 + 前置护栏** | 通过官方 `DefaultResourceLoader` (`extensionFactories`) 接入零构建 `.mjs` 扩展链；新增 `OPSPI_HARNESS_ENABLED`（及 `RunParams.harness_enabled`）基线开关；落地 **Phase-Gate**（4 阶段 FSM 运行时拦截 + `before_provider_request` 动态工具掩码 + `AbortSignal` 预检）与 **Doom-Loop Guard**（滑动窗口去重/失败熔断）并透传 SSE & Session Tree | `sidecar-pi/src/extensions/index.mjs`、`phase-gate.mjs`、`doom-loop-guard.mjs`、`harness.test.mjs`、`internal/sidecar/harness_test.go`、`internal/api/harness_test.go` | `79754d9` |
| **P0-3：证据黑板 + 压缩保护 + 溯源校验** | 落地 **Evidence Blackboard & Compaction Guard**（`tool_result` 自动钉选 `artifact_id` / 异常日志 / 指标 / 提交、Sidecar 侧 >2KB 安全截断、`session_before_compact` / `session_compact_failed` / `context` 防丢失与空摘要兜底）与 **Evidence Verifier**（提交分支结论与终态报告前校验引用溯源、阻断编造引用并引导修正、`evidence_verification` 结构化落盘） | `sidecar-pi/src/extensions/evidence-blackboard.mjs`、`evidence-verifier.mjs`、`evidence.test.mjs` | `295f26a` |
| **单页轻量运维控制台** | 租户隔离 `GET /api/v1/incidents`（Memory + PG）、`GET /api/v1/lab/status`、`POST /api/v1/lab/fault`（脱敏回显 + 离线降级）、`/` & `/index.html` 免鉴权放行；Go `//go:embed` 零构建零 CDN 深色 SRE 单页控制台（靶场演练、任务列表、Fork-Join Session Tree 图、`Last-Event-ID` SSE 流、HITL 审批、证据校验卡片、Artifact 审计抽屉） | `internal/web/embed.go`、`internal/web/index.html`、`internal/web/web_test.go`、`internal/api/console_test.go`、`cmd/server/main.go` | `0bb6323` → `53b88a5` |

---

## 3. 尚未补充的内容（后续路线图）

### P1（最高优先级）：Token/耗时计量 + 场景扩充 + `eval/` 量化评测闭环

1. **Token / 步数 / 耗时全链路采集落库与展示**
   - `store.Incident.TotalTokens`（以及 `migrations/001_init.sql` 的 `total_tokens` 列）已预留，但尚未采集写入。
   - 需在 `sidecar-pi/src/pi-runner.mjs` 采集 Pi `AgentSession` 的 `input_tokens`、`output_tokens`、`cache_tokens`、LLM 调用轮次、工具调用次数与各阶段耗时，通过结果/事件回传给 Go `scheduler` 累加落库，并在单页控制台与评测报告中展示。
2. **故障靶场扩充（5 类 → 15~20 类真实复杂场景）**
   - 当前仅支持 5 类单点故障（`slow_sql`、`code_500`、`conn_pool`、`redis_timeout`、`bad_config`）。
   - 需扩充：**多跳级联故障、大噪音日志掩埋关键报错（触发 Artifact 卸载）、误导性近期发布（假凶手干扰）、多分支同时异常、慢工具/只读工具超时、间歇性错误/抖动**等场景，以充分拉开基线与 Harness/Fork-Join 的区分度。
3. **自动化 A/B 评测框架（`eval/`）**
   - 新增 `eval/runner.go` 与 15~20 题评测集，支持一键用同一真实 LLM 对比：
     - **基线组（Vanilla Pi）**：`OPSPI_HARNESS_ENABLED=false` + 单分支串行排查（需在调度器/参数中支持关闭 Fork-Join 以便对照）；
     - **实验组（OpsPi 完整版）**：Fork-Join 并行排查 + 4 个 Pi Harness 扩展 + Artifact 卸载。
   - 输出结构化对比指标表（Markdown / JSON）：**根因命中率、未溯源/幻觉率、平均 Token 消耗、平均排障耗时（MTTR）、拦截/纠偏统计**。

### P2：OpenTelemetry 可观测性与生产容错收尾

1. **OpenTelemetry Tracing**
   - 在 Go 控制面接入 OTel SDK，串联 HTTP 入口 → Scheduler（`triage` / 并行 `investigate_branch` / `merge`）→ Gateway 工具调用与 HITL 审批挂起 Span，支持 OTLP / Jaeger 导出，呈现 Fork-Join 并发瀑布图。
2. **进程重启中断恢复（悬空状态兜底）**
   - 服务重启时扫描 PG 中残留的 `running` / `waiting_approval` 任务及悬空审批/工具调用，按「只读可重试 / 写操作先查状态或标记安全终止」完成幂等恢复。
3. **Demo 与简历成果回填**
   - 基于单页控制台 + 真实 LLM + OTel 瀑布图录制 2 分钟端到端 Demo 视频，并将真实 `eval/` A/B 对比数据回填到 `README.md` 与 `docs/PLAN.md`。

### 可选加分项（按需，非阻塞）

- **PG + Redis 真实集成测试**：基于 `docker-compose` 补齐 `PGStore` 与 `RedisBus` 的自动化集成测试（当前默认单测覆盖内存后端）。
- **外部监控/数据源或 MCP 适配**：将工具网关扩展对接真实 Prometheus / MySQL（只读）或 MCP Server。

---

## 4. 新会话开发约定（踩坑与约束提醒）

- **提交规范**：所有 git commit message **统一使用中文**（Conventional Commits 前缀 + 中文描述，如 `feat(eval): 新增基线与 OpsPi 自动化对比评测框架`）。
- **靶场防透题红线**：`lab/services/cmd/labd/main.go` 的 `/healthz`、`/debug/metrics`、`/debug/logs` 严禁泄露注入故障名，新增场景也必须通过真实延迟/错误/日志线索暴露症状。
- **Sidecar 零构建约束**：`sidecar-pi/src/` 下使用 Node 原生可直接运行的 `.mjs`，不引入额外 TS 编译链路；变更后需确保 `(cd sidecar-pi && npm test)` 通过。
- **Web 控制台零依赖约束**：`internal/web/index.html` 保持单文件 `//go:embed`、零外部 CDN/字体、严格 XSS 转义，变更后 `go test ./internal/web/...` 会自动做 `node --check` 语法校验。
- **本地工作目录**：`.scratch/` 与 `bin/` 已在 `.gitignore` 中忽略，请勿提交临时工单或构建产物。
