# OpsPi 开发进度与跨会话交接文档

> **用途**：供新会话快速对齐项目当前真实状态、已落地入口与下一阶段待办（总体架构与设计背景见 [PLAN.md](./PLAN.md)）。  
> **同步基线**：`main` @ `6120a72`（2026-12-21）

---

## 1. 一键验证命令（接手前先确认基线全绿）

```bash
# Sidecar Harness 扩展与计量单测（15/15）
(cd sidecar-pi && npm test)

# Go 全量无缓存测试 + 静态检查 + 4 个二进制构建（含 opspi-eval）
go test -count=1 ./... && go vet ./... && make build

# 快速查看 20 类靶场场景与 20 题评测集
./bin/opspi-chaos -list && ./bin/opspi-eval -list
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
| **P1-1：全链路 Token/步数/耗时计量** | Sidecar 原生 `.mjs`（`AgentSession.getSessionStats()` + `message_end` 实时兜底）采集 `input`/`output`/`cache`/`total_tokens`、LLM 轮次、工具调用与 Harness 拦截统计；`Scheduler` 按 stage slot 幂等聚合落库（PG + Memory + `migrations/002_usage_metrics.sql`），兼容取消/失败场景；API 透传并在单页控制台渲染成本/耗时卡片与阶段条形图 | `sidecar-pi/src/metrics.mjs`、`internal/store/metrics.go`、`internal/scheduler/metrics.go`、`migrations/002_usage_metrics.sql`、`internal/web/index.html` | `be586ce` / `183107f` |
| **P1-2：20 类无透题复杂故障靶场** | 从 5 类扩充至 7 大类 20 类场景（基础 5、多跳级联 3、大噪音日志触发 >2KB Artifact 卸载 3、假凶手发布干扰 3、多分支并发异常 2、慢探测超时 2、间歇性抖动 2）；`lab/scenarios` 单一事实源复用；`reset`/切换清零脏状态、防透题红线全量校验、`opspi-chaos -list` 与 `GET /api/v1/lab/scenarios` 对齐、`git_recent_commits` 支持服务过滤 | `lab/scenarios/scenarios.go`、`lab/services/cmd/labd/main.go`、`lab/chaos/main.go`、`internal/gateway/gateway.go`、`internal/api/server.go`、`internal/web/index.html` | `fe8116e` / `7203c40` |
| **P1-3：单分支基线切换 & 自动化 A/B 评测闭环** | 新增 `OPSPI_FORK_JOIN_ENABLED`（默认 `true`）及请求级 `fork_join`/`harness_enabled` 覆盖，关闭后走 `runSingleBranch`（兼容计量与 OTel `incident.single` Span）；复用 `lab/scenarios` 构建 20 题无透题评测集；`eval/` 与 `cmd/eval/main.go`（`bin/opspi-eval`）支持 `baseline`/`opspi`/`ab` 与 `pi`/`pi-scripted`/`mock`，输出结构化 Markdown + JSON 对比报告（根因命中率、未溯源/幻觉率、Token、MTTR、护栏统计） | `internal/scheduler/scheduler.go`、`eval/dataset.go`、`eval/runner.go`、`eval/scorer.go`、`eval/report.go`、`cmd/eval/main.go`、`Makefile` | `a210bfb` / `6120a72` |
| **P2-1：OpenTelemetry 分布式追踪** | 可配置 `TracerProvider`（默认 `none` noop 零开销，支持 `stdout` / `otlp` 与优雅关闭）；`HTTPMiddleware` 提取 W3C `traceparent` 并保留 `http.Flusher`；`DetachContext` 跨 202 传播 `incident.run` → `triage`/`investigate` → 并发 `investigate.branch`（权威 `merged`/`pruned`/`cancelled` 状态）→ `merge` → `gateway.tool_call` → `hitl.approval_wait` 完整 Span 树与 `opspi.total_tokens` | `internal/telemetry/`、`cmd/server/main.go`、`internal/api/server.go`、`internal/scheduler/scheduler.go`、`internal/gateway/gateway.go` | `864f3e3` / `26a10a2` |
| **P2-2：控制面重启悬空状态幂等恢复** | Memory + PG 双实现新增跨租户 `ListActiveIncidents` 与 `ListPendingApprovals`；启动 `ListenAndServe` 前自动执行幂等 `Recover`：已审批写操作禁重放并标 `failed` 待核验、`waiting_approval`/未决/remediate/高危写 `tool_call` 原子过期并收口 `cancelled`、孤儿审批安全过期、只读阶段默认 `terminate` 解锁指纹（可选 `OPSPI_RECOVERY_POLICY=requeue` 单根连续 `seq_no` 续跑）；全量写入 `system_summary` 审计节点并发布控制面事件 | `internal/scheduler/recovery.go`、`internal/store/`、`cmd/server/main.go`、`internal/api/recovery_test.go` | `7c278c4` / `0110c4d` |

---

## 3. 尚未补充的内容（后续路线图）

### 后续收尾与数据回填

1. **真实 LLM `eval/` A/B 评测数据回填**
   - 代码与 20 题评测闭环已全部就绪（见 P1-3）；待配置真实 LLM API Key 后执行 `OPSPI_SIDECAR_MODE=pi ./bin/opspi-eval -mode ab` 并将真实对比数据回填到 `README.md` 与 `docs/PLAN.md`。
2. **Demo 与简历成果回填**（制作视频较贵，暂且不做）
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
