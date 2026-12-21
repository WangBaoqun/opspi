# OpsPi — 基于 Go 控制面与 Pi Agent 引擎的微服务 AIOps 故障排查平台

> 面向后端 + Agent 方向的工程化实践项目：**Go 分布式控制面 + 无状态 Pi (TS) Sidecar + 垂直领域 Harness 改造**。
> 当前实时进度与跨会话交接清单见 [docs/PROGRESS.md](./PROGRESS.md)。

## 1. 项目定位与面试核心叙事

### 1.1 为什么做 AIOps 微服务故障排查？
- **真实高频痛点**：线上告警（P99 飙升、5xx 暴涨、DB 慢查询、Redis 异常、发布引入 Bug）只能告知“故障发生”，研发 On-call 仍需在 Prometheus、Loki/ELK、MySQL、Git Commit 之间手动串联取证，MTTR 高且强依赖资深经验。
- **非用 Agent 不可**：线上故障根因路径动态不可枚举，静态规则和固定 Workflow 无法覆盖长尾故障，必须依靠 Agent 的 **“假设 -> 调工具取证 -> 证伪/深挖 -> 交叉验证”** 动态探索闭环。

### 1.2 为什么采用「Go 控制面 + Pi (TS) Sidecar」异构架构？
- **Go 控制面（Control Plane）**：扛住后端工程壁垒——告警 Webhook 幂等去重、多租户限流、PostgreSQL Session Tree 持久化、Redis Stream + SSE 断线续传（`Last-Event-ID`）、`context.Context` 全链路级联取消、安全工具网关（凭据隔离/脱敏/审批状态机）、OpenTelemetry 可观测性。
- **Pi (TS) Sidecar（Execution Engine）**：保留官方 `@earendil-works/pi-coding-agent` + `pi-ai` 生态，天然具备代码阅读、Git Diff 分析、`pi-codemode` 沙箱与 MCP 扩展能力，同时实现**进程级故障隔离**。

---

## 2. 总体架构

```text
[告警 Webhook / Web UI / CLI]
          │  (HTTP / SSE + Last-Event-ID 断线重连)
          ▼
┌──────────────────────────────────────────────────────────┐
│                    Go 控制面 (Control Plane)              │
│  • 接入层：HTTP API + 租户限流 + 告警指纹幂等去重          │
│  • 调度层：任务队列 + Sidecar 进程池 + Fork-Join 协程调度  │
│  • 状态层：PostgreSQL (Session Tree) + Redis Stream       │
│  • 安全层：只读工具代理 + 日志 PII 脱敏 + 写操作审批状态机 │
│  • 观测层：OpenTelemetry (LLM/Tool 耗时、Token 成本统计)   │
└──────────────┬───────────────────────────▲───────────────┘
               │ NDJSON-RPC (stdio/Socket) │ 反向 Tool 回调 & 审批挂起
               ▼                           │
┌──────────────────────────────────────────────────────────┐
│            Pi Agent Sidecar (TS + Extension + Patch)     │
│  • 内核：@earendil-works/pi-coding-agent + pi-ai         │
│  • Patch：AbortSignal 穿透、中断幂等恢复、压缩预算自适应   │
│  • Extension：阶段工具掩码、大日志卸载、死循环熔断、证据校验│
│  • 工具集：Prometheus / Loki / MySQL(只读) / Git / K8s    │
└──────────────────────────────────────────────────────────┘
```

---

## 3. PostgreSQL 核心表结构规划（第 2 周落地）

完整 DDL 见 `migrations/001_init.sql`，包含 4 张核心表：
1. `incidents`：排障任务主表（`tenant_id` + `alert_fingerprint` 唯一索引防告警风暴重复触发、任务状态、当前排查阶段）。
2. `session_nodes`：会话树节点表（以 `parent_id` 邻接表替代 Pi 本地 JSONL，支持 `/fork` 分支排查与剪枝；`pinned_evidence` 标记证据黑板；`seq_no` 支撑 SSE 断线续传）。
3. `tool_approvals`：工具调用审计与人工审批状态机（`read_only` 自动放行，`write_high_risk` 挂起等待人工审批，支持级联取消）。
4. `tool_artifacts`：大结果卸载表（大日志/大监控结果落盘，仅将摘要与 `artifact_id` 注入上下文）。

---

## 4. Go <-> Pi 双向通信与取消协议（NDJSON-RPC 2.0）

- **Go -> Pi**：
  - `session.run`：下发 `incident_id`、当前阶段 `phase`、历史上下文 `history` 与预算 `budget`（`max_steps` / `timeout_ms`）。
  - `session.abort`：当 Go 侧 `context.Context` 取消或超时，立即通知 Pi 触发 `AbortController.abort()`。
- **Pi -> Go**：
  - `event.emit`：流式事件推送（`text_delta`、`tool_call`、`tool_result`、`phase_change`、`final_report`）。
  - `gateway.exec_tool`：反向 RPC 请求 Go 侧安全工具网关执行真实工具（Sidecar 本身不持有数据库/监控/K8s 凭据）。

---

## 5. Pi Harness 垂直改造清单

| 改造项 | 落地方式 | 状态 | 解决的 AIOps 痛点 |
| :--- | :--- | :--- | :--- |
| 阶段门控状态机 + 动态工具掩码 | Extension (`phase-gate.mjs`) | 已落地 | 强制 `Triage -> Investigate -> Verify -> Remediate`，运行时拦截越权写工具与已取消信号 |
| 证据黑板 + 压缩防丢失护栏 | Extension (`evidence-blackboard.mjs`) + Gateway Artifact 卸载 | 已落地 | >2KB 原始日志/指标落盘与截断保护；关键 `artifact_id`/日志/指标/提交钉选，Compaction 永不丢弃且兜底空摘要 |
| 死循环检测与熔断 | Extension (`doom-loop-guard.mjs`) | 已落地 | 滑动窗口拦截重复无效 Tool Call，软阈值注入纠偏提示、硬阈值安全熔断 |
| 终态证据溯源校验 | Extension (`evidence-verifier.mjs`) | 已落地 | 校验报告中的指标值/日志/Commit Hash/`artifact_id` 必须源于本轮观测账本，拦截编造引用并引导修正 |
| `AbortSignal` 穿透与取消 | Pi SDK 原生 `signal` + `phase-gate` 预检 | 已落地 | 人工审批挂起与工具执行期间支持 Go 控制面秒级级联取消 |
| 中断悬空 Tool Call 幂等恢复 | 控制面重启扫描恢复 | 待落地 (P2) | 进程重启后识别残留 `running`/`waiting_approval` 任务并按“只读可重试 / 写操作先查状态”安全续跑 |

---

## 6. 4 周分阶段开发排期

- **第 1 周（当前脚手架）**：
  - [x] 搭建 Monorepo 骨架与 `Makefile`
  - [x] 实现 Go <-> Pi 双向 NDJSON-RPC 桥接器 + `context.Context` 级联取消
  - [x] 实现 Go 安全工具网关原型（只读策略 + 日志脱敏 + 并发背压）
  - [x] 搭建 3 个 Go 微服务靶场（`gateway -> order -> inventory`）+ 5 类故障注入 CLI（支持纯本机运行与 Docker Compose）
- **第 2 周（Go 控制面生产化，已完成）**：
  - [x] 抽象 `Store` / `EventBus` 接口，双实现 PG (`pgx/v5`) + Redis (`go-redis/v9`) 与内存降级后端
  - [x] 升级 `migrations/001_init.sql` 为活跃态部分唯一索引，实现告警风暴幂等去重
  - [x] 提交与订阅解耦（`202` 异步调度 + SSE `Last-Event-ID` 断线续传 + 冷热分层 `session_nodes`）
  - [x] 实现人工审批挂起/唤醒状态机（Approve 联动靶场回滚自愈 / Reject 返理由给 Agent）与显式级联取消
  - [x] 实现多租户鉴权隔离（防越权）与租户级令牌桶限流（429）
- **第 3 周（官方 Pi SDK + Fork-Join + Artifact 卸载 + 4 大 Pi Harness 扩展 + 单页运维控制台，已完成）**：
  - [x] 无侵入接入官方 `@earendil-works/pi-coding-agent@1.10.0` + `@earendil-works/pi-ai@1.10.0`，支持 `OPSPI_SIDECAR_MODE=pi|pi-scripted|mock` 三模式与 `OPSPI_HARNESS_ENABLED` 基线开关
  - [x] Go 调度层实现 Speculative Fork-Join 并行假设排查（共享 `triage` 叶子 `parent_id` 分叉、独立超时预算、级联取消、证伪分支剪枝 `branch_status=pruned`）
  - [x] Go 控制面托管 `tool_artifacts`（Memory + PG）与 >2KB 自动卸载 + `read_artifact` 跨分支分片回读 + 审计 API
  - [x] 落地 4 个垂直 Pi Extension（`phase-gate` / `doom-loop-guard` / `evidence-blackboard` / `evidence-verifier`）并去除靶场 `active_fault` 透题漏洞、补齐多服务部署变更线索
  - [x] 内嵌零构建零 CDN 单页轻量 SRE 运维控制台（`//go:embed`，支持实时 SSE、Session Tree 分叉剪枝图、HITL 审批自愈、Artifact 审计抽屉与靶场快捷注入）
- **第 4 周（Token 计量 + 20 题评测集 + 可观测性，进行中 — 详见 [PROGRESS.md](./PROGRESS.md)）**：
  - [ ] 采集并落库全链路 Token / 步数 / 各阶段耗时指标（并在控制台展示）
  - [ ] 扩展故障靶场至 15~20 个真实后端故障场景（含级联故障、大噪音日志、假凶手发布等）
  - [ ] 编写 `eval/runner.go` 对比「原生单分支 Pi 基线」与「OpsPi 完整版」的命中率 / 幻觉率 / Token / MTTR
  - [ ] 接入 OpenTelemetry Tracing 与进程重启中断恢复，录制 2 分钟端到端 Demo 视频

---

## 7. 简历 STAR 亮点目标（开发验收对齐）

- **分布式控制面与异构调度（Go）**：Go 控制面 + 无状态 Pi (TS) Sidecar 解耦架构，NDJSON-RPC 双向托管，PostgreSQL 邻接表持久化 Session Tree，Redis Stream + SSE 断线续传，`context.Context` 全链路级联取消。
- **垂直 Agent Harness 内核改造（Extension + Patch）**：4 阶段 FSM 动态工具掩码、大日志卸载与证据黑板、滑动窗口死循环熔断、终态证据溯源校验；`pnpm patch` 补齐 `AbortSignal` 穿透与中断幂等恢复。
- **并行假设分叉与安全网关**：Go 协程池驱动的 Speculative Fork-Join 并行排查与剪枝；Go 统一工具安全网关实现凭据隔离、PII 脱敏、信号量并发背压与写操作人工审批状态机。
- **量化评测闭环**：自建 3 服务微服务靶场与 20 类故障注入评测集，量化对比根因命中率、Token 降本与 MTTR 缩短比例。
