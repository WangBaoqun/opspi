import readline from "node:readline";
import { createStageMetricsTracker } from "./metrics.mjs";

/**
 * OpsPi NDJSON-RPC 2.0 Sidecar Bridge (Three-Mode Engine).
 *
 * Modes (via `params.sidecar_mode` or `OPSPI_SIDECAR_MODE`):
 * - "mock" (default): zero-dependency fast mock supporting triage / investigate_branch / merge / full
 * - "pi-scripted": real official `@earendil-works/pi-coding-agent@1.10.0` AgentSession with deterministic fauxProvider
 * - "pi": real official `@earendil-works/pi-coding-agent@1.10.0` AgentSession with live LLM provider
 */

const pendingToolCalls = new Map();
const activeAborts = new Map();
let seq = 0;
let callCounter = 0;

function writeFrame(obj) {
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...obj }) + "\n");
}

function emitEvent(branch, type, extra = {}) {
  seq += 1;
  writeFrame({
    method: "event.emit",
    params: { seq, type, branch, ...extra },
  });
}

function execGatewayTool(incidentId, branch, tool, risk, args, signal, metricsTracker = null) {
  if (signal?.aborted) {
    return Promise.reject(new Error("aborted before tool call"));
  }
  metricsTracker?.recordToolCall();
  const id = `tc-${++callCounter}`;
  emitEvent(branch, "tool_call", { payload: { id, tool, risk, args } });

  return new Promise((resolve, reject) => {
    const onAbort = () => {
      pendingToolCalls.delete(id);
      reject(new Error("tool call aborted by Go control plane"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    pendingToolCalls.set(id, {
      resolve: (res) => {
        signal?.removeEventListener("abort", onAbort);
        emitEvent(branch, "tool_result", { payload: { id, tool, result: res } });
        resolve(res);
      },
      reject: (err) => {
        signal?.removeEventListener("abort", onAbort);
        emitEvent(branch, "tool_result", { payload: { id, tool, error: err.message } });
        reject(err);
      },
    });

    writeFrame({
      id,
      method: "gateway.exec_tool",
      params: { incident_id: incidentId, tool, risk, args },
    });
  });
}

async function sleep(ms, signal) {
  if (signal?.aborted) throw new Error("aborted");
  return new Promise((resolve, reject) => {
    const t = setTimeout(resolve, ms);
    signal?.addEventListener(
      "abort",
      () => {
        clearTimeout(t);
        reject(new Error("aborted"));
      },
      { once: true },
    );
  });
}

async function runMockStage(params, signal) {
  const {
    incident_id: incidentId,
    branch = "main",
    stage = "",
    service = "gateway",
    alert_name: alertName = "UnnamedAlert",
    hypothesis = null,
    branch_findings: branchFindings = [],
  } = params;

  const metricsTracker = createStageMetricsTracker({
    stage: stage || "full",
    branch,
    startMs: Date.now(),
  });
  const execTool = (incId, br, tool, risk, args, sig) =>
    execGatewayTool(incId, br, tool, risk, args, sig, metricsTracker);
  let runStatus = "completed";
  let finalMetrics = null;
  const finalizeOnce = () => {
    if (!finalMetrics) {
      finalMetrics = metricsTracker.finalize({ status: runStatus });
    }
    return finalMetrics;
  };

  try {
    if (stage === "triage") {
      emitEvent(branch, "phase_change", { phase: "triage", delta: `开始定界告警 ${alertName} (target=${service})` });
      await execTool(incidentId, branch, "query_metrics", "read_only", { service }, signal);
      await execTool(incidentId, branch, "query_metrics", "read_only", { service: "order" }, signal);
      return {
        summary: `Triaged ${alertName}, generated 2 parallel hypotheses.`,
        hypotheses: [
          {
            branch_name: "hyp-order-db",
            hypothesis: "Order service slow SQL, nil panic, or DB pool exhaustion",
            target_service: "order",
          },
          {
            branch_name: "hyp-inventory-redis",
            hypothesis: "Downstream inventory service Redis timeout",
            target_service: "inventory",
          },
        ],
        metrics: finalizeOnce(),
      };
    }

    if (stage === "investigate_branch") {
      const targetSvc = hypothesis?.target_service || "order";
      emitEvent(branch, "phase_change", {
        phase: "investigate",
        delta: `分支 ${branch} 开始排查假设：${hypothesis?.hypothesis || targetSvc}`,
      });
      emitEvent(branch, "text_delta", { phase: "investigate", delta: `正在拉取 ${targetSvc} 日志与最近提交...` });
      const logs = await execTool(incidentId, branch, "query_logs", "read_only", { service: targetSvc }, signal);
      const commits = await execTool(incidentId, branch, "git_recent_commits", "read_only", {}, signal);

      const artifactIds = [];
      if (logs && typeof logs === "object" && logs.offloaded && logs.artifact_id) {
        artifactIds.push(logs.artifact_id);
        await execTool(
          incidentId,
          branch,
          "read_artifact",
          "read_only",
          { artifact_id: logs.artifact_id, offset: 0, limit: 256 },
          signal,
        );
      }

      await sleep(60, signal);
      const confirmed = targetSvc === "order" || branch.includes("order");
      return {
        branch_name: branch,
        hypothesis: hypothesis?.hypothesis || "",
        target_service: targetSvc,
        confirmed,
        confidence: confirmed ? 0.92 : 0.15,
        summary: confirmed
          ? "Confirmed root cause in order service logs / recent deploy."
          : "Inventory service healthy; hypothesis disproved.",
        evidence: confirmed ? ["order_logs", JSON.stringify(commits).slice(0, 80)] : ["inventory_healthy"],
        artifact_ids: artifactIds,
        metrics: finalizeOnce(),
      };
    }

    if (stage === "merge") {
      emitEvent(branch, "phase_change", { phase: "verify", delta: "汇总并行分支证据并评估高危处置动作" });
      emitEvent(branch, "text_delta", { phase: "verify", delta: "准备申请高危写操作 k8s_rollback，等待人工审批..." });

      const confirmed = branchFindings.find((f) => f.confirmed) || branchFindings[0];
      const targetSvc = confirmed?.target_service || "order";

      let remediationStatus = "skipped";
      let remediationDetail = null;
      try {
        const res = await execTool(
          incidentId,
          branch,
          "k8s_rollback",
          "write_high_risk",
          { deployment: targetSvc, revision: 12 },
          signal,
        );
        remediationDetail = res;
        if (res && res.status === "rejected_by_human") {
          remediationStatus = `rejected_by_human: ${res.reason || "no reason"}`;
          emitEvent(branch, "text_delta", {
            phase: "remediate",
            delta: `人工拒绝了回滚操作（原因：${res.reason || "未提供"}），已切换为仅输出只读排查建议。`,
          });
        } else {
          remediationStatus = "executed";
          emitEvent(branch, "text_delta", {
            phase: "remediate",
            delta: "人工审批通过，k8s_rollback 已执行完成。",
          });
        }
      } catch (err) {
        remediationStatus = `blocked_by_gateway: ${err.message}`;
      }

      const report = {
        incident_id: incidentId,
        branch,
        alert_name: alertName,
        engine: "mock",
        suspected_service: targetSvc,
        remediation_status: remediationStatus,
        remediation_detail: remediationDetail,
        branch_findings: branchFindings,
        conclusion: "Fork-Join 并行排查 + 剪枝 + 人工审批闭环验证成功。",
        metrics: finalizeOnce(),
      };
      emitEvent(branch, "final_report", { payload: report });
      return report;
    }

    // Legacy single-pass mode (used when stage is empty, e.g. Week 1 sidecar unit tests)
    emitEvent(branch, "phase_change", { phase: "triage", delta: `开始定界告警 ${alertName} (target=${service})` });
    const gwMetrics = await execTool(incidentId, branch, "query_metrics", "read_only", { service }, signal);
    const orderMetrics = await execTool(incidentId, branch, "query_metrics", "read_only", { service: "order" }, signal);

    emitEvent(branch, "phase_change", { phase: "investigate", delta: "定界完成，进入日志与近期发布排查阶段" });
    const orderLogs = await execTool(incidentId, branch, "query_logs", "read_only", { service: "order" }, signal);
    const commits = await execTool(incidentId, branch, "git_recent_commits", "read_only", {}, signal);

    await sleep(120, signal);

    emitEvent(branch, "phase_change", { phase: "verify", delta: "交叉验证证据并评估处置动作" });
    let remediationStatus = "skipped";
    try {
      await execTool(incidentId, branch, "k8s_rollback", "write_high_risk", { deployment: "order", revision: 12 }, signal);
      remediationStatus = "executed";
    } catch (err) {
      remediationStatus = `blocked_by_gateway: ${err.message}`;
    }

    const report = {
      incident_id: incidentId,
      branch,
      alert_name: alertName,
      suspected_service: "order",
      remediation_status: remediationStatus,
      evidence: { gwMetrics, orderMetrics, orderLogs, commits },
      conclusion: "Single-pass verification complete.",
      metrics: finalizeOnce(),
    };
    emitEvent(branch, "final_report", { payload: report });
    return report;
  } catch (err) {
    runStatus = signal?.aborted ? "cancelled" : "failed";
    throw err;
  } finally {
    emitEvent(branch, "stage_metrics", {
      phase: stage === "investigate_branch" ? "investigate" : stage === "merge" ? "verify" : "triage",
      payload: finalizeOnce(),
    });
  }
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

rl.on("line", async (line) => {
  if (!line.trim()) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }

  // Handle response from Go for our reverse `gateway.exec_tool` call
  if (!msg.method && msg.id && pendingToolCalls.has(msg.id)) {
    const waiter = pendingToolCalls.get(msg.id);
    pendingToolCalls.delete(msg.id);
    if (msg.error) {
      waiter.reject(new Error(msg.error.message || "gateway error"));
    } else {
      waiter.resolve(msg.result);
    }
    return;
  }

  // Handle graceful abort signal from Go context cancellation
  if (msg.method === "session.abort") {
    const id = msg.params?.incident_id;
    const ctrl = activeAborts.get(id);
    if (ctrl) {
      ctrl.abort(msg.params?.reason || "aborted");
    }
    return;
  }

  // Handle `session.run` request from Go
  if (msg.method === "session.run" && msg.id) {
    const params = msg.params || {};
    const incidentId = params.incident_id || "unknown";
    const mode = params.sidecar_mode || process.env.OPSPI_SIDECAR_MODE || "mock";
    const ctrl = new AbortController();
    activeAborts.set(incidentId, ctrl);
    try {
      let result;
      if (mode === "pi" || mode === "pi-scripted") {
        const { runWithPiSDK } = await import("./pi-runner.mjs");
        result = await runWithPiSDK({ mode, params, signal: ctrl.signal, emitEvent, execGatewayTool });
        if (params.stage === "merge" || !params.stage || params.stage === "single") {
          emitEvent(params.branch || "main", "final_report", { payload: result });
        }
      } else {
        result = await runMockStage(params, ctrl.signal);
      }
      writeFrame({ id: msg.id, result });
    } catch (err) {
      writeFrame({
        id: msg.id,
        error: { code: -32001, message: err instanceof Error ? err.message : String(err) },
      });
    } finally {
      activeAborts.delete(incidentId);
    }
  }
});
