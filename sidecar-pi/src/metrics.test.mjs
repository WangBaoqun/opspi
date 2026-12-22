import test from "node:test";
import assert from "node:assert/strict";
import { createStageMetricsTracker, summarizeHarnessGuardEvents } from "./metrics.mjs";
import { runWithPiSDK } from "./pi-runner.mjs";

test("summarizeHarnessGuardEvents counts interventions and excludes benign verify pass", () => {
  const summary = summarizeHarnessGuardEvents([
    { type: "harness_guard", guard: "phase-gate", action: "block" },
    { type: "harness_guard", guard: "doom-loop-guard", action: "steer" },
    { type: "doom_loop_triggered", guard: "doom-loop-guard", action: "circuit_break" },
    { type: "evidence_rejected", guard: "evidence-verifier", action: "reject" },
    { type: "evidence_verified", guard: "evidence-verifier", action: "verify" }, // benign pass
    { type: "harness_guard", guard: "evidence-blackboard", action: "truncate_result" },
    { type: "harness_guard", guard: "evidence-blackboard", action: "compact_fallback" },
  ]);

  assert.equal(summary.phase_gate_blocks, 1);
  assert.equal(summary.doom_loop_count, 2);
  assert.equal(summary.doom_loop_breaks, 1);
  assert.equal(summary.evidence_rejections, 1);
  assert.equal(summary.truncated_results, 1);
  assert.equal(summary.compaction_guards, 1);
  assert.equal(summary.harness_guard_count, 6);
});

test("createStageMetricsTracker uses live message_end fallback when stats lag on abort", () => {
  const tracker = createStageMetricsTracker({ stage: "investigate_branch", branch: "hyp-order-db", startMs: 1000 });
  tracker.recordSessionEvent({
    type: "message_end",
    message: {
      role: "assistant",
      content: [{ type: "toolCall", name: "query_logs", arguments: { service: "order" } }],
      usage: { input: 120, output: 30, cacheRead: 40, cacheWrite: 10, totalTokens: 200 },
    },
  });

  const m = tracker.finalize({
    status: "cancelled",
    session: { getSessionStats: () => ({ assistantMessages: 0, toolCalls: 0, tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } }) },
    endMs: 1450,
  });

  assert.equal(m.stage, "investigate_branch");
  assert.equal(m.branch, "hyp-order-db");
  assert.equal(m.status, "cancelled");
  assert.equal(m.input_tokens, 120);
  assert.equal(m.output_tokens, 30);
  assert.equal(m.cache_read_tokens, 40);
  assert.equal(m.cache_write_tokens, 10);
  assert.equal(m.cache_tokens, 50);
  assert.equal(m.total_tokens, 200);
  assert.equal(m.llm_turns, 1);
  assert.equal(m.tool_calls, 1);
  assert.equal(m.duration_ms, 450);
});

test("runWithPiSDK emits stage_metrics and captures tokens, turns, tools, and harness counts", async () => {
  const events = [];
  const result = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-metrics-pg",
      branch: "main",
      stage: "triage",
      service: "gateway",
      alert_name: "MetricsTest",
      harness_enabled: true,
      script_scenario: "out-of-phase",
    },
    emitEvent: (branch, type, extra) => events.push({ branch, type, ...extra }),
    execGatewayTool: async (_inc, _br, tool) => ({ ok: true, tool, avg_latency_ms: 42 }),
  });

  const metricsEvents = events.filter((e) => e.type === "stage_metrics");
  assert.ok(metricsEvents.length >= 2, `expected live + final stage_metrics events, got ${metricsEvents.length}`);
  const liveEvents = metricsEvents.slice(0, -1);
  assert.ok(
    liveEvents.every((e) => e.payload?.status === "running"),
    "interim stage_metrics events should carry status=running",
  );
  const em = metricsEvents[metricsEvents.length - 1].payload;

  assert.ok(result.metrics, "stage result should carry metrics");
  assert.deepEqual(result.metrics, em, "event metrics and returned metrics must match");
  assert.equal(em.stage, "triage");
  assert.equal(em.branch, "main");
  assert.equal(em.status, "completed");
  assert.ok(em.total_tokens > 0, `expected total_tokens > 0, got ${em.total_tokens}`);
  assert.equal(em.total_tokens, em.input_tokens + em.output_tokens + em.cache_tokens);
  assert.ok(em.llm_turns >= 3, `expected >= 3 LLM turns, got ${em.llm_turns}`);
  assert.ok(em.tool_calls >= 3, `expected >= 3 tool calls, got ${em.tool_calls}`);
  assert.ok(em.duration_ms >= 0);
  assert.equal(em.phase_gate_blocks, 1);
  assert.ok(em.harness_guard_count >= 1);
});

test("runWithPiSDK tracks evidence rejections in investigate_branch", async () => {
  const events = [];
  const result = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-metrics-ev",
      branch: "hyp-order-db",
      stage: "investigate_branch",
      service: "gateway",
      alert_name: "EvidenceMetricsTest",
      harness_enabled: true,
      script_scenario: "fabricated-evidence",
      hypothesis: { branch_name: "hyp-order-db", hypothesis: "Order slow SQL", target_service: "order" },
    },
    emitEvent: (branch, type, extra) => events.push({ branch, type, ...extra }),
    execGatewayTool: async (_inc, _br, tool) => {
      if (tool === "git_recent_commits") {
        return { recent_deploys: [{ commit: "a1b2c3d", service: "order", revision: 12, message: "sql change" }] };
      }
      return { service: "order", logs: ["ERROR slow sql"] };
    },
  });

  assert.equal(result.metrics.evidence_rejections, 1);
  assert.ok(result.metrics.harness_guard_count >= 1);
  assert.ok(result.metrics.total_tokens > 0);
});
