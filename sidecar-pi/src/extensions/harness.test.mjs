import assert from "node:assert/strict";
import test from "node:test";
import { runWithPiSDK } from "../pi-runner.mjs";
import { buildCallSignature } from "./doom-loop-guard.mjs";
import { createHarnessContext } from "./index.mjs";
import { createPhaseGateExtension } from "./phase-gate.mjs";

function makeEventRecorder() {
  const events = [];
  const emitEvent = (branch, type, extra = {}) => {
    events.push({ branch, type, ...extra });
  };
  return { events, emitEvent };
}

test("phase-gate blocks out-of-phase k8s_rollback in triage and allows recovery", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const gatewayCalls = [];
  const execGatewayTool = async (_inc, _br, tool, _risk, args) => {
    gatewayCalls.push({ tool, args });
    return { status: "ok", tool, args };
  };

  const result = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-pg-triage",
      branch: "main",
      stage: "triage",
      phase: "triage",
      service: "gateway",
      alert_name: "HighLatency",
      harness_enabled: true,
      script_scenario: "out-of-phase",
    },
    emitEvent,
    execGatewayTool,
  });

  // k8s_rollback must be blocked inside Pi before ever reaching Go Gateway.
  assert.equal(
    gatewayCalls.some((c) => c.tool === "k8s_rollback"),
    false,
    "out-of-phase k8s_rollback must never reach execGatewayTool",
  );
  assert.equal(result.hypotheses.length, 2, "triage should recover and submit 2 hypotheses");

  const guardEv = events.find((e) => e.type === "harness_guard" && e.payload?.guard === "phase-gate");
  assert.ok(guardEv, "expected harness_guard event from phase-gate");
  assert.equal(guardEv.payload.action, "block");
  assert.equal(guardEv.payload.tool, "k8s_rollback");
  assert.equal(guardEv.payload.phase, "triage");
  assert.match(guardEv.payload.reason, /query_metrics/);
});

test("phase-gate blocks calls when AbortSignal is already aborted and masks payload tool schemas", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const ctrl = new AbortController();
  ctrl.abort("control-plane cancel");

  const harnessCtx = createHarnessContext({
    incidentId: "inc-abort",
    branch: "main",
    stage: "triage",
    phase: "triage",
    signal: ctrl.signal,
    emitEvent,
  });

  const handlers = {};
  const fakePi = {
    on(eventName, fn) {
      handlers[eventName] = fn;
    },
  };
  createPhaseGateExtension(harnessCtx)(fakePi);

  // Verify dynamic tool masking in outbound provider payload.
  const payload = {
    tools: [
      { function: { name: "query_metrics" } },
      { function: { name: "k8s_rollback" } },
      { function: { name: "submit_triage_hypotheses" } },
    ],
  };
  handlers.before_provider_request({ payload });
  assert.deepEqual(
    payload.tools.map((t) => t.function.name),
    ["query_metrics", "submit_triage_hypotheses"],
  );

  // Verify pre-aborted AbortSignal blocks execution cleanly.
  const res = await handlers.tool_call({ toolName: "query_metrics", input: { service: "order" } });
  assert.equal(res.block, true);
  assert.equal(res.terminate, true);
  assert.equal(events[0].type, "harness_guard");
  assert.equal(events[0].payload.action, "abort_block");
});

test("doom-loop-guard canonicalizes arg order, steers at soft threshold, and circuit-breaks at hard threshold", async () => {
  assert.equal(
    buildCallSignature("query_metrics", { b: 2, a: 1 }),
    buildCallSignature("query_metrics", { a: 1, b: 2 }),
  );

  // Soft steering + recovery.
  {
    const { events, emitEvent } = makeEventRecorder();
    const gatewayCalls = [];
    const execGatewayTool = async (_inc, _br, tool, _risk, args) => {
      gatewayCalls.push({ tool, args });
      return { status: "ok", tool, args };
    };

    const result = await runWithPiSDK({
      mode: "pi-scripted",
      params: {
        incident_id: "inc-dl-steer",
        branch: "main",
        stage: "triage",
        phase: "triage",
        service: "gateway",
        alert_name: "LoopAlert",
        harness_enabled: true,
        script_scenario: "doom-loop",
      },
      emitEvent,
      execGatewayTool,
    });

    const orderMetricCalls = gatewayCalls.filter((c) => c.tool === "query_metrics" && c.args.service === "order");
    assert.equal(orderMetricCalls.length, 2, "3rd identical call should be blocked before reaching gateway");
    assert.equal(
      gatewayCalls.some((c) => c.tool === "check_service_health"),
      true,
      "agent should pivot to check_service_health after steering",
    );
    assert.equal(result.hypotheses.length, 2);

    const steerEv = events.find((e) => e.type === "harness_guard" && e.payload?.guard === "doom-loop-guard");
    assert.ok(steerEv, "expected doom-loop steering event");
    assert.equal(steerEv.payload.action, "steer");
  }

  // Hard circuit-break.
  {
    const { events, emitEvent } = makeEventRecorder();
    const gatewayCalls = [];
    const execGatewayTool = async (_inc, _br, tool, _risk, args) => {
      gatewayCalls.push({ tool, args });
      return { status: "ok", tool, args };
    };

    await runWithPiSDK({
      mode: "pi-scripted",
      params: {
        incident_id: "inc-dl-break",
        branch: "main",
        stage: "triage",
        phase: "triage",
        service: "gateway",
        alert_name: "HardLoopAlert",
        harness_enabled: true,
        script_scenario: "doom-loop-break",
      },
      emitEvent,
      execGatewayTool,
    });

    const orderMetricCalls = gatewayCalls.filter((c) => c.tool === "query_metrics" && c.args.service === "order");
    assert.equal(orderMetricCalls.length, 2, "only 2 identical calls should execute before steer + break");

    const breakEv = events.find((e) => e.type === "doom_loop_triggered");
    assert.ok(breakEv, "expected doom_loop_triggered circuit-break event");
    assert.equal(breakEv.payload.action, "circuit_break");
  }
});

test("harness_enabled=false runs vanilla baseline without blocking out-of-phase calls", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const gatewayCalls = [];
  const execGatewayTool = async (_inc, _br, tool, _risk, args) => {
    gatewayCalls.push({ tool, args });
    return { status: "baseline_executed", tool, args };
  };

  await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-baseline",
      branch: "main",
      stage: "triage",
      phase: "triage",
      service: "gateway",
      alert_name: "BaselineAlert",
      harness_enabled: false,
      script_scenario: "out-of-phase",
    },
    emitEvent,
    execGatewayTool,
  });

  assert.equal(
    gatewayCalls.some((c) => c.tool === "k8s_rollback"),
    true,
    "baseline mode should not block out-of-phase k8s_rollback via phase-gate",
  );
  assert.equal(
    events.some((e) => e.type === "harness_guard" || e.type === "doom_loop_triggered"),
    false,
    "baseline mode should emit zero harness guard events",
  );
});

test("merge stage transitions verify -> remediate cleanly for valid k8s_rollback", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const gatewayCalls = [];
  const execGatewayTool = async (_inc, _br, tool, _risk, args) => {
    gatewayCalls.push({ tool, args });
    return { status: "executed", tool, args };
  };

  const report = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-merge-ok",
      branch: "main",
      stage: "merge",
      phase: "verify",
      service: "gateway",
      alert_name: "MergeAlert",
      harness_enabled: true,
      branch_findings: [
        {
          branch_name: "hyp-order-db",
          target_service: "order",
          confirmed: true,
          confidence: 0.92,
          summary: "Confirmed order slow SQL",
          evidence: ["order_logs"],
        },
      ],
    },
    emitEvent,
    execGatewayTool,
  });

  assert.equal(gatewayCalls[0]?.tool, "k8s_rollback");
  assert.equal(report.remediation_status, "executed");
  assert.equal(report.harness_enabled, true);
  assert.equal(
    events.some((e) => e.type === "harness_guard"),
    false,
    "valid merge workflow should not trigger any guard blocks",
  );
  assert.equal(
    events.some((e) => e.type === "phase_change" && e.phase === "remediate"),
    true,
    "merge stage should transition verify -> remediate on k8s_rollback",
  );
});
