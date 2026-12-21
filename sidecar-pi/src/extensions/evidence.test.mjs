import assert from "node:assert/strict";
import test from "node:test";
import {
  createAgentSession,
  ModelRuntime,
  SessionManager,
  SettingsManager,
} from "@earendil-works/pi-coding-agent";
import {
  fauxAssistantMessage,
  fauxProvider,
  fauxToolCall,
  InMemoryCredentialStore,
} from "@earendil-works/pi-ai";
import { Type } from "typebox";
import { runWithPiSDK } from "../pi-runner.mjs";
import {
  BLACKBOARD_MARKER,
  createEvidenceBlackboardExtension,
} from "./evidence-blackboard.mjs";
import { createEvidenceVerifierExtension } from "./evidence-verifier.mjs";
import { createHarnessContext, createHarnessResourceLoader } from "./index.mjs";

function makeEventRecorder() {
  const events = [];
  const emitEvent = (branch, type, extra = {}) => {
    events.push({ branch, type, ...extra });
  };
  return { events, emitEvent };
}

test("evidence-blackboard pins observations, truncates oversized non-offloaded results, and guards compaction", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const harnessCtx = createHarnessContext({
    incidentId: "inc-bb-1",
    branch: "hyp-order-db",
    stage: "investigate_branch",
    phase: "investigate",
    emitEvent,
  });

  const handlers = {};
  const fakePi = {
    on(eventName, fn) {
      handlers[eventName] = fn;
    },
  };
  createEvidenceBlackboardExtension(harnessCtx, { maxInlineBytes: 1024 })(fakePi);

  // 1. Oversized non-offloaded query_logs output should be truncated with pinned anomaly highlights.
  const noisyLogs = [];
  for (let i = 0; i < 40; i++) {
    noisyLogs.push(`2026-12-21T12:00:00Z [INFO] [order] routine heartbeat ok req-${i}`);
  }
  noisyLogs.push("2026-12-21T12:01:00Z [WARN] [order] SLOW_SQL duration_ms=1840 SELECT * FROM orders");
  const bigPayload = { service: "order", status_code: 200, avg_latency_ms: 1840, logs: noisyLogs };
  const bigText = JSON.stringify(bigPayload);
  assert.ok(Buffer.byteLength(bigText, "utf8") > 1024);

  const truncRes = await handlers.tool_result({
    toolName: "query_logs",
    input: { service: "order" },
    content: [{ type: "text", text: bigText }],
    details: bigPayload,
    isError: false,
  });
  assert.ok(truncRes?.content?.[0]?.text, "oversized non-offloaded result must be truncated");
  assert.ok(Buffer.byteLength(truncRes.content[0].text, "utf8") <= 1024, "truncated output must fit within maxInlineBytes");
  assert.equal(truncRes.details.truncated, true);
  assert.ok(
    harnessCtx.state.evidence.anomalies.some((a) => a.includes("SLOW_SQL")),
    "anomaly highlight must be pinned BEFORE truncation",
  );
  assert.ok(
    events.some((e) => e.type === "harness_guard" && e.payload?.action === "truncate_result"),
    "expected truncate_result guard event",
  );

  // 2. Already-offloaded result from Go Gateway should NOT be double-truncated, while artifact_id is pinned.
  const offloadedPayload = {
    offloaded: true,
    artifact_id: "art-order-42",
    tool: "query_logs",
    original_bytes: 9000,
    anomaly_highlights: ["WARN SLOW_SQL idx_user_status missing"],
    preview: "x".repeat(1200),
  };
  const offloadedRes = await handlers.tool_result({
    toolName: "query_logs",
    input: { service: "order" },
    content: [{ type: "text", text: JSON.stringify(offloadedPayload) }],
    details: offloadedPayload,
    isError: false,
  });
  assert.equal(offloadedRes, undefined, "already-offloaded result must not be re-truncated");
  assert.equal(harnessCtx.state.evidence.artifactIds.has("art-order-42"), true);

  // 3. Pin commits from git_recent_commits.
  const commitsPayload = {
    available: true,
    recent_deploys: [
      { commit: "a1b2c3d", service: "order", revision: 13, message: "drop idx_user_status" },
    ],
  };
  await handlers.tool_result({
    toolName: "git_recent_commits",
    input: {},
    content: [{ type: "text", text: JSON.stringify(commitsPayload) }],
    details: commitsPayload,
    isError: false,
  });
  assert.equal(harnessCtx.state.evidence.commits.has("a1b2c3d"), true);

  // 4. session_before_compact with empty previousSummary must return safe fallback preserving Blackboard.
  const compactRes = await handlers.session_before_compact({
    reason: "threshold",
    preparation: {
      firstKeptEntryId: "entry-keep-1",
      messagesToSummarize: [{ role: "user", content: "old noisy prompt" }],
      tokensBefore: 12000,
      previousSummary: "   ",
    },
    branchEntries: [],
  });
  assert.ok(compactRes?.compaction?.summary, "expected fallback compaction summary");
  assert.equal(compactRes.compaction.firstKeptEntryId, "entry-keep-1");
  assert.match(compactRes.compaction.summary, /\[Evidence Blackboard\]/);
  assert.match(compactRes.compaction.summary, /art-order-42/);
  assert.match(compactRes.compaction.summary, /a1b2c3d/);
  assert.match(compactRes.compaction.summary, /SLOW_SQL/);
  assert.ok(
    events.some((e) => e.type === "harness_guard" && e.payload?.action === "compact_fallback"),
    "expected compact_fallback guard event",
  );

  // 5. context hook repairs an empty compactionSummary message.
  const ctxRes = await handlers.context({
    messages: [
      { role: "compactionSummary", summary: "", tokensBefore: 5000, timestamp: Date.now() },
      { role: "user", content: [{ type: "text", text: "Continue investigation" }], timestamp: Date.now() },
    ],
  });
  assert.ok(ctxRes?.messages?.[0]?.summary.includes(BLACKBOARD_MARKER));
  assert.match(ctxRes.messages[0].summary, /art-order-42/);
  assert.ok(
    events.some((e) => e.type === "harness_guard" && e.payload?.action === "context_repair"),
    "expected context_repair guard event",
  );
});

test("evidence-blackboard integrates with real Pi AgentSession compaction", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const harnessCtx = createHarnessContext({
    incidentId: "inc-real-compact",
    branch: "hyp-order-db",
    stage: "investigate_branch",
    phase: "investigate",
    emitEvent,
  });

  const faux = fauxProvider({
    provider: "faux-compact",
    models: [{ id: "compact-1", contextWindow: 8000, maxTokens: 1024 }],
  });
  faux.setResponses([
    fauxAssistantMessage([fauxToolCall("query_logs", { service: "order" })]),
    fauxAssistantMessage([fauxToolCall("git_recent_commits", {})]),
    fauxAssistantMessage("Collected logs and deploy history."),
  ]);

  const runtime = await ModelRuntime.create({
    credentials: new InMemoryCredentialStore(),
    modelsPath: null,
    refreshOnCreate: false,
  });
  runtime.registerNativeProvider(faux.provider);

  const settingsManager = SettingsManager.inMemory({
    compaction: { enabled: true, reserveTokens: 512, keepRecentTokens: 10 },
  });
  const resourceLoader = await createHarnessResourceLoader({
    cwd: process.cwd(),
    agentDir: process.cwd(),
    settingsManager,
    harnessCtx,
    enabled: true,
    options: { evidenceBlackboard: { maxInlineBytes: 900 } },
  });

  const customTools = [
    {
      name: "query_logs",
      label: "Query Logs",
      description: "Query logs",
      parameters: Type.Object({ service: Type.String() }),
      async execute() {
        const res = {
          offloaded: true,
          artifact_id: "art-compact-99",
          anomaly_highlights: ["ERROR SLOW_SQL order query 1920ms"],
          preview: "routine ".repeat(80),
        };
        return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
      },
    },
    {
      name: "git_recent_commits",
      label: "Git Commits",
      description: "List commits",
      parameters: Type.Object({}),
      async execute() {
        const res = {
          recent_deploys: [
            { commit: "a1b2c3d", service: "order", revision: 13, message: "drop composite index" },
          ],
        };
        return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
      },
    },
  ];

  const { session } = await createAgentSession({
    modelRuntime: runtime,
    model: faux.getModel(),
    noTools: "builtin",
    resourceLoader,
    sessionManager: SessionManager.inMemory(),
    settingsManager,
    customTools,
  });

  try {
    await session.prompt("Investigate order latency and gather logs + commits.");
    const compacted = await session.compact("Preserve critical SRE evidence");
    assert.ok(compacted.summary.includes(BLACKBOARD_MARKER), "compaction summary must include Evidence Blackboard");
    assert.match(compacted.summary, /art-compact-99/);
    assert.match(compacted.summary, /a1b2c3d/);
    assert.match(compacted.summary, /SLOW_SQL/);
    assert.ok(
      events.some((e) => e.type === "harness_guard" && e.payload?.guard === "evidence-blackboard"),
      "expected evidence-blackboard guard event during real compaction",
    );
  } finally {
    session.dispose();
  }
});

test("evidence-verifier rejects fabricated evidence in submit_branch_finding and verifies after retry", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const execGatewayTool = async (_inc, _br, tool) => {
    if (tool === "query_logs") {
      return {
        offloaded: true,
        artifact_id: "art-order-77",
        anomaly_highlights: ["WARN SLOW_SQL duration=1840ms"],
        preview: "order logs preview",
      };
    }
    if (tool === "read_artifact") {
      return {
        artifact_id: "art-order-77",
        chunk: "WARN SLOW_SQL duration=1840ms",
        total_bytes: 30,
      };
    }
    if (tool === "git_recent_commits") {
      return {
        available: true,
        recent_deploys: [
          { commit: "a1b2c3d", service: "order", revision: 13, message: "drop index" },
        ],
      };
    }
    return { status: "ok" };
  };

  const finding = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-ev-retry",
      branch: "hyp-order-db",
      stage: "investigate_branch",
      phase: "investigate",
      service: "gateway",
      alert_name: "FabricatedEvidenceTest",
      harness_enabled: true,
      script_scenario: "fabricated-evidence",
      hypothesis: {
        branch_name: "hyp-order-db",
        hypothesis: "Order slow SQL",
        target_service: "order",
      },
    },
    emitEvent,
    execGatewayTool,
  });

  const rejectedEv = events.find((e) => e.type === "evidence_rejected");
  assert.ok(rejectedEv, "expected evidence_rejected event for fabricated commit/metric");
  assert.match(rejectedEv.payload.reason, /dead999/);
  assert.match(rejectedEv.payload.reason, /9999/);
  assert.match(rejectedEv.payload.reason, /a1b2c3d/);

  const verifiedEv = events.find((e) => e.type === "evidence_verified");
  assert.ok(verifiedEv, "expected evidence_verified event after retry");
  assert.equal(verifiedEv.payload.status, "verified_after_retry");

  assert.equal(finding.evidence_verification?.status, "verified_after_retry");
  assert.equal(finding.evidence_verification?.retries, 1);
  assert.deepEqual(finding.evidence_verification?.unverified_items, []);
});

test("evidence-verifier enforces maxRetries and settles marked unverified", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const harnessCtx = createHarnessContext({
    incidentId: "inc-ev-cap",
    branch: "hyp-order-db",
    stage: "investigate_branch",
    phase: "investigate",
    emitEvent,
  });

  const handlers = {};
  const fakePi = {
    on(eventName, fn) {
      handlers[eventName] = fn;
    },
  };
  createEvidenceVerifierExtension(harnessCtx, { maxRetries: 2 })(fakePi);

  // Attempt 1 -> rejected
  const r1 = await handlers.tool_call({
    toolName: "submit_branch_finding",
    input: { evidence: ["recent_commit_bad0001"] },
  });
  assert.equal(r1.block, true);

  // Attempt 2 -> rejected
  const r2 = await handlers.tool_call({
    toolName: "submit_branch_finding",
    input: { evidence: ["recent_commit_bad0002"] },
  });
  assert.equal(r2.block, true);

  // Attempt 3 -> allowed, marked unverified
  const r3 = await handlers.tool_call({
    toolName: "submit_branch_finding",
    input: { evidence: ["recent_commit_bad0003"] },
  });
  assert.equal(r3, undefined, "3rd attempt should be allowed after retry budget exhaustion");
  assert.equal(harnessCtx.state.verifier.status, "unverified");
  assert.equal(harnessCtx.state.verifier.retries, 2);
  assert.deepEqual(harnessCtx.state.verifier.unverifiedItems, ["recent_commit_bad0003"]);

  assert.equal(events.filter((e) => e.type === "evidence_rejected").length, 2);
  assert.equal(events.filter((e) => e.type === "evidence_verified").length, 1);
});

test("evidence-verifier in merge stage validates against branch_findings and handles retry", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const execGatewayTool = async (_inc, _br, tool) => ({ status: "executed", tool });

  const report = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-merge-ev",
      branch: "main",
      stage: "merge",
      phase: "verify",
      service: "gateway",
      alert_name: "MergeVerifyAlert",
      harness_enabled: true,
      script_scenario: "fabricated-report",
      branch_findings: [
        {
          branch_name: "hyp-order-db",
          target_service: "order",
          confirmed: true,
          confidence: 0.94,
          summary: "Confirmed order slow SQL via offloaded artifact",
          evidence: ["artifact:art-real-123", "recent_commit_a1b2c3d"],
          artifact_ids: ["art-real-123"],
        },
      ],
    },
    emitEvent,
    execGatewayTool,
  });

  assert.ok(events.some((e) => e.type === "evidence_rejected"), "expected fabricated report rejection");
  assert.equal(report.evidence_verification?.status, "verified_after_retry");
  assert.equal(report.evidence_verification?.retries, 1);
  assert.deepEqual(report.cited_evidence, ["artifact:art-real-123", "recent_commit_a1b2c3d"]);
});

test("harness_enabled=false skips evidence-verifier in baseline mode", async () => {
  const { events, emitEvent } = makeEventRecorder();
  const execGatewayTool = async (_inc, _br, tool) => {
    if (tool === "git_recent_commits") {
      return { recent_deploys: [{ commit: "a1b2c3d", service: "order", revision: 13 }] };
    }
    return { status: "ok" };
  };

  const finding = await runWithPiSDK({
    mode: "pi-scripted",
    params: {
      incident_id: "inc-ev-baseline",
      branch: "hyp-order-db",
      stage: "investigate_branch",
      phase: "investigate",
      service: "gateway",
      alert_name: "BaselineEvidenceAlert",
      harness_enabled: false,
      script_scenario: "fabricated-evidence",
      hypothesis: {
        branch_name: "hyp-order-db",
        hypothesis: "Order slow SQL",
        target_service: "order",
      },
    },
    emitEvent,
    execGatewayTool,
  });

  assert.deepEqual(finding.evidence, ["recent_commit_dead999", "avg_latency_ms=9999"]);
  assert.equal(finding.evidence_verification, undefined);
  assert.equal(
    events.some((e) => e.type === "evidence_rejected" || e.type === "evidence_verified"),
    false,
  );
});
