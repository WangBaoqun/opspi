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
import {
  createHarnessContext,
  createHarnessResourceLoader,
  isHarnessEnabled,
} from "./extensions/index.mjs";
import { getVerificationSummary } from "./extensions/evidence-verifier.mjs";
import { createStageMetricsTracker } from "./metrics.mjs";

/**
 * Official `@earendil-works/pi-coding-agent@1.10.0` runner with pluggable OpsPi Harness extensions.
 * Supports:
 * - mode="pi": real LLM via ModelRuntime (LLM_PROVIDER, LLM_MODEL, LLM_API_KEY, optional LLM_BASE_URL)
 * - mode="pi-scripted": deterministic scripted fauxProvider driving the real official Pi AgentSession
 * - toggle: OPSPI_HARNESS_ENABLED (default true) or params.harness_enabled boolean override
 */
export async function runWithPiSDK({ mode, params, signal, emitEvent, execGatewayTool }) {
  const {
    incident_id: incidentId,
    branch = "main",
    stage = "",
    service = "gateway",
    alert_name: alertName = "UnnamedAlert",
    summary = "",
    hypothesis = null,
    branch_findings: branchFindings = [],
    script_scenario: scriptScenario = process.env.OPSPI_PI_SCRIPT_SCENARIO || "",
  } = params;

  const harnessEnabled = isHarnessEnabled(params);
  const harnessCtx = createHarnessContext({
    incidentId,
    branch,
    stage,
    phase: params.phase || "",
    signal,
    emitEvent,
    branchFindings,
    mode,
  });

  const captured = {
    triage: null,
    branchFinding: null,
    finalReport: null,
    artifactIds: [],
    remediationDetail: null,
    remediationStatus: "skipped",
  };

  // Build custom tools proxied to Go Gateway (Sidecar holds zero DB/K8s credentials).
  const customTools = buildStageTools({
    stage,
    incidentId,
    branch,
    execGatewayTool,
    captured,
    harnessCtx,
  });

  let runtime;
  let model;
  if (mode === "pi-scripted") {
    const faux = buildScriptedFauxProvider({
      stage,
      service,
      alertName,
      hypothesis,
      branchFindings,
      captured,
      scenario: scriptScenario,
    });
    runtime = await ModelRuntime.create({
      credentials: new InMemoryCredentialStore(),
      modelsPath: null,
      refreshOnCreate: false,
    });
    runtime.registerNativeProvider(faux.provider);
    model = faux.getModel();
  } else {
    const resolved = await createRealModelRuntime();
    runtime = resolved.runtime;
    model = resolved.model;
  }

  const settingsManager = SettingsManager.inMemory();
  const resourceLoader = await createHarnessResourceLoader({
    cwd: process.cwd(),
    agentDir: process.cwd(),
    settingsManager,
    harnessCtx,
    enabled: harnessEnabled,
  });

  const loadedExtensions = resourceLoader.getExtensions();
  if (loadedExtensions.errors?.length) {
    const msg = loadedExtensions.errors.map((e) => `${e.path}: ${e.error}`).join("; ");
    throw new Error(`failed to load OpsPi harness extensions: ${msg}`);
  }

  const { session } = await createAgentSession({
    modelRuntime: runtime,
    model,
    noTools: "builtin",
    resourceLoader,
    sessionManager: SessionManager.inMemory(),
    settingsManager,
    customTools,
  });

  const onAbort = () => {
    void session.abort();
  };
  signal?.addEventListener("abort", onAbort, { once: true });

  const metricsTracker = createStageMetricsTracker({
    stage: stage || "full",
    branch,
    startMs: Date.now(),
  });

  // Stream Pi AgentSession events back to Go Control Plane (Hot EventBus + Cold Session Tree).
  const unsubscribe = session.subscribe((ev) => {
    const turnRecorded = metricsTracker.recordSessionEvent(ev);
    if (turnRecorded) {
      emitEvent(branch, "stage_metrics", {
        phase: harnessCtx.getPhase(),
        payload: metricsTracker.snapshot({
          status: "running",
          session,
          harnessCtx,
        }),
      });
    }
    if (ev.type === "message_update" && ev.assistantMessageEvent?.type === "text_delta") {
      const delta = ev.assistantMessageEvent.delta || "";
      if (delta) {
        emitEvent(branch, "text_delta", { phase: harnessCtx.getPhase(), delta });
      }
    }
  });

  let runStatus = "completed";
  let finalMetrics = null;
  try {
    const prompt = buildStagePrompt({ stage, alertName, service, summary, hypothesis, branchFindings });
    emitEvent(branch, "phase_change", {
      phase: harnessCtx.getPhase(),
      delta: `[pi-sdk:${mode}] 开始执行阶段 stage=${stage || "full"} branch=${branch} harness=${harnessEnabled}`,
    });

    await session.prompt(prompt);

    if (signal?.aborted) {
      runStatus = "cancelled";
      throw new Error("aborted by Go control plane");
    }

    finalMetrics = metricsTracker.finalize({
      status: runStatus,
      session,
      harnessCtx,
    });
    const output = extractStageOutput({
      stage,
      incidentId,
      branch,
      alertName,
      hypothesis,
      captured,
      session,
      harnessEnabled,
      harnessCtx,
      metrics: finalMetrics,
    });
    return output;
  } catch (err) {
    runStatus = signal?.aborted ? "cancelled" : "failed";
    throw err;
  } finally {
    if (!finalMetrics) {
      finalMetrics = metricsTracker.finalize({
        status: runStatus,
        session,
        harnessCtx,
      });
    }
    emitEvent(branch, "stage_metrics", {
      phase: harnessCtx.getPhase(),
      payload: finalMetrics,
    });
    signal?.removeEventListener("abort", onAbort);
    unsubscribe();
    session.dispose();
  }
}

async function createRealModelRuntime() {
  const provider = process.env.LLM_PROVIDER || "openai";
  const modelId = process.env.LLM_MODEL || (provider === "deepseek" ? "deepseek-chat" : "gpt-4o-mini");
  const apiKey =
    process.env.LLM_API_KEY ||
    process.env.OPENAI_API_KEY ||
    process.env.DEEPSEEK_API_KEY ||
    process.env.ANTHROPIC_API_KEY ||
    process.env.GEMINI_API_KEY;

  if (!apiKey) {
    throw new Error("OPSPI_SIDECAR_MODE=pi requires LLM_API_KEY (or provider API key env var)");
  }

  const runtime = await ModelRuntime.create({
    credentials: new InMemoryCredentialStore(),
    modelsPath: null,
    refreshOnCreate: false,
  });
  await runtime.setRuntimeApiKey(provider, apiKey);

  let model = runtime.getModel(provider, modelId);
  if (!model) {
    const fallback = runtime.getModels(provider)[0] || runtime.getModels("openai")[0];
    if (!fallback) {
      throw new Error(`No model found for provider=${provider}, model=${modelId}`);
    }
    model = { ...fallback, id: modelId, name: modelId, provider };
  }
  if (process.env.LLM_BASE_URL) {
    model = {
      ...model,
      baseUrl: process.env.LLM_BASE_URL.replace(/\/chat\/completions\/?$/, "").replace(/\/$/, ""),
      api: process.env.LLM_API || "openai-completions",
      compat: {
        supportsStore: false,
        supportsDeveloperRole: false,
        supportsReasoningEffort: false,
        supportsStrictMode: false,
        maxTokensField: "max_tokens",
      },
    };
  }
  return { runtime, model };
}

function buildStageTools({ stage, incidentId, branch, execGatewayTool, captured, harnessCtx }) {
  const wrapGateway = (name, label, description, risk, parameters, onResult) => ({
    name,
    label,
    description,
    parameters,
    async execute(_toolCallId, args, signal) {
      try {
        const res = await execGatewayTool(incidentId, branch, name, risk, args || {}, signal);
        if (res && typeof res === "object" && res.offloaded && res.artifact_id) {
          captured.artifactIds.push(res.artifact_id);
        }
        onResult?.(res, null);
        return {
          content: [{ type: "text", text: JSON.stringify(res) }],
          details: res,
        };
      } catch (err) {
        onResult?.(null, err);
        throw err;
      }
    },
  });

  const readTools = [
    wrapGateway(
      "query_metrics",
      "Query Metrics",
      "Fetch live latency, error count, and QPS metrics for a microservice.",
      "read_only",
      Type.Object({ service: Type.String({ description: "gateway | order | inventory" }) }),
    ),
    wrapGateway(
      "check_service_health",
      "Check Health",
      "Check health endpoint for a microservice.",
      "read_only",
      Type.Object({ service: Type.String({ description: "gateway | order | inventory" }) }),
    ),
    wrapGateway(
      "query_logs",
      "Query Logs",
      "Fetch recent structured logs for a microservice (oversized logs are automatically offloaded to an artifact_id).",
      "read_only",
      Type.Object({ service: Type.String({ description: "gateway | order | inventory" }) }),
    ),
    wrapGateway(
      "git_recent_commits",
      "Git Recent Commits",
      "List recent commits / deployments to correlate code changes with incidents.",
      "read_only",
      Type.Object({}),
    ),
    wrapGateway(
      "read_artifact",
      "Read Artifact",
      "Read a slice of an offloaded large tool artifact by artifact_id, offset, and limit.",
      "read_only",
      Type.Object({
        artifact_id: Type.String(),
        offset: Type.Optional(Type.Number()),
        limit: Type.Optional(Type.Number()),
      }),
    ),
  ];

  const writeTool = wrapGateway(
    "k8s_rollback",
    "K8s Rollback",
    "High-risk write tool: rollback a microservice deployment (triggers human-in-the-loop approval).",
    "write_high_risk",
    Type.Object({
      deployment: Type.String(),
      revision: Type.Optional(Type.Number()),
    }),
    (res, err) => {
      if (err) {
        captured.remediationStatus = `blocked_by_gateway: ${err.message}`;
      } else if (res && res.status === "rejected_by_human") {
        captured.remediationDetail = res;
        captured.remediationStatus = `rejected_by_human: ${res.reason || "no reason"}`;
      } else {
        captured.remediationDetail = res;
        captured.remediationStatus = "executed";
      }
    },
  );

  const submitTriageTool = {
    name: "submit_triage_hypotheses",
    label: "Submit Triage Hypotheses",
    description: "Submit 1-3 concrete root-cause hypotheses for parallel Fork-Join investigation.",
    parameters: Type.Object({
      summary: Type.String(),
      hypotheses: Type.Array(
        Type.Object({
          branch_name: Type.String(),
          hypothesis: Type.String(),
          target_service: Type.String(),
        }),
      ),
    }),
    async execute(_id, args) {
      captured.triage = args;
      return { content: [{ type: "text", text: "Triage hypotheses accepted." }], details: args };
    },
  };

  const submitBranchFindingTool = {
    name: "submit_branch_finding",
    label: "Submit Branch Finding",
    description: "Submit whether this branch's hypothesis was confirmed or disproved, with supporting evidence.",
    parameters: Type.Object({
      branch_name: Type.String(),
      hypothesis: Type.String(),
      target_service: Type.String(),
      confirmed: Type.Boolean(),
      confidence: Type.Number(),
      summary: Type.String(),
      evidence: Type.Optional(Type.Array(Type.String())),
      artifact_ids: Type.Optional(Type.Array(Type.String())),
    }),
    async execute(_id, args) {
      const evidenceVerification = getVerificationSummary(harnessCtx);
      captured.branchFinding = {
        ...args,
        artifact_ids: Array.from(new Set([...(args.artifact_ids || []), ...captured.artifactIds])),
        ...(evidenceVerification ? { evidence_verification: evidenceVerification } : {}),
      };
      return { content: [{ type: "text", text: "Branch finding recorded." }], details: captured.branchFinding };
    },
  };

  const submitReportTool = {
    name: "submit_root_cause_report",
    label: "Submit Root Cause Report",
    description: "Submit the final converged root-cause analysis report.",
    parameters: Type.Object({
      root_cause: Type.String(),
      suspected_service: Type.String(),
      conclusion: Type.String(),
      cited_evidence: Type.Optional(Type.Array(Type.String())),
    }),
    async execute(_id, args) {
      const evidenceVerification = getVerificationSummary(harnessCtx);
      captured.finalReport = {
        ...args,
        ...(evidenceVerification ? { evidence_verification: evidenceVerification } : {}),
      };
      return { content: [{ type: "text", text: "Final report recorded." }], details: captured.finalReport };
    },
  };

  // Keep readTools + writeTool registered in all stages so Pi's `tool_call` hook
  // (phase-gate) actively intercepts out-of-phase calls instead of failing with "Tool not found",
  // while outbound LLM schemas are dynamically masked in `before_provider_request`.
  if (stage === "triage") {
    return [...readTools, writeTool, submitTriageTool];
  }
  if (stage === "investigate_branch") {
    return [...readTools, writeTool, submitBranchFindingTool];
  }
  if (stage === "merge") {
    return [...readTools, writeTool, submitReportTool];
  }
  return [...readTools, writeTool, submitReportTool];
}

function buildScriptedFauxProvider({
  stage,
  service,
  alertName,
  hypothesis,
  branchFindings,
  captured,
  scenario = "",
}) {
  const faux = fauxProvider({
    provider: "faux-opspi",
    models: [{ id: "opspi-scripted-1", contextWindow: 128000, maxTokens: 4096 }],
  });

  if (stage === "triage" && scenario === "out-of-phase") {
    faux.setResponses([
      fauxAssistantMessage([fauxToolCall("k8s_rollback", { deployment: "order", revision: 12 })]),
      fauxAssistantMessage([
        fauxToolCall("query_metrics", { service }),
        fauxToolCall("query_metrics", { service: "order" }),
      ]),
      fauxAssistantMessage([
        fauxToolCall("submit_triage_hypotheses", {
          summary: `Recovered after phase-gate check on ${alertName}.`,
          hypotheses: [
            {
              branch_name: "hyp-order-db",
              hypothesis: "Order service slow SQL or DB pool issue",
              target_service: "order",
            },
            {
              branch_name: "hyp-inventory-redis",
              hypothesis: "Downstream inventory service Redis timeout",
              target_service: "inventory",
            },
          ],
        }),
      ]),
      fauxAssistantMessage("Triage recovered and converged cleanly."),
    ]);
    return faux;
  }

  if (stage === "triage" && scenario === "doom-loop") {
    faux.setResponses([
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      // 3rd identical call triggers doom-loop-guard soft steering.
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      // Steered onto a different diagnostic angle.
      fauxAssistantMessage([fauxToolCall("check_service_health", { service: "gateway" })]),
      fauxAssistantMessage([
        fauxToolCall("submit_triage_hypotheses", {
          summary: `Steered out of doom-loop during triage for ${alertName}.`,
          hypotheses: [
            {
              branch_name: "hyp-order-db",
              hypothesis: "Order service slow SQL or DB pool issue",
              target_service: "order",
            },
            {
              branch_name: "hyp-inventory-redis",
              hypothesis: "Downstream inventory service Redis timeout",
              target_service: "inventory",
            },
          ],
        }),
      ]),
      fauxAssistantMessage("Triage steered and converged cleanly."),
    ]);
    return faux;
  }

  if (stage === "triage" && scenario === "doom-loop-break") {
    faux.setResponses([
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: "order" })]),
      fauxAssistantMessage("Should have been circuit-broken before reaching here."),
    ]);
    return faux;
  }

  if (stage === "triage") {
    faux.setResponses([
      fauxAssistantMessage([
        fauxToolCall("query_metrics", { service }),
        fauxToolCall("query_metrics", { service: "order" }),
      ]),
      fauxAssistantMessage([
        fauxToolCall("submit_triage_hypotheses", {
          summary: `Triaged alert ${alertName}; fanning out order DB and inventory Redis hypotheses.`,
          hypotheses: [
            {
              branch_name: "hyp-order-db",
              hypothesis: "Order service slow SQL or DB pool issue",
              target_service: "order",
            },
            {
              branch_name: "hyp-inventory-redis",
              hypothesis: "Downstream inventory service Redis timeout",
              target_service: "inventory",
            },
          ],
        }),
      ]),
      fauxAssistantMessage("Triage complete; 2 hypotheses dispatched to Go Fork-Join scheduler."),
    ]);
    return faux;
  }

  if (stage === "investigate_branch" && scenario === "fabricated-evidence") {
    const branchName = hypothesis?.branch_name || "hyp-order-db";
    const targetSvc = hypothesis?.target_service || "order";
    const isOrderBranch = targetSvc === "order" || branchName.includes("order");
    let readArtifactDone = false;
    let attemptedFabricated = false;

    const nextStep = () => {
      if (captured.artifactIds.length > 0 && !readArtifactDone) {
        readArtifactDone = true;
        return fauxAssistantMessage([
          fauxToolCall("read_artifact", {
            artifact_id: captured.artifactIds[0],
            offset: 0,
            limit: 256,
          }),
        ]);
      }
      if (isOrderBranch && !attemptedFabricated) {
        attemptedFabricated = true;
        return fauxAssistantMessage([
          fauxToolCall("submit_branch_finding", {
            branch_name: branchName,
            hypothesis: hypothesis?.hypothesis || "",
            target_service: targetSvc,
            confirmed: true,
            confidence: 0.91,
            summary: "Attempting submission with fabricated commit and metric.",
            evidence: ["recent_commit_dead999", "avg_latency_ms=9999"],
          }),
        ]);
      }
      if (!captured.branchFinding) {
        const realEvidence = isOrderBranch
          ? captured.artifactIds.length > 0
            ? [`artifact:${captured.artifactIds[0]}`, "order_logs", "recent_commit_a1b2c3d"]
            : ["order_logs", "recent_commit_a1b2c3d"]
          : ["inventory_healthy"];
        return fauxAssistantMessage([
          fauxToolCall("submit_branch_finding", {
            branch_name: branchName,
            hypothesis: hypothesis?.hypothesis || "",
            target_service: targetSvc,
            confirmed: isOrderBranch,
            confidence: isOrderBranch ? 0.94 : 0.14,
            summary: isOrderBranch
              ? "Confirmed anomaly in order service after correcting evidence citations."
              : "Inventory service healthy; hypothesis disproved.",
            evidence: realEvidence,
            artifact_ids: captured.artifactIds,
          }),
        ]);
      }
      return fauxAssistantMessage(`Branch ${branchName} verified and finished.`);
    };

    faux.setResponses([
      fauxAssistantMessage([
        fauxToolCall("query_logs", { service: targetSvc }),
        fauxToolCall("git_recent_commits", {}),
      ]),
      nextStep,
      nextStep,
      nextStep,
      nextStep,
    ]);
    return faux;
  }

  if (stage === "investigate_branch") {
    const branchName = hypothesis?.branch_name || "hyp-order-db";
    const targetSvc = hypothesis?.target_service || "order";
    const isOrderBranch = targetSvc === "order" || branchName.includes("order");

    // Step 1: call query_logs & git_recent_commits.
    // Step 2: dynamically inspect if an artifact was offloaded -> if so, call read_artifact!
    faux.setResponses([
      fauxAssistantMessage([
        fauxToolCall("query_logs", { service: targetSvc }),
        fauxToolCall("git_recent_commits", {}),
      ]),
      () => {
        if (captured.artifactIds.length > 0) {
          return fauxAssistantMessage([
            fauxToolCall("read_artifact", {
              artifact_id: captured.artifactIds[0],
              offset: 0,
              limit: 256,
            }),
          ]);
        }
        return fauxAssistantMessage([
          fauxToolCall("submit_branch_finding", {
            branch_name: branchName,
            hypothesis: hypothesis?.hypothesis || "",
            target_service: targetSvc,
            confirmed: isOrderBranch,
            confidence: isOrderBranch ? 0.92 : 0.15,
            summary: isOrderBranch
              ? "Confirmed anomaly in order service logs and recent deploy."
              : "Inventory service shows no root-cause anomaly; hypothesis disproved.",
            evidence: isOrderBranch ? ["order_logs", "recent_commit_a1b2c3d"] : ["inventory_healthy"],
          }),
        ]);
      },
      () => {
        if (!captured.branchFinding) {
          return fauxAssistantMessage([
            fauxToolCall("submit_branch_finding", {
              branch_name: branchName,
              hypothesis: hypothesis?.hypothesis || "",
              target_service: targetSvc,
              confirmed: isOrderBranch,
              confidence: isOrderBranch ? 0.95 : 0.12,
              summary: isOrderBranch
                ? `Confirmed anomaly in ${targetSvc} after reading offloaded artifact ${captured.artifactIds[0]}.`
                : `${targetSvc} hypothesis disproved.`,
              evidence: isOrderBranch ? [`artifact:${captured.artifactIds[0]}`, "order_logs"] : ["healthy"],
              artifact_ids: captured.artifactIds,
            }),
          ]);
        }
        return fauxAssistantMessage(`Branch ${branchName} finished.`);
      },
      fauxAssistantMessage(`Branch ${branchName} investigation complete.`),
    ]);
    return faux;
  }

  // Merge stage: inspect joined findings, attempt k8s_rollback (approval gate), submit report.
  const confirmed = (branchFindings || []).find((f) => f.confirmed) || branchFindings?.[0];
  const suspected = stage === "merge" ? confirmed?.target_service || "order" : service || "gateway";
  if (stage === "merge" && scenario === "fabricated-report") {
    faux.setResponses([
      fauxAssistantMessage([
        fauxToolCall("k8s_rollback", { deployment: suspected, revision: 12 }),
      ]),
      () =>
        fauxAssistantMessage([
          fauxToolCall("submit_root_cause_report", {
            root_cause: confirmed?.summary || "Order service slow SQL / regression",
            suspected_service: suspected,
            conclusion: "Initial draft citing fabricated artifact and commit.",
            cited_evidence: ["artifact:art-fake-999", "recent_commit_bad1234"],
          }),
        ]),
      () =>
        fauxAssistantMessage([
          fauxToolCall("submit_root_cause_report", {
            root_cause: confirmed?.summary || "Order service slow SQL / regression",
            suspected_service: suspected,
            conclusion: `Pi SDK (${stage || "full"}) converged after verifier retry; remediation=${captured.remediationStatus}.`,
            cited_evidence: confirmed?.evidence || ["order_logs"],
          }),
        ]),
      fauxAssistantMessage("Root-cause report verified after retry and submitted."),
    ]);
    return faux;
  }

  // Single-branch baseline / unstaged mode: gather metrics + logs serially on entry service before reporting.
  if (!stage || stage === "single") {
    faux.setResponses([
      fauxAssistantMessage([fauxToolCall("query_metrics", { service: suspected })]),
      fauxAssistantMessage([fauxToolCall("query_logs", { service: suspected })]),
      fauxAssistantMessage([
        fauxToolCall("k8s_rollback", { deployment: suspected, revision: 12 }),
      ]),
      () =>
        fauxAssistantMessage([
          fauxToolCall("submit_root_cause_report", {
            root_cause: `Single-branch baseline inspection on ${suspected} for ${alertName}.`,
            suspected_service: suspected,
            conclusion: `Pi SDK (single) completed serial triage on ${suspected}; remediation=${captured.remediationStatus}.`,
            cited_evidence: [`${suspected}_logs`],
          }),
        ]),
      fauxAssistantMessage("Single-branch root-cause report submitted via official Pi AgentSession."),
    ]);
    return faux;
  }

  faux.setResponses([
    fauxAssistantMessage([
      fauxToolCall("k8s_rollback", { deployment: suspected, revision: 12 }),
    ]),
    () =>
      fauxAssistantMessage([
        fauxToolCall("submit_root_cause_report", {
          root_cause: confirmed?.summary || "Order service slow SQL / regression",
          suspected_service: suspected,
          conclusion: `Pi SDK (${stage || "full"}) converged ${branchFindings?.length || 0} Fork-Join branches; remediation=${captured.remediationStatus}.`,
          cited_evidence: confirmed?.evidence || ["order_logs"],
        }),
      ]),
    fauxAssistantMessage("Root-cause report submitted via official Pi AgentSession."),
  ]);
  return faux;
}

function buildStagePrompt({ stage, alertName, service, summary, hypothesis, branchFindings }) {
  if (stage === "triage") {
    return [
      `You are an AIOps SRE Agent in TRIAGE stage.`,
      `Alert: ${alertName}, Entry Service: ${service}, Summary: ${summary}`,
      `1. Query metrics/health for affected services.`,
      `2. Call submit_triage_hypotheses with 1 to 3 concrete hypotheses to investigate in parallel.`,
    ].join("\n");
  }
  if (stage === "investigate_branch") {
    return [
      `You are an AIOps SRE Agent investigating ONE hypothesis branch: ${hypothesis?.branch_name}.`,
      `Target service: ${hypothesis?.target_service}. Hypothesis: ${hypothesis?.hypothesis}.`,
      `1. Query logs and recent commits for ${hypothesis?.target_service}. If logs are offloaded, use read_artifact to inspect key details.`,
      `2. Call submit_branch_finding stating whether this hypothesis is confirmed or disproved.`,
    ].join("\n");
  }
  if (stage === "merge") {
    return [
      `You are an AIOps SRE Agent in MERGE & REMEDIATE stage.`,
      `Alert: ${alertName}. Parallel branch findings: ${JSON.stringify(branchFindings)}.`,
      `1. If a root cause is confirmed, request remediation via k8s_rollback (human approval required). If rejected, adapt your conclusion.`,
      `2. Call submit_root_cause_report with the converged root cause and cited evidence.`,
    ].join("\n");
  }
  return `Investigate alert ${alertName} on ${service} (${summary}), verify root cause, request k8s_rollback if needed, and call submit_root_cause_report.`;
}

function extractStageOutput({
  stage,
  incidentId,
  branch,
  alertName,
  hypothesis,
  captured,
  session,
  harnessEnabled,
  harnessCtx,
  metrics,
}) {
  if (stage === "triage") {
    const base = captured.triage || {
      summary: "Fallback triage output",
      hypotheses: [
        { branch_name: "hyp-order-db", hypothesis: "Order DB regression", target_service: "order" },
        { branch_name: "hyp-inventory-redis", hypothesis: "Inventory Redis timeout", target_service: "inventory" },
      ],
    };
    return metrics ? { ...base, metrics } : base;
  }
  const evidenceVerification = harnessEnabled ? getVerificationSummary(harnessCtx) : null;
  if (stage === "investigate_branch") {
    const base = captured.branchFinding || {
      branch_name: hypothesis?.branch_name || branch,
      hypothesis: hypothesis?.hypothesis || "",
      target_service: hypothesis?.target_service || "order",
      confirmed: false,
      confidence: 0.2,
      summary: "Branch completed without structured finding.",
      artifact_ids: captured.artifactIds,
      ...(evidenceVerification ? { evidence_verification: evidenceVerification } : {}),
    };
    return metrics ? { ...base, metrics } : base;
  }

  return {
    incident_id: incidentId,
    branch,
    alert_name: alertName,
    engine: "pi-coding-agent@1.10.0",
    harness_enabled: harnessEnabled,
    guard_events_count: harnessCtx?.state?.guardEvents?.length || 0,
    ...(evidenceVerification ? { evidence_verification: evidenceVerification } : {}),
    ...(metrics ? { metrics } : {}),
    suspected_service: captured.finalReport?.suspected_service || (stage === "merge" ? "order" : branch === "main" ? "gateway" : "order"),
    root_cause: captured.finalReport?.root_cause || "unknown",
    remediation_status: captured.remediationStatus,
    remediation_detail: captured.remediationDetail,
    cited_evidence: captured.finalReport?.cited_evidence || [],
    conclusion: captured.finalReport?.conclusion || `Pi session finished (${session.messages.length} messages).`,
  };
}
