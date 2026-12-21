/**
 * OpsPi Phase-Gate FSM & Dynamic Tool Masking Extension.
 *
 * Enforces deterministic phase ordering (triage -> investigate -> verify -> remediate):
 * 1. Runtime enforcement via Pi's `tool_call` hook (blocks out-of-phase calls and aborted runs).
 * 2. Dynamic tool schema masking via Pi's `before_provider_request` hook when HTTP payloads carry `tools`.
 * 3. Actionable block reasons listing allowed tools in the current phase so the model can recover.
 */

export const OPS_PHASES = Object.freeze(["triage", "investigate", "verify", "remediate"]);

const READ_TRIAGE_TOOLS = ["query_metrics", "check_service_health"];
const READ_INVESTIGATE_TOOLS = [
  "query_metrics",
  "check_service_health",
  "query_logs",
  "git_recent_commits",
  "read_artifact",
];
const REMEDIATE_WRITE_TOOLS = ["k8s_rollback", "k8s_restart"];

export const PHASE_ALLOWED_TOOLS = Object.freeze({
  triage: Object.freeze(new Set([...READ_TRIAGE_TOOLS, "submit_triage_hypotheses"])),
  investigate: Object.freeze(new Set([...READ_INVESTIGATE_TOOLS, "submit_branch_finding"])),
  verify: Object.freeze(new Set([...READ_INVESTIGATE_TOOLS, "submit_root_cause_report"])),
  remediate: Object.freeze(
    new Set([...READ_INVESTIGATE_TOOLS, ...REMEDIATE_WRITE_TOOLS, "submit_root_cause_report"]),
  ),
});

export const STAGE_INITIAL_PHASE = Object.freeze({
  triage: "triage",
  investigate_branch: "investigate",
  merge: "verify",
});

const EVIDENCE_TOOLS = new Set(["query_logs", "git_recent_commits", "read_artifact"]);

export function resolveInitialPhase(stage, requestedPhase) {
  if (stage && STAGE_INITIAL_PHASE[stage]) {
    return STAGE_INITIAL_PHASE[stage];
  }
  if (requestedPhase && PHASE_ALLOWED_TOOLS[requestedPhase]) {
    return requestedPhase;
  }
  return "triage";
}

export function getAllowedToolsForPhase(phase) {
  const allowed = PHASE_ALLOWED_TOOLS[phase];
  return allowed ? [...allowed] : [];
}

export function isToolAllowedInPhase(phase, toolName) {
  const allowed = PHASE_ALLOWED_TOOLS[phase];
  if (!allowed) return false;
  return allowed.has(toolName);
}

/**
 * Determine whether the phase FSM may advance to handle `toolName` in the current stage.
 * - `triage` and `investigate_branch` stages are strictly locked to their stage phase.
 * - `merge` stage represents post-Join verify+remediate: when a remediation write tool is requested,
 *   it advances verify -> remediate cleanly.
 * - Unstaged (`""`) full mode advances sequentially only after prior-phase evidence tools succeed.
 */
function maybeAdvancePhase(harnessCtx, toolName) {
  const stage = harnessCtx.stage || "";
  const phase = harnessCtx.getPhase();
  const completed = harnessCtx.state.completedTools;

  if (stage === "triage" || stage === "investigate_branch") {
    return phase;
  }

  if (stage === "merge") {
    if (phase === "verify" && REMEDIATE_WRITE_TOOLS.includes(toolName)) {
      harnessCtx.setPhase("remediate", `Entering remediate phase for ${toolName} after Fork-Join verification.`);
      return "remediate";
    }
    return phase;
  }

  // Full single-pass mode (stage === ""): require sequential progression with prior evidence.
  if (phase === "triage") {
    const hasTriageRead = READ_TRIAGE_TOOLS.some((t) => completed.has(t));
    if (hasTriageRead && (EVIDENCE_TOOLS.has(toolName) || toolName === "submit_branch_finding")) {
      harnessCtx.setPhase("investigate", `Advancing triage -> investigate for ${toolName}.`);
      return "investigate";
    }
    return phase;
  }

  if (phase === "investigate") {
    const hasEvidence = [...EVIDENCE_TOOLS].some((t) => completed.has(t));
    if (hasEvidence && toolName === "submit_root_cause_report") {
      harnessCtx.setPhase("verify", `Advancing investigate -> verify for ${toolName}.`);
      return "verify";
    }
    if (hasEvidence && REMEDIATE_WRITE_TOOLS.includes(toolName)) {
      harnessCtx.setPhase("verify", `Advancing investigate -> verify before remediation.`);
      harnessCtx.setPhase("remediate", `Advancing verify -> remediate for ${toolName}.`);
      return "remediate";
    }
    return phase;
  }

  if (phase === "verify") {
    const hasEvidence = [...EVIDENCE_TOOLS].some((t) => completed.has(t));
    if (hasEvidence && REMEDIATE_WRITE_TOOLS.includes(toolName)) {
      harnessCtx.setPhase("remediate", `Advancing verify -> remediate for ${toolName}.`);
      return "remediate";
    }
  }

  return phase;
}

/**
 * Filter tool schemas in outbound provider HTTP payloads according to the current phase.
 * In `merge` stage, remediate tools remain visible because merge encompasses verify + remediate.
 */
function maskPayloadTools(payload, harnessCtx) {
  if (!payload || typeof payload !== "object" || !Array.isArray(payload.tools)) {
    return;
  }
  const phase = harnessCtx.getPhase();
  const effectiveAllowed = new Set(getAllowedToolsForPhase(phase));
  if (harnessCtx.stage === "merge" && phase === "verify") {
    for (const tool of REMEDIATE_WRITE_TOOLS) {
      effectiveAllowed.add(tool);
    }
  }
  payload.tools = payload.tools.filter((toolDef) => {
    const name = toolDef?.function?.name || toolDef?.name;
    return !name || effectiveAllowed.has(name);
  });
}

/**
 * Create the official Pi SDK ExtensionFactory for Phase-Gate FSM enforcement.
 */
export function createPhaseGateExtension(harnessCtx) {
  if (!harnessCtx.state.completedTools) {
    harnessCtx.state.completedTools = new Set();
  }

  return (pi) => {
    pi.on("before_provider_request", (event) => {
      maskPayloadTools(event?.payload, harnessCtx);
      return undefined;
    });

    pi.on("tool_call", async (event) => {
      const toolName = event?.toolName || "";

      if (harnessCtx.signal?.aborted) {
        const phase = harnessCtx.getPhase();
        const reason = "Execution aborted by Go control plane.";
        harnessCtx.emitGuardEvent({
          guard: "phase-gate",
          action: "abort_block",
          tool: toolName,
          phase,
          reason,
        });
        return { block: true, reason, terminate: true };
      }

      const phase = maybeAdvancePhase(harnessCtx, toolName);
      if (!isToolAllowedInPhase(phase, toolName)) {
        const allowed = getAllowedToolsForPhase(phase);
        const reason = [
          `[phase-gate] Tool "${toolName}" is not permitted in phase "${phase}"`,
          harnessCtx.stage ? `(stage="${harnessCtx.stage}").` : ".",
          `Allowed tools in "${phase}": ${allowed.join(", ")}.`,
          `Follow phase order: ${OPS_PHASES.join(" -> ")}.`,
        ]
          .join(" ")
          .replace(" .", ".");

        harnessCtx.emitGuardEvent({
          guard: "phase-gate",
          action: "block",
          tool: toolName,
          phase,
          reason,
          extra: { allowed_tools: allowed },
        });
        return { block: true, reason };
      }

      return undefined;
    });

    pi.on("tool_result", async (event) => {
      if (!event?.isError && event?.toolName) {
        harnessCtx.state.completedTools.add(event.toolName);
      }
      return undefined;
    });
  };
}
