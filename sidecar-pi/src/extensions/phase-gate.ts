/**
 * Week 3 Pi Extension Skeleton: Phase-Gated FSM & Dynamic Tool Masking.
 *
 * Enforces deterministic phase transitions (triage -> investigate -> verify -> remediate)
 * and blocks any tool call not allowed in the current phase via Pi's `tool_call` hook.
 */

export type OpsPhase = "triage" | "investigate" | "verify" | "remediate";

export const PHASE_ALLOWED_TOOLS: Record<OpsPhase, ReadonlySet<string>> = {
  triage: new Set(["query_metrics", "check_service_health"]),
  investigate: new Set(["query_metrics", "query_logs", "git_recent_commits", "read"]),
  verify: new Set(["query_metrics", "query_logs", "git_recent_commits", "read"]),
  remediate: new Set(["k8s_rollback", "k8s_restart", "query_metrics"]),
};

export function createPhaseGateHook(getCurrentPhase: () => OpsPhase) {
  return async (event: { toolName: string; signal?: AbortSignal }) => {
    if (event.signal?.aborted) {
      return { block: true, reason: "Execution aborted by Go control plane." };
    }
    const phase = getCurrentPhase();
    const allowed = PHASE_ALLOWED_TOOLS[phase];
    if (!allowed.has(event.toolName)) {
      return {
        block: true,
        reason: `Tool "${event.toolName}" is not permitted in phase "${phase}". Allowed: ${[...allowed].join(", ")}`,
      };
    }
    return undefined;
  };
}
