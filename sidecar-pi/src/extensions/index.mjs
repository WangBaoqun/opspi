/**
 * OpsPi Harness Extension Registry & Runtime Seam.
 *
 * Wires vertical SRE guards into the official `@earendil-works/pi-coding-agent`
 * `DefaultResourceLoader` / `extensionFactories` mechanism with zero build step.
 *
 * Designed with an extensible shared `HarnessContext.state` ledger so future
 * extensions (e.g., evidence blackboard, post-execution verifier, compaction policy)
 * can plug in cleanly via `extraExtensions`.
 */

import { DefaultResourceLoader } from "@earendil-works/pi-coding-agent";
import { createDoomLoopGuardExtension } from "./doom-loop-guard.mjs";
import {
  createEvidenceBlackboardExtension,
  createEvidenceLedger,
} from "./evidence-blackboard.mjs";
import { createEvidenceVerifierExtension } from "./evidence-verifier.mjs";
import { createPhaseGateExtension, resolveInitialPhase } from "./phase-gate.mjs";

const FALSE_VALUES = new Set(["0", "false", "no", "off"]);

/**
 * Determine whether vertical harness extensions are enabled.
 * Explicit boolean `params.harness_enabled` takes precedence over `OPSPI_HARNESS_ENABLED`.
 * Defaults to `true`.
 */
export function isHarnessEnabled(params = {}) {
  if (typeof params?.harness_enabled === "boolean") {
    return params.harness_enabled;
  }
  const envVal = process.env.OPSPI_HARNESS_ENABLED;
  if (envVal === undefined || envVal === "") {
    return true;
  }
  return !FALSE_VALUES.has(envVal.trim().toLowerCase());
}

/**
 * Create the shared Harness context passed across all registered extensions.
 *
 * `state` holds extensible slots for:
 * - `phaseHistory`: ordered phase transitions
 * - `guardEvents`: structured guard interventions emitted during this session
 * - `completedTools`: successful tool names observed via `tool_result`
 * - `doomLoop`: sliding-window tracker state
 * - `evidence` / `verifier`: shared Evidence Observation Ledger & terminal verifier state
 */
export function createHarnessContext({
  incidentId = "unknown",
  branch = "main",
  stage = "",
  phase = "",
  signal = undefined,
  emitEvent = () => {},
  branchFindings = [],
  mode = "pi",
  state = {},
} = {}) {
  let currentPhase = resolveInitialPhase(stage, phase);

  const sharedState = {
    phaseHistory: [{ phase: currentPhase, reason: "initial" }],
    guardEvents: [],
    completedTools: new Set(),
    doomLoop: null,
    evidence: createEvidenceLedger(branchFindings),
    verifier: null,
    ...state,
  };

  const ctx = {
    incidentId,
    branch,
    stage,
    mode,
    signal,
    branchFindings,
    state: sharedState,
    get phase() {
      return currentPhase;
    },
    getPhase() {
      return currentPhase;
    },
    setPhase(nextPhase, reason = "") {
      if (nextPhase === currentPhase) return;
      const from = currentPhase;
      currentPhase = nextPhase;
      sharedState.phaseHistory.push({ from, phase: nextPhase, reason });
      emitEvent(branch, "phase_change", {
        phase: nextPhase,
        delta: reason || `Phase transition ${from} -> ${nextPhase}`,
      });
    },
    emitEvent(type, extra = {}) {
      emitEvent(branch, type, { phase: currentPhase, ...extra });
    },
    emitGuardEvent({ eventType = "harness_guard", guard, action, tool, phase: evPhase, reason, extra = {} }) {
      const resolvedPhase = evPhase || currentPhase;
      const payload = {
        guard,
        action,
        tool,
        phase: resolvedPhase,
        reason,
        stage,
        incident_id: incidentId,
        branch,
        ...extra,
      };
      sharedState.guardEvents.push({ type: eventType, ...payload });
      emitEvent(branch, eventType, {
        phase: resolvedPhase,
        delta: reason,
        payload,
      });
    },
  };

  return ctx;
}

/**
 * Build the ordered list of official Pi inline extension factories for OpsPi.
 * Order matters: `phase-gate` runs first so out-of-phase calls do not pollute `doom-loop-guard`.
 */
export function createHarnessExtensions(harnessCtx, options = {}) {
  const extensions = [
    {
      name: "opspi-phase-gate",
      factory: createPhaseGateExtension(harnessCtx, options.phaseGate),
    },
    {
      name: "opspi-doom-loop-guard",
      factory: createDoomLoopGuardExtension(harnessCtx, options.doomLoop),
    },
    {
      name: "opspi-evidence-blackboard",
      factory: createEvidenceBlackboardExtension(harnessCtx, options.evidenceBlackboard),
    },
    {
      name: "opspi-evidence-verifier",
      factory: createEvidenceVerifierExtension(harnessCtx, options.evidenceVerifier),
    },
  ];

  if (Array.isArray(options.extraExtensions)) {
    extensions.push(...options.extraExtensions);
  }

  return extensions;
}

/**
 * Build and reload a Pi `DefaultResourceLoader` isolated from ambient user configs.
 * When `enabled === false`, loads zero extensions (clean vanilla baseline for A/B eval).
 */
export async function createHarnessResourceLoader({
  cwd = process.cwd(),
  agentDir = cwd,
  settingsManager,
  harnessCtx,
  enabled = true,
  options = {},
} = {}) {
  const extensionFactories = enabled ? createHarnessExtensions(harnessCtx, options) : [];
  const loader = new DefaultResourceLoader({
    cwd,
    agentDir,
    settingsManager,
    noExtensions: true,
    noSkills: true,
    noPromptTemplates: true,
    noThemes: true,
    noContextFiles: true,
    extensionFactories,
  });
  await loader.reload();
  return loader;
}
