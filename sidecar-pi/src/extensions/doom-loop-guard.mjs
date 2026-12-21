/**
 * OpsPi Sliding-Window Doom-Loop Guard Extension.
 *
 * Tracks recent tool calls (tool name + canonicalized args + repeated error/no-progress signatures)
 * inside a sliding window via Pi's `tool_call` and `tool_result` hooks:
 * - At soft threshold: blocks the redundant call and returns a corrective steering message.
 * - At hard threshold: circuit-breaks the session cleanly with `terminate: true`.
 */

import { getAllowedToolsForPhase } from "./phase-gate.mjs";

export const DEFAULT_DOOM_LOOP_OPTIONS = Object.freeze({
  windowSize: 12,
  softThreshold: 2,
  hardThreshold: 4,
  errorRepeatThreshold: 2,
});

function parsePositiveInt(value, fallback) {
  const n = Number.parseInt(String(value ?? ""), 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

export function resolveDoomLoopOptions(overrides = {}) {
  const windowSize = parsePositiveInt(
    overrides.windowSize ?? process.env.OPSPI_DOOM_LOOP_WINDOW,
    DEFAULT_DOOM_LOOP_OPTIONS.windowSize,
  );
  const softThreshold = parsePositiveInt(
    overrides.softThreshold ?? process.env.OPSPI_DOOM_LOOP_SOFT,
    DEFAULT_DOOM_LOOP_OPTIONS.softThreshold,
  );
  const hardThreshold = Math.max(
    softThreshold + 1,
    parsePositiveInt(
      overrides.hardThreshold ?? process.env.OPSPI_DOOM_LOOP_HARD,
      DEFAULT_DOOM_LOOP_OPTIONS.hardThreshold,
    ),
  );
  const errorRepeatThreshold = parsePositiveInt(
    overrides.errorRepeatThreshold ?? process.env.OPSPI_DOOM_LOOP_ERROR_REPEAT,
    DEFAULT_DOOM_LOOP_OPTIONS.errorRepeatThreshold,
  );
  return { windowSize, softThreshold, hardThreshold, errorRepeatThreshold };
}

/**
 * Deterministic JSON serialization with recursively sorted object keys.
 */
export function stableStringify(value) {
  if (value === null || value === undefined) return "null";
  if (typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) {
    return "[" + value.map((item) => stableStringify(item)).join(",") + "]";
  }
  const keys = Object.keys(value).sort();
  return "{" + keys.map((k) => `${JSON.stringify(k)}:${stableStringify(value[k])}`).join(",") + "}";
}

export function buildCallSignature(toolName, input) {
  return `${toolName}:${stableStringify(input ?? {})}`;
}

export function buildResultSignature(content, isError) {
  const text = Array.isArray(content)
    ? content
        .filter((part) => part && part.type === "text" && typeof part.text === "string")
        .map((part) => part.text)
        .join("\n")
    : String(content ?? "");
  const normalized = text.replace(/\s+/g, " ").trim().slice(0, 240);
  return `${isError ? "err" : "ok"}:${normalized}`;
}

function suggestAlternativeTools(harnessCtx, currentTool) {
  const allowed = getAllowedToolsForPhase(harnessCtx.getPhase());
  const alternatives = allowed.filter((t) => t !== currentTool);
  if (alternatives.length === 0) {
    return "Try different arguments or conclude with your available findings.";
  }
  return `Try a different diagnostic angle using one of: ${alternatives.join(", ")}.`;
}

/**
 * Create the official Pi SDK ExtensionFactory for sliding-window doom-loop protection.
 */
export function createDoomLoopGuardExtension(harnessCtx, overrides = {}) {
  const cfg = resolveDoomLoopOptions(overrides);

  if (!harnessCtx.state.doomLoop) {
    harnessCtx.state.doomLoop = {
      config: cfg,
      window: [],
      pendingByCallId: new Map(),
      lastOutcomeBySig: new Map(),
      triggeredCount: 0,
    };
  }
  const tracker = harnessCtx.state.doomLoop;

  const pushWindowEntry = (entry) => {
    tracker.window.push(entry);
    while (tracker.window.length > cfg.windowSize) {
      tracker.window.shift();
    }
  };

  return (pi) => {
    pi.on("tool_call", async (event) => {
      const toolName = event?.toolName || "";
      const signature = buildCallSignature(toolName, event?.input);
      const phase = harnessCtx.getPhase();

      const priorCount = tracker.window.reduce((acc, item) => acc + (item.signature === signature ? 1 : 0), 0);
      const nextCount = priorCount + 1;
      const outcome = tracker.lastOutcomeBySig.get(signature);
      const repeatedErrors = outcome?.isError ? outcome.streak : 0;
      const noProgressRepeats = outcome && !outcome.isError ? outcome.streak : 0;

      const hitHardError = repeatedErrors >= cfg.errorRepeatThreshold + 2;
      const hitHardCount = nextCount >= cfg.hardThreshold;
      const hitSoftError = repeatedErrors >= cfg.errorRepeatThreshold;
      const hitSoftCount = nextCount > cfg.softThreshold;

      if (hitHardCount || hitHardError) {
        tracker.triggeredCount += 1;
        pushWindowEntry({
          toolCallId: event?.toolCallId || "",
          toolName,
          signature,
          blocked: true,
          action: "circuit_break",
        });
        const reason = [
          `[doom-loop-guard] Circuit-breaking session: tool "${toolName}" repeated ${nextCount} times`,
          `with identical arguments in window=${cfg.windowSize}`,
          hitHardError ? `(repeated identical error x${repeatedErrors})` : "",
          `(hard threshold=${cfg.hardThreshold}).`,
          "Stopping loop cleanly to avoid wasted calls.",
        ]
          .filter(Boolean)
          .join(" ");

        harnessCtx.emitGuardEvent({
          eventType: "doom_loop_triggered",
          guard: "doom-loop-guard",
          action: "circuit_break",
          tool: toolName,
          phase,
          reason,
          extra: {
            signature,
            repeat_count: nextCount,
            window_size: cfg.windowSize,
            repeated_errors: repeatedErrors,
            no_progress_repeats: noProgressRepeats,
          },
        });
        return { block: true, reason, terminate: true };
      }

      if (hitSoftCount || hitSoftError) {
        tracker.triggeredCount += 1;
        pushWindowEntry({
          toolCallId: event?.toolCallId || "",
          toolName,
          signature,
          blocked: true,
          action: "steer",
        });
        const detail = hitSoftError
          ? `and returned the same error ${repeatedErrors} times consecutively`
          : `with identical arguments (${nextCount}x in last ${cfg.windowSize} calls)`;
        const reason = [
          `[doom-loop-guard] Blocked redundant call to "${toolName}" ${detail}.`,
          noProgressRepeats >= 2 ? `Previous calls made no progress (identical output x${noProgressRepeats}).` : "",
          suggestAlternativeTools(harnessCtx, toolName),
        ]
          .filter(Boolean)
          .join(" ");

        harnessCtx.emitGuardEvent({
          eventType: "harness_guard",
          guard: "doom-loop-guard",
          action: "steer",
          tool: toolName,
          phase,
          reason,
          extra: {
            signature,
            repeat_count: nextCount,
            window_size: cfg.windowSize,
            repeated_errors: repeatedErrors,
            no_progress_repeats: noProgressRepeats,
          },
        });
        return { block: true, reason };
      }

      pushWindowEntry({
        toolCallId: event?.toolCallId || "",
        toolName,
        signature,
        blocked: false,
      });
      if (event?.toolCallId) {
        tracker.pendingByCallId.set(event.toolCallId, signature);
      }
      return undefined;
    });

    pi.on("tool_result", async (event) => {
      const callId = event?.toolCallId || "";
      const signature =
        tracker.pendingByCallId.get(callId) || buildCallSignature(event?.toolName || "", event?.input);
      if (callId) {
        tracker.pendingByCallId.delete(callId);
      }

      const isError = event?.isError === true;
      const resultSig = buildResultSignature(event?.content, isError);
      const prev = tracker.lastOutcomeBySig.get(signature);
      if (prev && prev.resultSig === resultSig && prev.isError === isError) {
        tracker.lastOutcomeBySig.set(signature, { resultSig, isError, streak: prev.streak + 1 });
      } else {
        tracker.lastOutcomeBySig.set(signature, { resultSig, isError, streak: 1 });
      }
      return undefined;
    });
  };
}
