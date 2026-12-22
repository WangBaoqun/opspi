/**
 * OpsPi Sidecar Stage Metrics Collector.
 *
 * Collects token usage (input, output, cacheRead, cacheWrite), LLM turns,
 * tool call counts, stage duration, and Harness intervention/correction counts
 * from the official `@earendil-works/pi-coding-agent` AgentSession.
 *
 * Zero-build native `.mjs` module.
 */

export function toNonNegativeInt(val) {
  const n = Number(val);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.round(n);
}

/**
 * Summarize Harness guard interventions/corrections from `harnessCtx.state.guardEvents`.
 * Excludes benign `evidence_verified` pass events (`action: "verify"`).
 */
export function summarizeHarnessGuardEvents(guardEvents = []) {
  const summary = {
    harness_guard_count: 0,
    phase_gate_blocks: 0,
    doom_loop_count: 0,
    doom_loop_breaks: 0,
    evidence_rejections: 0,
    compaction_guards: 0,
    truncated_results: 0,
  };
  if (!Array.isArray(guardEvents)) return summary;

  for (const ev of guardEvents) {
    if (!ev || typeof ev !== "object") continue;
    const guard = ev.guard || "";
    const action = ev.action || "";
    const type = ev.type || "";

    if (type === "evidence_verified" && action === "verify") {
      continue;
    }

    if (guard === "phase-gate" && (action === "block" || action === "abort_block")) {
      summary.phase_gate_blocks += 1;
      summary.harness_guard_count += 1;
      continue;
    }

    if (guard === "doom-loop-guard") {
      summary.doom_loop_count += 1;
      if (action === "circuit_break" || type === "doom_loop_triggered") {
        summary.doom_loop_breaks += 1;
      }
      summary.harness_guard_count += 1;
      continue;
    }

    if (guard === "evidence-verifier" && (type === "evidence_rejected" || action === "reject")) {
      summary.evidence_rejections += 1;
      summary.harness_guard_count += 1;
      continue;
    }

    if (guard === "evidence-verifier" && action === "allow_unverified_after_retries") {
      summary.harness_guard_count += 1;
      continue;
    }

    if (guard === "evidence-blackboard") {
      if (action === "truncate_result") {
        summary.truncated_results += 1;
        summary.harness_guard_count += 1;
      } else if (
        action === "compact_guard" ||
        action === "compact_fallback" ||
        action === "compact_failed"
      ) {
        summary.compaction_guards += 1;
        summary.harness_guard_count += 1;
      }
      continue;
    }

    // Any future custom guard event still counts as an intervention.
    if (type === "harness_guard" || type === "doom_loop_triggered" || type === "evidence_rejected") {
      summary.harness_guard_count += 1;
    }
  }
  return summary;
}

function normalizeUsage(u = {}) {
  const input = toNonNegativeInt(u.input);
  const output = toNonNegativeInt(u.output);
  const cacheRead = toNonNegativeInt(u.cacheRead ?? u.cache_read ?? u.cache_read_tokens);
  const cacheWrite = toNonNegativeInt(u.cacheWrite ?? u.cache_write ?? u.cache_write_tokens);
  const rawTotal = toNonNegativeInt(u.total ?? u.totalTokens ?? u.total_tokens);
  const sum = input + output + cacheRead + cacheWrite;
  return {
    input,
    output,
    cacheRead,
    cacheWrite,
    total: Math.max(rawTotal, sum),
  };
}

/**
 * Create a live tracker bound to a single stage run.
 * Captures streaming assistant usage & tool calls as a safety net for aborted/partial runs,
 * and reconciles against authoritative `session.getSessionStats()` when finalizing.
 */
export function createStageMetricsTracker({ stage = "", branch = "main", startMs = Date.now() } = {}) {
  const live = {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    total: 0,
    llmTurns: 0,
    toolCalls: 0,
  };

  function buildSnapshot({ status = "completed", session = null, harnessCtx = null, endMs = Date.now() } = {}) {
    let stats = null;
    if (session && typeof session.getSessionStats === "function") {
      try {
        stats = session.getSessionStats();
      } catch {
        stats = null;
      }
    }

    const statsUsage = stats?.tokens ? normalizeUsage(stats.tokens) : null;
    const useStats = Boolean(statsUsage && statsUsage.total >= live.total);
    const usage = useStats ? statsUsage : normalizeUsage(live);

    const llmTurns = Math.max(toNonNegativeInt(stats?.assistantMessages), live.llmTurns);
    const toolCalls = Math.max(toNonNegativeInt(stats?.toolCalls), live.toolCalls);
    const harness = summarizeHarnessGuardEvents(harnessCtx?.state?.guardEvents || []);
    const cacheTokens = usage.cacheRead + usage.cacheWrite;
    const totalTokens = Math.max(usage.total, usage.input + usage.output + cacheTokens);

    return {
      stage: stage || "full",
      branch: branch || "main",
      status,
      input_tokens: usage.input,
      output_tokens: usage.output,
      cache_read_tokens: usage.cacheRead,
      cache_write_tokens: usage.cacheWrite,
      cache_tokens: cacheTokens,
      total_tokens: totalTokens,
      llm_turns: llmTurns,
      tool_calls: toolCalls,
      duration_ms: Math.max(0, Math.round(endMs - startMs)),
      ...harness,
    };
  }

  return {
    recordSessionEvent(ev) {
      if (!ev || typeof ev !== "object") return false;
      if (ev.type === "message_end" && ev.message?.role === "assistant") {
        live.llmTurns += 1;
        const u = normalizeUsage(ev.message.usage || {});
        live.input += u.input;
        live.output += u.output;
        live.cacheRead += u.cacheRead;
        live.cacheWrite += u.cacheWrite;
        live.total += u.total;
        if (Array.isArray(ev.message.content)) {
          live.toolCalls += ev.message.content.filter((c) => c && c.type === "toolCall").length;
        }
        return true;
      }
      return false;
    },

    recordToolCall() {
      live.toolCalls += 1;
    },

    snapshot({ status = "running", session = null, harnessCtx = null, nowMs = Date.now() } = {}) {
      return buildSnapshot({ status, session, harnessCtx, endMs: nowMs });
    },

    finalize({ status = "completed", session = null, harnessCtx = null, endMs = Date.now() } = {}) {
      return buildSnapshot({ status, session, harnessCtx, endMs });
    },
  };
}
