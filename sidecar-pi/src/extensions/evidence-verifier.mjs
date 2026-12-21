/**
 * OpsPi Terminal Evidence Verifier Extension.
 *
 * Hooks `tool_call` before `submit_branch_finding` and `submit_root_cause_report` execute:
 * - Verifies every cited evidence item (and `artifact_ids` on branch findings) traces back to
 *   the real observed Evidence Observation Ledger (including `branch_findings` passed into `merge`).
 * - Blocks submissions containing fabricated / unobserved commit hashes, artifact IDs, numeric
 *   metric claims, or ungrounded claims with actionable corrective guidance listing observed tokens.
 * - Enforces a bounded retry budget (default max 2 rejections). If exhausted, allows settlement
 *   marked `evidence_verification.status = "unverified"`.
 * - Persists verification metadata in `harnessCtx.state.verifier` and tool result `details`, and
 *   emits structured `evidence_rejected` / `evidence_verified` events.
 */

import { ensureEvidenceLedger } from "./evidence-blackboard.mjs";

export const DEFAULT_VERIFIER_OPTIONS = Object.freeze({
  maxRetries: 2,
});

const TERMINAL_SUBMIT_TOOLS = new Set(["submit_branch_finding", "submit_root_cause_report"]);

const ARTIFACT_PREFIX_RE = /artifact:([a-zA-Z0-9._-]+)/gi;
const ARTIFACT_TOKEN_RE = /\b(art[-_][a-zA-Z0-9_-]{3,})\b/gi;
const PREFIXED_COMMIT_RE = /(?:recent_commit|commit|sha|rev)[_:\s-]+([0-9a-f]{7,40})\b/gi;
const STANDALONE_HEX_RE = /\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])[0-9a-f]{7,40}\b/gi;
const KV_METRIC_RE =
  /\b([a-z][a-z0-9_]*(?:latency|error|err|count|qps|rps|rate|timeout|duration|status|code|revision|rev|cpu|mem|memory|p99|p95|p50|pool|conn|bytes)[a-z0-9_]*)\s*[:=]\s*(\d+(?:\.\d+)?)(ms|s|%|mb|gb|kb)?\b/gi;
const UNIT_NUMBER_RE = /\b(\d+(?:\.\d+)?)\s*(ms|qps|rps|%)\b/gi;
const SERVICE_SHORTHAND_RE = /^([a-z][a-z0-9_-]*)_(logs?|metrics?|health|healthy|ok)$/i;

const STOPWORDS = new Set([
  "with",
  "from",
  "that",
  "this",
  "were",
  "have",
  "been",
  "into",
  "over",
  "after",
  "before",
  "during",
  "shows",
  "show",
  "recent",
  "service",
  "check",
  "found",
  "observed",
]);

function parseNonNegativeInt(value, fallback) {
  const n = Number.parseInt(String(value ?? ""), 10);
  return Number.isFinite(n) && n >= 0 ? n : fallback;
}

export function resolveVerifierOptions(overrides = {}) {
  return {
    maxRetries: parseNonNegativeInt(
      overrides.maxRetries ?? process.env.OPSPI_VERIFIER_MAX_RETRIES,
      DEFAULT_VERIFIER_OPTIONS.maxRetries,
    ),
  };
}

/**
 * Extract structured verifiable references (artifact IDs, commit hashes, numeric metric claims).
 */
export function extractCitationReferences(rawText) {
  const text = String(rawText ?? "");
  const artifactIds = new Set();
  const commitHashes = new Set();
  const numericClaims = [];

  let stripped = text.replace(ARTIFACT_PREFIX_RE, (_m, id) => {
    artifactIds.add(id.trim());
    return " ";
  });
  stripped = stripped.replace(ARTIFACT_TOKEN_RE, (_m, id) => {
    artifactIds.add(id.trim());
    return " ";
  });

  stripped = stripped.replace(PREFIXED_COMMIT_RE, (_m, sha) => {
    commitHashes.add(sha.toLowerCase());
    return " ";
  });
  stripped = stripped.replace(STANDALONE_HEX_RE, (sha) => {
    commitHashes.add(sha.toLowerCase());
    return " ";
  });

  const seenNums = new Set();
  stripped.replace(KV_METRIC_RE, (full, _key, num) => {
    if (!seenNums.has(num)) {
      seenNums.add(num);
      numericClaims.push({ raw: full, value: num });
    }
    return " ";
  });
  stripped.replace(UNIT_NUMBER_RE, (full, num) => {
    if (!seenNums.has(num)) {
      seenNums.add(num);
      numericClaims.push({ raw: full, value: num });
    }
    return " ";
  });

  return {
    artifactIds: [...artifactIds],
    commitHashes: [...commitHashes],
    numericClaims,
  };
}

function hasCommitMatch(ledger, sha) {
  const target = sha.toLowerCase();
  for (const observed of ledger.commits) {
    if (observed === target) return true;
    if (target.length >= 7 && observed.startsWith(target)) return true;
    if (observed.length >= 7 && target.startsWith(observed)) return true;
  }
  return false;
}

function hasArtifactMatch(ledger, id) {
  if (ledger.artifactIds.has(id)) return true;
  const lower = id.toLowerCase();
  for (const observed of ledger.artifactIds) {
    if (observed.toLowerCase() === lower) return true;
  }
  return false;
}

function matchesServiceToolShorthand(item, ledger) {
  const lower = item.toLowerCase();
  if (lower === "healthy" || lower === "ok") {
    return ledger.observedTools.size > 0;
  }
  if (lower === "logs" || lower === "metrics" || lower === "health") {
    return ledger.observedTools.has(`query_${lower}`) || ledger.observedTools.has("check_service_health");
  }
  const m = SERVICE_SHORTHAND_RE.exec(item);
  if (!m) return false;
  const svc = m[1].toLowerCase();
  const kind = m[2].toLowerCase();
  const svcTools = ledger.observedToolsByService.get(svc);
  if (!svcTools || svcTools.size === 0) return false;
  if (kind.startsWith("log")) return svcTools.has("query_logs") || svcTools.has("read_artifact") || svcTools.has("branch_finding");
  if (kind.startsWith("metric")) return svcTools.has("query_metrics") || svcTools.has("branch_finding");
  return true;
}

/**
 * Verify one cited evidence string against the Evidence Observation Ledger.
 */
export function verifyEvidenceItem(rawItem, ledger) {
  const item = String(rawItem ?? "").trim();
  if (!item) {
    return { item, ok: true, reason: "" };
  }

  const refs = extractCitationReferences(item);
  const failures = [];

  for (const artId of refs.artifactIds) {
    if (!hasArtifactMatch(ledger, artId)) {
      failures.push(`artifact_id "${artId}" was not observed in any tool result`);
    }
  }
  for (const sha of refs.commitHashes) {
    if (!hasCommitMatch(ledger, sha)) {
      failures.push(`commit hash "${sha}" was not observed in git_recent_commits or logs`);
    }
  }
  for (const metric of refs.numericClaims) {
    if (!ledger.observedNumbers.has(metric.value)) {
      failures.push(`numeric metric claim "${metric.raw}" was not observed in any tool result`);
    }
  }

  if (failures.length > 0) {
    return { item, ok: false, reason: failures.join("; ") };
  }

  // If the citation carried hard verifiable references and ALL of them matched, it passes.
  if (refs.artifactIds.length > 0 || refs.commitHashes.length > 0 || refs.numericClaims.length > 0) {
    return { item, ok: true, reason: "" };
  }

  const lower = item.toLowerCase();

  // Exact match against pre-seeded Fork-Join branch_findings evidence (merge stage).
  if (ledger.branchEvidence.has(lower)) {
    return { item, ok: true, reason: "" };
  }

  // Tool/service shorthand grounded in actually executed read tools.
  if (matchesServiceToolShorthand(item, ledger)) {
    return { item, ok: true, reason: "" };
  }

  // Direct substring match against observed corpus (minimum 4 chars to avoid trivial hits).
  const observedText = ledger.observedTextLower;
  if (item.length >= 4 && observedText.includes(lower)) {
    return { item, ok: true, reason: "" };
  }

  // Token overlap grounding for descriptive textual evidence claims.
  const tokens = (lower.match(/[a-z0-9]{4,}/g) || []).filter((t) => !STOPWORDS.has(t));
  if (tokens.length > 0) {
    let matched = 0;
    for (const tok of tokens) {
      if (observedText.includes(tok) || ledger.services.has(tok) || ledger.observedTools.has(tok)) {
        matched += 1;
      }
    }
    if (matched / tokens.length >= 0.6) {
      return { item, ok: true, reason: "" };
    }
  }

  return {
    item,
    ok: false,
    reason: `"${item}" could not be traced to any observed tool result in the evidence ledger`,
  };
}

/**
 * Verify an array of cited evidence items against the ledger.
 */
export function verifyCitations(items, ledger) {
  const uniqueItems = [];
  const seen = new Set();
  for (const raw of items) {
    const s = String(raw ?? "").trim();
    if (!s || seen.has(s)) continue;
    seen.add(s);
    uniqueItems.push(s);
  }

  const unverified = [];
  for (const item of uniqueItems) {
    const res = verifyEvidenceItem(item, ledger);
    if (!res.ok) {
      unverified.push(res);
    }
  }

  return {
    checkedCount: uniqueItems.length,
    unverified,
    unverifiedItems: unverified.map((u) => u.item),
  };
}

function collectCitationsFromToolInput(toolName, input) {
  const items = [];
  if (toolName === "submit_branch_finding") {
    if (Array.isArray(input?.evidence)) {
      items.push(...input.evidence);
    }
    if (Array.isArray(input?.artifact_ids)) {
      for (const id of input.artifact_ids) {
        if (typeof id === "string" && id.trim()) {
          items.push(`artifact:${id.trim()}`);
        }
      }
    }
  } else if (toolName === "submit_root_cause_report") {
    if (Array.isArray(input?.cited_evidence)) {
      items.push(...input.cited_evidence);
    }
  }
  return items;
}

function formatObservedReminder(ledger) {
  const parts = [];
  if (ledger.artifactIds.size > 0) {
    parts.push(`artifact_ids=[${[...ledger.artifactIds].join(", ")}]`);
  }
  if (ledger.commits.size > 0) {
    parts.push(`commits=[${[...ledger.commits].slice(0, 8).join(", ")}]`);
  }
  if (ledger.services.size > 0) {
    parts.push(`services=[${[...ledger.services].join(", ")}]`);
  }
  if (ledger.metrics.length > 0) {
    parts.push(`metrics=[${ledger.metrics.slice(-4).join(", ")}]`);
  }
  if (ledger.branchEvidence.size > 0) {
    parts.push(`branch_evidence=[${[...ledger.branchEvidence].slice(0, 6).join(", ")}]`);
  }
  if (parts.length === 0) {
    return "No observed tool outputs recorded yet. Gather evidence using query_logs, query_metrics, or git_recent_commits first.";
  }
  return `Verified observed evidence available: ${parts.join("; ")}.`;
}

/**
 * Return the structured `evidence_verification` metadata object for reports / branch findings.
 */
export function getVerificationSummary(harnessCtx) {
  const v = harnessCtx?.state?.verifier;
  if (!v) return null;
  return {
    status: v.status,
    checked_count: v.checkedCount,
    unverified_items: [...v.unverifiedItems],
    retries: v.retries,
  };
}

/**
 * Create the official Pi SDK ExtensionFactory for Terminal Evidence Verification.
 */
export function createEvidenceVerifierExtension(harnessCtx, overrides = {}) {
  const cfg = resolveVerifierOptions(overrides);
  const ledger = ensureEvidenceLedger(harnessCtx);

  if (!harnessCtx.state.verifier) {
    harnessCtx.state.verifier = {
      maxRetries: cfg.maxRetries,
      retries: 0,
      status: "pending",
      checkedCount: 0,
      unverifiedItems: [],
      lastCheckedTool: null,
      history: [],
    };
  }
  const verifier = harnessCtx.state.verifier;

  return (pi) => {
    pi.on("tool_call", async (event) => {
      const toolName = event?.toolName || "";
      if (!TERMINAL_SUBMIT_TOOLS.has(toolName)) {
        return undefined;
      }

      const citations = collectCitationsFromToolInput(toolName, event?.input || {});
      const { checkedCount, unverified, unverifiedItems } = verifyCitations(citations, ledger);
      verifier.checkedCount = checkedCount;
      verifier.lastCheckedTool = toolName;

      if (unverified.length === 0) {
        const status = verifier.retries > 0 ? "verified_after_retry" : "verified";
        verifier.status = status;
        verifier.unverifiedItems = [];
        verifier.history.push({ tool: toolName, status, checkedCount, unverifiedItems: [] });

        harnessCtx.emitGuardEvent({
          eventType: "evidence_verified",
          guard: "evidence-verifier",
          action: "verify",
          tool: toolName,
          reason: `[evidence-verifier] Verified ${checkedCount} evidence item(s) for "${toolName}" (status=${status}, retries=${verifier.retries}).`,
          extra: {
            status,
            checked_count: checkedCount,
            unverified_items: [],
            retries: verifier.retries,
          },
        });
        return undefined;
      }

      // Unverified evidence detected.
      if (verifier.retries < cfg.maxRetries) {
        verifier.retries += 1;
        verifier.status = "rejected";
        verifier.unverifiedItems = unverifiedItems;
        verifier.history.push({ tool: toolName, status: "rejected", checkedCount, unverifiedItems });

        const failureLines = unverified.map((u) => `- ${u.item}: ${u.reason}`).join("\n");
        const remaining = cfg.maxRetries - verifier.retries;
        const reason = [
          `[evidence-verifier] Blocked "${toolName}": ${unverified.length}/${checkedCount} cited evidence item(s) could not be verified against observed tool results:`,
          failureLines,
          formatObservedReminder(ledger),
          `Please revise and resubmit with strictly observed evidence (retries remaining: ${remaining}).`,
        ].join("\n");

        harnessCtx.emitGuardEvent({
          eventType: "evidence_rejected",
          guard: "evidence-verifier",
          action: "reject",
          tool: toolName,
          reason,
          extra: {
            status: "rejected",
            checked_count: checkedCount,
            unverified_items: unverifiedItems,
            retries: verifier.retries,
            max_retries: cfg.maxRetries,
          },
        });
        return { block: true, reason };
      }

      // Retry budget exhausted: allow settlement marked unverified so we never loop infinitely.
      verifier.status = "unverified";
      verifier.unverifiedItems = unverifiedItems;
      verifier.history.push({ tool: toolName, status: "unverified", checkedCount, unverifiedItems });

      harnessCtx.emitGuardEvent({
        eventType: "evidence_verified",
        guard: "evidence-verifier",
        action: "allow_unverified_after_retries",
        tool: toolName,
        reason: `[evidence-verifier] Retry budget (${cfg.maxRetries}) exhausted for "${toolName}"; allowing settlement marked unverified (items=${unverifiedItems.join(", ")}).`,
        extra: {
          status: "unverified",
          checked_count: checkedCount,
          unverified_items: unverifiedItems,
          retries: verifier.retries,
        },
      });
      return undefined;
    });

    pi.on("tool_result", async (event) => {
      const toolName = event?.toolName || "";
      if (!TERMINAL_SUBMIT_TOOLS.has(toolName) || event?.isError) {
        return undefined;
      }
      const summary = getVerificationSummary(harnessCtx);
      if (!summary) return undefined;

      const nextDetails =
        event?.details && typeof event.details === "object"
          ? { ...event.details, evidence_verification: summary }
          : { evidence_verification: summary };
      return { details: nextDetails };
    });
  };
}
