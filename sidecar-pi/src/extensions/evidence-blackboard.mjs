/**
 * OpsPi Evidence Observation Ledger, Blackboard & Compaction Guard Extension.
 *
 * Hooks:
 * 1. `tool_result`: Extracts and pins verifiable observations (artifact_ids, anomaly log snippets,
 *    numeric metrics, service names, commit/deploy hashes & messages) into `harnessCtx.state.evidence`.
 *    Safeguards oversized non-offloaded Sidecar-side tool results (> MAX_INLINE_BYTES) with safe
 *    truncation preserving preview + pinned highlights.
 * 2. `session_before_compact`: Preserves and injects the pinned Evidence Blackboard summary across
 *    context compaction, and guards against empty summaries / budget failures with a safe fallback.
 * 3. `context`: Repairs any empty or blackboard-less `compactionSummary` message before LLM calls.
 * 4. `session_compact_failed`: Emits a structured harness event if compaction fails externally.
 */

export const DEFAULT_MAX_INLINE_BYTES = 2048;
export const DEFAULT_MAX_SUMMARY_BYTES = 2048;
export const BLACKBOARD_MARKER = "[Evidence Blackboard]";

const SUBMIT_TOOLS = new Set([
  "submit_triage_hypotheses",
  "submit_branch_finding",
  "submit_root_cause_report",
]);

const ANOMALY_KEYWORDS = [
  "ERROR",
  "WARN",
  "SLOW_SQL",
  "PANIC",
  "TIMEOUT",
  "EXHAUSTED",
  "EXCEPTION",
  "FAIL",
  "OOM",
  "5XX",
  "DEGRADED",
];

const ARTIFACT_PREFIX_RE = /artifact:([a-zA-Z0-9._-]+)/gi;
const ARTIFACT_TOKEN_RE = /\b(art[-_][a-zA-Z0-9_-]{3,})\b/gi;
const PREFIXED_COMMIT_RE = /(?:recent_commit|commit|sha|rev)[_:\s-]+([0-9a-f]{7,40})\b/gi;
const STANDALONE_HEX_RE = /\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])[0-9a-f]{7,40}\b/gi;
const NUMBER_RE = /\b\d+(?:\.\d+)?\b/g;

const NUMERIC_METRIC_KEYS = new Set([
  "avg_latency_ms",
  "p50_latency_ms",
  "p95_latency_ms",
  "p99_latency_ms",
  "latency_ms",
  "latency",
  "duration_ms",
  "error_count",
  "errors",
  "error_rate",
  "qps",
  "rps",
  "status_code",
  "revision",
  "total_bytes",
  "original_bytes",
  "pool_used",
  "pool_max",
  "timeouts",
  "timeout_ms",
]);

function parsePositiveInt(value, fallback) {
  const n = Number.parseInt(String(value ?? ""), 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function byteLength(str) {
  return Buffer.byteLength(str || "", "utf8");
}

function extractTextFromContent(content) {
  if (!Array.isArray(content)) return String(content ?? "");
  return content
    .filter((part) => part && part.type === "text" && typeof part.text === "string")
    .map((part) => part.text)
    .join("\n");
}

function safeParseJSON(text) {
  if (typeof text !== "string" || !text.trim()) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

/**
 * Create a fresh structured Evidence Observation Ledger.
 */
export function createEvidenceLedger(branchFindings = []) {
  const ledger = {
    entries: [],
    artifactIds: new Set(),
    commits: new Set(),
    commitDetails: new Map(),
    anomalies: [],
    metrics: [],
    services: new Set(),
    observedTools: new Set(),
    observedToolsByService: new Map(),
    observedNumbers: new Set(),
    observedTextParts: [],
    branchFindings: [],
    branchEvidence: new Set(),
    truncatedCount: 0,
    compactionCount: 0,
    lastCompactionSummary: "",
    get observedTextLower() {
      return this.observedTextParts.join("\n").toLowerCase();
    },
  };

  if (Array.isArray(branchFindings) && branchFindings.length > 0) {
    recordBranchFindings(ledger, branchFindings);
  }
  return ledger;
}

function isLedgerObject(val) {
  return (
    val &&
    typeof val === "object" &&
    !Array.isArray(val) &&
    Array.isArray(val.entries) &&
    val.artifactIds instanceof Set &&
    val.commits instanceof Set
  );
}

/**
 * Ensure `harnessCtx.state.evidence` is a valid Evidence Ledger object.
 * Safely upgrades legacy array/null initializers while preserving any pre-seeded entries.
 */
export function ensureEvidenceLedger(harnessCtx) {
  if (isLedgerObject(harnessCtx.state.evidence)) {
    // Idempotently seed branchFindings if they weren't seeded yet.
    if (
      Array.isArray(harnessCtx.branchFindings) &&
      harnessCtx.branchFindings.length > 0 &&
      harnessCtx.state.evidence.branchFindings.length === 0
    ) {
      recordBranchFindings(harnessCtx.state.evidence, harnessCtx.branchFindings);
    }
    return harnessCtx.state.evidence;
  }

  const ledger = createEvidenceLedger(harnessCtx.branchFindings);
  if (Array.isArray(harnessCtx.state.evidence)) {
    for (const item of harnessCtx.state.evidence) {
      if (typeof item === "string" && item.trim()) {
        appendObservedText(ledger, item);
        extractAndPinTokens(ledger, item);
        ledger.entries.push({ kind: "seed", text: item });
      }
    }
  }
  harnessCtx.state.evidence = ledger;
  return ledger;
}

function appendObservedText(ledger, text) {
  if (typeof text !== "string" || !text.trim()) return;
  // Cap total retained raw corpus to prevent unbounded memory growth.
  const maxEntryChars = 4096;
  const clipped = text.length > maxEntryChars ? text.slice(0, maxEntryChars) : text;
  ledger.observedTextParts.push(clipped);
  if (ledger.observedTextParts.length > 64) {
    ledger.observedTextParts.shift();
  }
  const nums = text.match(NUMBER_RE);
  if (nums) {
    for (const num of nums) {
      ledger.observedNumbers.add(num);
    }
  }
}

function pushUnique(arr, value, maxLen = 24) {
  const s = String(value ?? "").trim();
  if (!s) return;
  if (arr.includes(s)) return;
  arr.push(s);
  if (arr.length > maxLen) {
    arr.shift();
  }
}

function recordServiceTool(ledger, service, toolName) {
  const svc = String(service ?? "").trim().toLowerCase();
  if (!svc) return;
  ledger.services.add(svc);
  if (toolName) {
    let set = ledger.observedToolsByService.get(svc);
    if (!set) {
      set = new Set();
      ledger.observedToolsByService.set(svc, set);
    }
    set.add(toolName);
  }
}

/**
 * Extract anomaly log lines/snippets matching SRE error indicators.
 */
export function extractAnomalyHighlights(raw, maxLines = 8) {
  const text = typeof raw === "string" ? raw : JSON.stringify(raw ?? "");
  const out = [];
  const seen = new Set();
  const segments = text.split(/[\n\r"]+/);
  for (const seg of segments) {
    const trimmed = seg.trim();
    if (trimmed.length < 10) continue;
    const upper = trimmed.toUpperCase();
    if (!ANOMALY_KEYWORDS.some((kw) => upper.includes(kw))) continue;
    const snippet = trimmed.length > 220 ? `${trimmed.slice(0, 220)}...` : trimmed;
    if (seen.has(snippet)) continue;
    seen.add(snippet);
    out.push(snippet);
    if (out.length >= maxLines) break;
  }
  return out;
}

/**
 * Extract artifact IDs and commit hashes from arbitrary text.
 */
export function extractObservationTokens(text) {
  const artifactIds = new Set();
  const commitHashes = new Set();
  const s = String(text ?? "");

  let stripped = s.replace(ARTIFACT_PREFIX_RE, (_m, id) => {
    artifactIds.add(id);
    return " ";
  });
  stripped = stripped.replace(ARTIFACT_TOKEN_RE, (_m, id) => {
    artifactIds.add(id);
    return " ";
  });

  stripped.replace(PREFIXED_COMMIT_RE, (_m, sha) => {
    commitHashes.add(sha.toLowerCase());
    return " ";
  });
  stripped.replace(STANDALONE_HEX_RE, (sha) => {
    commitHashes.add(sha.toLowerCase());
    return " ";
  });

  return {
    artifactIds: [...artifactIds],
    commitHashes: [...commitHashes],
  };
}

function extractAndPinTokens(ledger, text, { allowStandaloneHex = false } = {}) {
  const s = String(text ?? "");
  let stripped = s.replace(ARTIFACT_PREFIX_RE, (_m, id) => {
    ledger.artifactIds.add(id);
    return " ";
  });
  stripped = stripped.replace(ARTIFACT_TOKEN_RE, (_m, id) => {
    ledger.artifactIds.add(id);
    return " ";
  });
  stripped.replace(PREFIXED_COMMIT_RE, (_m, sha) => {
    ledger.commits.add(sha.toLowerCase());
    return " ";
  });
  if (allowStandaloneHex) {
    stripped.replace(STANDALONE_HEX_RE, (sha) => {
      ledger.commits.add(sha.toLowerCase());
      return " ";
    });
  }
}

function collectMetricsFromObject(obj, service, ledger, depth = 0) {
  if (!obj || typeof obj !== "object" || depth > 3) return;
  if (Array.isArray(obj)) {
    for (const item of obj) {
      collectMetricsFromObject(item, service, ledger, depth + 1);
    }
    return;
  }

  const localService = typeof obj.service === "string" && obj.service ? obj.service : service;
  if (localService) {
    ledger.services.add(localService.toLowerCase());
  }

  for (const [k, v] of Object.entries(obj)) {
    if (typeof v === "number" && Number.isFinite(v)) {
      ledger.observedNumbers.add(String(v));
      if (NUMERIC_METRIC_KEYS.has(k.toLowerCase())) {
        const entry = `${localService || "service"}.${k}=${v}`;
        pushUnique(ledger.metrics, entry, 24);
      }
    } else if (typeof v === "string" && k === "commit" && /^[0-9a-f]{7,40}$/i.test(v)) {
      const sha = v.toLowerCase();
      ledger.commits.add(sha);
      ledger.commitDetails.set(sha, {
        commit: sha,
        service: localService || "",
        revision: obj.revision,
        message: typeof obj.message === "string" ? obj.message : "",
      });
    } else if (v && typeof v === "object") {
      collectMetricsFromObject(v, localService, ledger, depth + 1);
    }
  }
}

/**
 * Pre-seed pinned evidence from Fork-Join `branch_findings` passed into the `merge` stage.
 */
export function recordBranchFindings(ledger, branchFindings) {
  if (!Array.isArray(branchFindings)) return;
  for (const f of branchFindings) {
    if (!f || typeof f !== "object") continue;
    const branch = f.branch_name || f.branch || "unknown";
    const service = f.target_service || f.service || "";
    const summary = f.summary || "";
    const confirmed = f.confirmed === true;

    ledger.branchFindings.push({
      branch,
      service,
      confirmed,
      confidence: f.confidence,
      summary,
      evidence: Array.isArray(f.evidence) ? [...f.evidence] : [],
      artifact_ids: Array.isArray(f.artifact_ids) ? [...f.artifact_ids] : [],
    });

    if (service) {
      recordServiceTool(ledger, service, "branch_finding");
    }
    ledger.observedTools.add("branch_finding");
    if (summary) {
      appendObservedText(ledger, summary);
      extractAndPinTokens(ledger, summary);
    }
    if (typeof f.confidence === "number" && Number.isFinite(f.confidence)) {
      ledger.observedNumbers.add(String(f.confidence));
    }

    if (Array.isArray(f.artifact_ids)) {
      for (const id of f.artifact_ids) {
        if (typeof id === "string" && id.trim()) {
          ledger.artifactIds.add(id.trim());
          ledger.branchEvidence.add(`artifact:${id.trim()}`.toLowerCase());
          ledger.branchEvidence.add(id.trim().toLowerCase());
        }
      }
    }

    if (Array.isArray(f.evidence)) {
      for (const ev of f.evidence) {
        if (typeof ev !== "string" || !ev.trim()) continue;
        const clean = ev.trim();
        ledger.branchEvidence.add(clean.toLowerCase());
        appendObservedText(ledger, clean);
        extractAndPinTokens(ledger, clean, { allowStandaloneHex: true });
      }
    }

    ledger.entries.push({
      kind: "branch_finding",
      source: "branch_findings",
      branch,
      service,
      confirmed,
      summary: summary.slice(0, 200),
    });
  }
}

/**
 * Extract and pin verifiable observations from a `tool_result` event into the ledger.
 */
export function recordToolObservation(ledger, { toolName = "", input = {}, details = undefined, text = "", isError = false }) {
  if (!toolName || SUBMIT_TOOLS.has(toolName)) return null;

  ledger.observedTools.add(toolName);
  const parsed = details && typeof details === "object" ? details : safeParseJSON(text);
  const service =
    (input && typeof input.service === "string" && input.service) ||
    (input && typeof input.deployment === "string" && input.deployment) ||
    (parsed && typeof parsed.service === "string" && parsed.service) ||
    (parsed && typeof parsed.target === "string" && parsed.target) ||
    "";

  if (service) {
    recordServiceTool(ledger, service, toolName);
  }

  const rawText = text || (parsed ? JSON.stringify(parsed) : "");
  appendObservedText(ledger, rawText);

  if (isError) {
    const errSnippet = rawText.slice(0, 220);
    pushUnique(ledger.anomalies, `${toolName}: ERROR ${errSnippet}`, 24);
    const entry = { kind: "tool_error", tool: toolName, service, snippet: errSnippet };
    ledger.entries.push(entry);
    return entry;
  }

  // Extract artifact_id from offloaded results or read_artifact calls.
  if (parsed && typeof parsed.artifact_id === "string" && parsed.artifact_id.trim()) {
    ledger.artifactIds.add(parsed.artifact_id.trim());
  }
  if (input && typeof input.artifact_id === "string" && input.artifact_id.trim()) {
    ledger.artifactIds.add(input.artifact_id.trim());
  }

  // Extract anomaly highlights from gateway offloading metadata and raw text.
  const highlights = [];
  if (parsed && Array.isArray(parsed.anomaly_highlights)) {
    for (const h of parsed.anomaly_highlights) {
      if (typeof h === "string" && h.trim()) {
        pushUnique(ledger.anomalies, h, 24);
        highlights.push(h);
      }
    }
  }
  const extractedHighlights = extractAnomalyHighlights(
    parsed && typeof parsed.chunk === "string" ? parsed.chunk : rawText,
    6,
  );
  for (const h of extractedHighlights) {
    pushUnique(ledger.anomalies, h, 24);
    if (!highlights.includes(h)) highlights.push(h);
  }

  // Extract commits & deploy history.
  if (parsed && Array.isArray(parsed.recent_deploys)) {
    for (const dep of parsed.recent_deploys) {
      if (!dep || typeof dep !== "object") continue;
      if (typeof dep.commit === "string" && dep.commit.trim()) {
        const sha = dep.commit.trim().toLowerCase();
        ledger.commits.add(sha);
        ledger.commitDetails.set(sha, {
          commit: sha,
          service: dep.service || "",
          revision: dep.revision,
          message: dep.message || "",
        });
      }
      if (dep.service) {
        ledger.services.add(String(dep.service).toLowerCase());
      }
      if (dep.message) {
        appendObservedText(ledger, `${dep.commit || ""} ${dep.service || ""} ${dep.message}`);
      }
      if (typeof dep.revision === "number") {
        ledger.observedNumbers.add(String(dep.revision));
      }
    }
  }

  // Collect structured metrics and nested commits/numbers.
  if (parsed) {
    collectMetricsFromObject(parsed, service, ledger);
  }

  // Only scan free text for artifact IDs and explicitly prefixed commits so noise doesn't pollute commits.
  extractAndPinTokens(ledger, rawText, { allowStandaloneHex: false });

  const entry = {
    kind: toolName === "git_recent_commits" ? "deploy_history" : parsed?.offloaded ? "offloaded_artifact" : "tool_observation",
    tool: toolName,
    service,
    artifact_id: parsed?.artifact_id || "",
    highlights_count: highlights.length,
    offloaded: Boolean(parsed?.offloaded),
  };
  ledger.entries.push(entry);
  return entry;
}

/**
 * Scan session messages or entries (e.g. during compaction) for any tool results not yet captured.
 */
function ingestSessionEntries(ledger, messages = [], branchEntries = []) {
  const handleMessage = (msg) => {
    if (!msg || typeof msg !== "object") return;
    if (msg.role === "toolResult") {
      const toolName = msg.toolName || "";
      const text = extractTextFromContent(msg.content);
      const alreadyHas =
        toolName &&
        ledger.entries.some((e) => e.tool === toolName && e.artifact_id && text.includes(e.artifact_id));
      if (!alreadyHas) {
        recordToolObservation(ledger, {
          toolName,
          input: {},
          details: msg.details,
          text,
          isError: msg.isError === true,
        });
      }
    }
  };

  if (Array.isArray(messages)) {
    for (const msg of messages) handleMessage(msg);
  }
  if (Array.isArray(branchEntries)) {
    for (const entry of branchEntries) {
      if (entry && entry.type === "message" && entry.message) {
        handleMessage(entry.message);
      }
    }
  }
}

/**
 * Build a compact, deterministic markdown summary of the pinned Evidence Blackboard.
 */
export function formatBlackboardSummary(ledger, maxBytes = DEFAULT_MAX_SUMMARY_BYTES) {
  const lines = [BLACKBOARD_MARKER];
  lines.push(`Pinned observations: ${ledger.entries.length} | Services: ${[...ledger.services].join(", ") || "none"}`);

  if (ledger.artifactIds.size > 0) {
    lines.push(`Artifacts: ${[...ledger.artifactIds].join(", ")}`);
  }
  if (ledger.commits.size > 0) {
    const commitParts = [...ledger.commits].slice(0, 8).map((sha) => {
      const d = ledger.commitDetails.get(sha);
      if (d && (d.service || d.message)) {
        const msg = d.message ? `: ${d.message.slice(0, 72)}` : "";
        return `${sha}${d.service ? ` (${d.service})` : ""}${msg}`;
      }
      return sha;
    });
    lines.push(`Commits: ${commitParts.join("; ")}`);
  }
  if (ledger.metrics.length > 0) {
    lines.push(`Metrics: ${ledger.metrics.slice(-8).join(", ")}`);
  }
  if (ledger.anomalies.length > 0) {
    lines.push("Anomaly Highlights:");
    for (const h of ledger.anomalies.slice(0, 6)) {
      lines.push(`- ${h.slice(0, 180)}`);
    }
  }
  if (ledger.branchFindings.length > 0) {
    lines.push("Branch Findings:");
    for (const f of ledger.branchFindings.slice(0, 4)) {
      const ev = f.evidence.length > 0 ? ` [evidence: ${f.evidence.join(", ")}]` : "";
      lines.push(`- ${f.branch} (${f.service}, confirmed=${f.confirmed}): ${String(f.summary).slice(0, 140)}${ev}`);
    }
  }

  let out = lines.join("\n");
  if (byteLength(out) > maxBytes) {
    // Hard byte budget guard keeping essential header, artifacts, and commits.
    const compactLines = [
      BLACKBOARD_MARKER,
      `Pinned: ${ledger.entries.length} | Services: ${[...ledger.services].join(", ") || "none"}`,
    ];
    if (ledger.artifactIds.size > 0) {
      compactLines.push(`Artifacts: ${[...ledger.artifactIds].slice(0, 8).join(", ")}`);
    }
    if (ledger.commits.size > 0) {
      compactLines.push(`Commits: ${[...ledger.commits].slice(0, 8).join(", ")}`);
    }
    if (ledger.anomalies.length > 0) {
      compactLines.push(`Top Anomaly: ${ledger.anomalies[0].slice(0, 140)}`);
    }
    out = compactLines.join("\n");
    if (byteLength(out) > maxBytes) {
      out = out.slice(0, Math.max(64, maxBytes - 3)) + "...";
    }
  }
  return out;
}

function buildTruncatedPayload(toolName, rawText, parsed, maxInlineBytes, highlights) {
  const originalBytes = byteLength(rawText);
  const previewBudget = Math.max(120, Math.min(480, Math.floor(maxInlineBytes * 0.4)));
  const preview = rawText.slice(0, previewBudget);
  const payload = {
    truncated: true,
    truncated_by: "evidence-blackboard",
    tool: toolName,
    original_bytes: originalBytes,
    max_inline_bytes: maxInlineBytes,
    ...(parsed && typeof parsed.artifact_id === "string" ? { artifact_id: parsed.artifact_id } : {}),
    ...(parsed && typeof parsed.service === "string" ? { service: parsed.service } : {}),
    anomaly_highlights: highlights.slice(0, 4).map((h) => (h.length > 160 ? `${h.slice(0, 160)}...` : h)),
    preview,
    hint: `Tool output (${originalBytes} bytes) exceeded sidecar inline limit (${maxInlineBytes} bytes). Key observations are pinned in the Evidence Blackboard.`,
  };

  let serialized = JSON.stringify(payload);
  while (byteLength(serialized) > maxInlineBytes && payload.preview.length > 48) {
    payload.preview = payload.preview.slice(0, Math.floor(payload.preview.length * 0.6));
    serialized = JSON.stringify(payload);
  }
  while (byteLength(serialized) > maxInlineBytes && payload.anomaly_highlights.length > 0) {
    payload.anomaly_highlights.pop();
    serialized = JSON.stringify(payload);
  }
  return { payload, serialized };
}

function snapshotBlackboard(ledger) {
  return {
    entries_count: ledger.entries.length,
    artifact_ids: [...ledger.artifactIds],
    commits: [...ledger.commits],
    services: [...ledger.services],
    anomalies_count: ledger.anomalies.length,
    metrics_count: ledger.metrics.length,
    branch_findings_count: ledger.branchFindings.length,
    truncated_count: ledger.truncatedCount,
    compaction_count: ledger.compactionCount,
  };
}

/**
 * Create the official Pi SDK ExtensionFactory for Evidence Blackboard & Compaction Guard.
 */
export function createEvidenceBlackboardExtension(harnessCtx, overrides = {}) {
  const maxInlineBytes = parsePositiveInt(
    overrides.maxInlineBytes ?? process.env.OPSPI_MAX_INLINE_BYTES,
    DEFAULT_MAX_INLINE_BYTES,
  );
  const maxSummaryBytes = parsePositiveInt(
    overrides.maxSummaryBytes ?? process.env.OPSPI_COMPACT_SUMMARY_MAX_BYTES,
    DEFAULT_MAX_SUMMARY_BYTES,
  );
  const ledger = ensureEvidenceLedger(harnessCtx);

  return (pi) => {
    pi.on("tool_result", async (event) => {
      const toolName = event?.toolName || "";
      if (!toolName || SUBMIT_TOOLS.has(toolName)) {
        return undefined;
      }

      const rawText = extractTextFromContent(event?.content);
      const parsed = event?.details && typeof event.details === "object" ? event.details : safeParseJSON(rawText);

      // 1. Always pin full verifiable observations BEFORE any inline truncation.
      recordToolObservation(ledger, {
        toolName,
        input: event?.input || {},
        details: parsed,
        text: rawText,
        isError: event?.isError === true,
      });

      // 2. Safeguard oversized Sidecar-side tool results not already offloaded by Go Gateway.
      const originalBytes = byteLength(rawText);
      const alreadyOffloaded = Boolean(parsed && parsed.offloaded === true);
      if (!alreadyOffloaded && originalBytes > maxInlineBytes) {
        const highlights = extractAnomalyHighlights(rawText, 6);
        const { payload, serialized } = buildTruncatedPayload(toolName, rawText, parsed, maxInlineBytes, highlights);
        ledger.truncatedCount += 1;
        harnessCtx.emitGuardEvent({
          eventType: "harness_guard",
          guard: "evidence-blackboard",
          action: "truncate_result",
          tool: toolName,
          reason: `[evidence-blackboard] Truncated oversized "${toolName}" result (${originalBytes} -> ${byteLength(serialized)} bytes; pinned ${highlights.length} highlight(s)).`,
          extra: {
            original_bytes: originalBytes,
            truncated_bytes: byteLength(serialized),
            max_inline_bytes: maxInlineBytes,
            highlights_count: highlights.length,
          },
        });
        return {
          content: [{ type: "text", text: serialized }],
          details: payload,
        };
      }

      return undefined;
    });

    pi.on("session_before_compact", async (event) => {
      const prep = event?.preparation || {};
      ingestSessionEntries(ledger, prep.messagesToSummarize, event?.branchEntries);

      const previousSummary = typeof prep.previousSummary === "string" ? prep.previousSummary.trim() : "";
      const incomingSummary = typeof event?.summary === "string" ? event.summary.trim() : "";
      const baseSummary = previousSummary || incomingSummary;
      const blackboardSummary = formatBlackboardSummary(ledger, maxSummaryBytes);

      const emptyBase = baseSummary.length === 0;
      const hasPinned =
        ledger.entries.length > 0 ||
        ledger.artifactIds.size > 0 ||
        ledger.commits.size > 0 ||
        ledger.anomalies.length > 0 ||
        ledger.branchFindings.length > 0;

      // Guard against empty summaries, tight budgets, or losing pinned Evidence Blackboard state.
      let finalSummary;
      let fallbackUsed = false;
      if (emptyBase) {
        fallbackUsed = true;
        const msgCount = Array.isArray(prep.messagesToSummarize) ? prep.messagesToSummarize.length : 0;
        const fallbackHeader = hasPinned
          ? `Compaction fallback summary (preserved from pinned Evidence Blackboard across ${msgCount} message(s)).`
          : `Compaction fallback summary (${msgCount} message(s) summarized; no pinned observations yet).`;
        finalSummary = `${fallbackHeader}\n\n${blackboardSummary}`;
      } else if (baseSummary.includes(BLACKBOARD_MARKER)) {
        finalSummary = `${baseSummary.split(BLACKBOARD_MARKER)[0].trim()}\n\n${blackboardSummary}`.trim();
      } else {
        finalSummary = `${baseSummary}\n\n${blackboardSummary}`;
      }

      if (byteLength(finalSummary) > maxSummaryBytes && maxSummaryBytes >= 256) {
        const bbBytes = byteLength(blackboardSummary);
        const remaining = Math.max(0, maxSummaryBytes - bbBytes - 4);
        if (remaining > 60 && !emptyBase) {
          finalSummary = `${baseSummary.slice(0, remaining)}...\n\n${blackboardSummary}`;
        } else {
          fallbackUsed = true;
          finalSummary = blackboardSummary;
        }
      }

      ledger.compactionCount += 1;
      ledger.lastCompactionSummary = finalSummary;

      harnessCtx.emitGuardEvent({
        eventType: "harness_guard",
        guard: "evidence-blackboard",
        action: fallbackUsed ? "compact_fallback" : "compact_guard",
        tool: "session_before_compact",
        reason: fallbackUsed
          ? `[evidence-blackboard] Guarded empty/budget-tight compaction with pinned Evidence Blackboard fallback (artifacts=${ledger.artifactIds.size}, commits=${ledger.commits.size}, anomalies=${ledger.anomalies.length}).`
          : `[evidence-blackboard] Injected pinned Evidence Blackboard into compaction summary (artifacts=${ledger.artifactIds.size}, commits=${ledger.commits.size}, anomalies=${ledger.anomalies.length}).`,
        extra: {
          compaction_reason: event?.reason || "unknown",
          fallback_used: fallbackUsed,
          tokens_before: prep.tokensBefore || 0,
          pinned_entries: ledger.entries.length,
          artifact_ids: [...ledger.artifactIds],
          commits: [...ledger.commits],
          anomalies_count: ledger.anomalies.length,
        },
      });

      if (!prep.firstKeptEntryId) {
        return undefined;
      }

      return {
        compaction: {
          summary: finalSummary,
          firstKeptEntryId: prep.firstKeptEntryId,
          tokensBefore: prep.tokensBefore || 0,
          details: {
            readFiles: [],
            modifiedFiles: [],
            evidenceBlackboard: snapshotBlackboard(ledger),
          },
        },
      };
    });

    pi.on("session_compact_failed", async (event) => {
      harnessCtx.emitGuardEvent({
        eventType: "harness_guard",
        guard: "evidence-blackboard",
        action: "compact_failed",
        tool: "session_compact_failed",
        reason: `[evidence-blackboard] Compaction failed (${event?.errorMessage || "aborted"}); pinned Evidence Blackboard remains intact in memory (entries=${ledger.entries.length}).`,
        extra: {
          compaction_reason: event?.reason || "unknown",
          aborted: Boolean(event?.aborted),
          pinned_entries: ledger.entries.length,
        },
      });
      return undefined;
    });

    pi.on("context", async (event) => {
      const messages = event?.messages;
      if (!Array.isArray(messages) || messages.length === 0) {
        return undefined;
      }

      let modified = false;
      const hasPinned =
        ledger.entries.length > 0 ||
        ledger.artifactIds.size > 0 ||
        ledger.commits.size > 0 ||
        ledger.anomalies.length > 0;

      const updated = messages.map((msg) => {
        if (!msg || msg.role !== "compactionSummary") return msg;
        const summary = typeof msg.summary === "string" ? msg.summary.trim() : "";
        const needsRepair = summary.length === 0 || (hasPinned && !summary.includes(BLACKBOARD_MARKER));
        if (!needsRepair) return msg;

        modified = true;
        const bb = formatBlackboardSummary(ledger, maxSummaryBytes);
        const repaired = summary.length === 0 ? bb : `${summary}\n\n${bb}`;
        return { ...msg, summary: repaired };
      });

      if (modified) {
        harnessCtx.emitGuardEvent({
          eventType: "harness_guard",
          guard: "evidence-blackboard",
          action: "context_repair",
          tool: "context",
          reason: `[evidence-blackboard] Repaired compaction summary in context with pinned Evidence Blackboard (artifacts=${ledger.artifactIds.size}, commits=${ledger.commits.size}).`,
          extra: {
            artifact_ids: [...ledger.artifactIds],
            commits: [...ledger.commits],
          },
        });
        return { messages: updated };
      }

      return undefined;
    });
  };
}
