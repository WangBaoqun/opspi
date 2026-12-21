/**
 * Week 3 Pi Extension Skeleton: Artifact Offloading & Evidence Pinning.
 *
 * Intercepts large tool outputs (> MAX_INLINE_BYTES), offloads raw payload to Go storage,
 * and keeps only a compact summary + artifact_id in the LLM context window.
 */

const MAX_INLINE_BYTES = 2048;

export interface OffloadResult {
  offloaded: boolean;
  inlineText: string;
  artifactId?: string;
}

export function offloadLargeOutput(
  toolName: string,
  rawText: string,
  persistArtifact: (raw: string) => string,
): OffloadResult {
  const byteLen = Buffer.byteLength(rawText, "utf8");
  if (byteLen <= MAX_INLINE_BYTES) {
    return { offloaded: false, inlineText: rawText };
  }

  const artifactId = persistArtifact(rawText);
  const preview = rawText.slice(0, 600);
  const inlineText = [
    `[Artifact Offloaded] tool=${toolName}, original_bytes=${byteLen}, artifact_id=${artifactId}`,
    `Preview (first 600 chars):`,
    preview,
    `... (Use read_artifact(artifact_id="${artifactId}") if deeper inspection is needed.)`,
  ].join("\n");

  return { offloaded: true, inlineText, artifactId };
}
