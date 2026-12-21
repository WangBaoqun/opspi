package store

import "encoding/json"

// StageMetrics captures token, step, duration, and Harness guard stats for one Sidecar stage execution.
type StageMetrics struct {
	Stage              string `json:"stage,omitempty"`
	Branch             string `json:"branch,omitempty"`
	Status             string `json:"status,omitempty"` // completed | failed | cancelled
	InputTokens        int    `json:"input_tokens"`
	OutputTokens       int    `json:"output_tokens"`
	CacheReadTokens    int    `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens   int    `json:"cache_write_tokens,omitempty"`
	CacheTokens        int    `json:"cache_tokens"`
	TotalTokens        int    `json:"total_tokens"`
	LLMTurns           int    `json:"llm_turns"`
	ToolCalls          int    `json:"tool_calls"`
	DurationMS         int64  `json:"duration_ms"`
	HarnessGuardCount  int    `json:"harness_guard_count,omitempty"`
	PhaseGateBlocks    int    `json:"phase_gate_blocks,omitempty"`
	DoomLoopCount      int    `json:"doom_loop_count,omitempty"`
	DoomLoopBreaks     int    `json:"doom_loop_breaks,omitempty"`
	EvidenceRejections int    `json:"evidence_rejections,omitempty"`
	CompactionGuards   int    `json:"compaction_guards,omitempty"`
	TruncatedResults   int    `json:"truncated_results,omitempty"`
}

// IncidentMetrics holds the aggregated cost, latency, and Harness metrics across
// an entire Incident (triage + all parallel investigate branches + merge).
type IncidentMetrics struct {
	InputTokens           int            `json:"input_tokens"`
	OutputTokens          int            `json:"output_tokens"`
	CacheReadTokens       int            `json:"cache_read_tokens"`
	CacheWriteTokens      int            `json:"cache_write_tokens"`
	CacheTokens           int            `json:"cache_tokens"`
	TotalTokens           int            `json:"total_tokens"`
	LLMTurns              int            `json:"llm_turns"`
	ToolCalls             int            `json:"tool_calls"`
	TotalDurationMS       int64          `json:"total_duration_ms"`
	TriageDurationMS      int64          `json:"triage_duration_ms"`
	InvestigateDurationMS int64          `json:"investigate_duration_ms"`
	MergeDurationMS       int64          `json:"merge_duration_ms"`
	HarnessGuardCount     int            `json:"harness_guard_count"`
	PhaseGateBlocks       int            `json:"phase_gate_blocks"`
	DoomLoopCount         int            `json:"doom_loop_count"`
	DoomLoopBreaks        int            `json:"doom_loop_breaks"`
	EvidenceRejections    int            `json:"evidence_rejections"`
	CompactionGuards      int            `json:"compaction_guards"`
	TruncatedResults      int            `json:"truncated_results"`
	Stages                []StageMetrics `json:"stages,omitempty"`
}

// MarshalMetrics encodes IncidentMetrics as JSON for persistence.
func MarshalMetrics(m IncidentMetrics) json.RawMessage {
	raw, err := json.Marshal(m)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return raw
}

// ParseMetrics safely decodes metrics JSON, returning nil for empty/null/legacy records.
func ParseMetrics(raw json.RawMessage) *IncidentMetrics {
	if len(raw) == 0 {
		return nil
	}
	s := string(raw)
	if s == "null" || s == "{}" {
		return nil
	}
	var m IncidentMetrics
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return &m
}

// NormalizeMetricsJSON converts empty/null JSON to nil so legacy records omit empty fields cleanly.
func NormalizeMetricsJSON(raw []byte) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	s := string(raw)
	if s == "null" || s == "{}" {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}
