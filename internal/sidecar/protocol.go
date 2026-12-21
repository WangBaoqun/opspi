package sidecar

import "encoding/json"

// RPCMessage represents a generic NDJSON-RPC 2.0 frame exchanged over stdio.
// A frame with Method != "" and ID == "" is a Notification (e.g. event.emit, session.abort).
// A frame with Method != "" and ID != "" is a Request (e.g. session.run, gateway.exec_tool).
// A frame with Method == "" and ID != "" is a Response.
type RPCMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      string          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type RunBudget struct {
	MaxSteps  int `json:"max_steps"`
	TimeoutMS int `json:"timeout_ms"`
}

type Hypothesis struct {
	BranchName    string `json:"branch_name"`
	Hypothesis    string `json:"hypothesis"`
	TargetService string `json:"target_service"`
}

type TriageResult struct {
	Summary    string       `json:"summary"`
	Hypotheses []Hypothesis `json:"hypotheses"`
}

type EvidenceVerification struct {
	Status          string   `json:"status"`
	CheckedCount    int      `json:"checked_count"`
	UnverifiedItems []string `json:"unverified_items"`
	Retries         int      `json:"retries"`
}

type BranchFinding struct {
	BranchName           string                `json:"branch_name"`
	Hypothesis           string                `json:"hypothesis"`
	TargetService        string                `json:"target_service"`
	Confirmed            bool                  `json:"confirmed"`
	Confidence           float64               `json:"confidence"`
	Summary              string                `json:"summary"`
	Evidence             []string              `json:"evidence,omitempty"`
	ArtifactIDs          []string              `json:"artifact_ids,omitempty"`
	EvidenceVerification *EvidenceVerification `json:"evidence_verification,omitempty"`
	Error                string                `json:"error,omitempty"`
}

type RunParams struct {
	IncidentID     string          `json:"incident_id"`
	AlertName      string          `json:"alert_name"`
	Service        string          `json:"service"`
	Severity       string          `json:"severity"`
	Summary        string          `json:"summary"`
	Branch         string          `json:"branch"`
	Phase          string          `json:"phase"`
	Stage          string          `json:"stage,omitempty"` // "" (full) | "triage" | "investigate_branch" | "merge"
	SidecarMode    string          `json:"sidecar_mode,omitempty"`
	HarnessEnabled *bool           `json:"harness_enabled,omitempty"`
	ScriptScenario string          `json:"script_scenario,omitempty"`
	Hypothesis     *Hypothesis     `json:"hypothesis,omitempty"`
	BranchFindings []BranchFinding `json:"branch_findings,omitempty"`
	Budget         RunBudget       `json:"budget"`
}

type AbortParams struct {
	IncidentID string `json:"incident_id"`
	Reason     string `json:"reason"`
}

type EventPayload struct {
	Seq     int64           `json:"seq"`
	Type    string          `json:"type"` // phase_change | text_delta | tool_call | tool_result | harness_guard | doom_loop_triggered | evidence_verified | evidence_rejected | fork_started | fork_joined | final_report | error
	Branch  string          `json:"branch"`
	Phase   string          `json:"phase,omitempty"`
	Delta   string          `json:"delta,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type ExecToolParams struct {
	IncidentID string          `json:"incident_id"`
	Tool       string          `json:"tool"`
	Risk       string          `json:"risk"` // read_only | write_high_risk
	Args       json.RawMessage `json:"args"`
}
