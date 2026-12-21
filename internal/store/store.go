package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound       = errors.New("resource not found")
	ErrForbidden      = errors.New("tenant does not own this resource")
	ErrAlreadyDecided = errors.New("approval already decided")
)

const (
	StatusPending         = "pending"
	StatusRunning         = "running"
	StatusWaitingApproval = "waiting_approval"
	StatusCompleted       = "completed"
	StatusCancelled       = "cancelled"
	StatusFailed          = "failed"

	ApprovalPending      = "pending"
	ApprovalAutoApproved = "auto_approved"
	ApprovalApproved     = "approved"
	ApprovalRejected     = "rejected"
	ApprovalCancelled    = "cancelled"
	ApprovalExpired      = "expired"
)

func IsActiveIncidentStatus(status string) bool {
	return status == StatusPending || status == StatusRunning || status == StatusWaitingApproval
}

type Incident struct {
	ID               string          `json:"id"`
	TenantID         string          `json:"tenant_id"`
	AlertFingerprint string          `json:"alert_fingerprint"`
	AlertName        string          `json:"alert_name"`
	Service          string          `json:"service"`
	Severity         string          `json:"severity"`
	Summary          string          `json:"summary"`
	Status           string          `json:"status"`
	Phase            string          `json:"phase"`
	ActiveNodeID     *string         `json:"active_node_id,omitempty"`
	TotalTokens      int             `json:"total_tokens"`
	MetricsJSON      json.RawMessage `json:"metrics,omitempty"`
	ResultJSON       json.RawMessage `json:"result,omitempty"`
	ErrorMessage     string          `json:"error_message,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

type SessionNode struct {
	ID             string          `json:"id"`
	IncidentID     string          `json:"incident_id"`
	ParentID       *string         `json:"parent_id,omitempty"`
	BranchName     string          `json:"branch_name"`
	BranchStatus   string          `json:"branch_status"`
	Role           string          `json:"role"`
	ContentJSON    json.RawMessage `json:"content"`
	PinnedEvidence bool            `json:"pinned_evidence"`
	SeqNo          int64           `json:"seq_no"`
	CreatedAt      time.Time       `json:"created_at"`
}

type ToolApproval struct {
	ID             string          `json:"id"`
	IncidentID     string          `json:"incident_id"`
	TenantID       string          `json:"tenant_id"`
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	ArgsJSON       json.RawMessage `json:"args"`
	RiskLevel      string          `json:"risk_level"`
	Status         string          `json:"status"`
	Reviewer       string          `json:"reviewer,omitempty"`
	DecisionReason string          `json:"decision_reason,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	DecidedAt      *time.Time      `json:"decided_at,omitempty"`
}

type ToolArtifact struct {
	ID            string    `json:"id"`
	IncidentID    string    `json:"incident_id"`
	ToolCallID    string    `json:"tool_call_id"`
	SummaryText   string    `json:"summary_text"`
	RawStorageKey string    `json:"raw_storage_key"`
	ByteSize      int       `json:"byte_size"`
	RawContent    string    `json:"raw_content,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

func normalizeListLimit(limit int) int {
	if limit <= 0 {
		return defaultListLimit
	}
	if limit > maxListLimit {
		return maxListLimit
	}
	return limit
}

type Store interface {
	CreateOrReuseActiveIncident(ctx context.Context, inc Incident) (Incident, bool, error)
	GetIncident(ctx context.Context, tenantID, id string) (Incident, error)
	ListIncidents(ctx context.Context, tenantID string, limit int) ([]Incident, error)
	ListActiveIncidents(ctx context.Context) ([]Incident, error)
	UpdateIncidentState(ctx context.Context, id, status, phase string, activeNodeID *string, resultJSON json.RawMessage, errMsg string) error
	UpdateIncidentMetrics(ctx context.Context, id string, totalTokens int, metricsJSON json.RawMessage) error

	AppendSessionNode(ctx context.Context, node SessionNode) (SessionNode, error)
	ListSessionNodes(ctx context.Context, tenantID, incidentID string) ([]SessionNode, error)
	UpdateBranchStatus(ctx context.Context, incidentID, branchName, branchStatus string) error

	CreateApproval(ctx context.Context, a ToolApproval) (ToolApproval, error)
	GetApproval(ctx context.Context, tenantID, id string) (ToolApproval, error)
	ListApprovalsByIncident(ctx context.Context, tenantID, incidentID string) ([]ToolApproval, error)
	ListPendingApprovals(ctx context.Context) ([]ToolApproval, error)
	DecideApproval(ctx context.Context, tenantID, id, status, reviewer, reason string) (ToolApproval, error)
	CancelPendingApprovals(ctx context.Context, incidentID, reason string) ([]ToolApproval, error)

	SaveArtifact(ctx context.Context, a ToolArtifact, rawContent string) (ToolArtifact, error)
	GetArtifact(ctx context.Context, tenantID, incidentID, artifactID string) (ToolArtifact, error)

	Close() error
}
