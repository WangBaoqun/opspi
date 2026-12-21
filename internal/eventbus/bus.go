package eventbus

import (
	"context"
	"encoding/json"
)

// StreamEvent is a fine-grained event stored in Redis Stream (or MemoryBus)
// for real-time SSE delivery and Last-Event-ID reconnection replay.
type StreamEvent struct {
	ID         string          `json:"id"`
	IncidentID string          `json:"incident_id"`
	Type       string          `json:"type"`
	Branch     string          `json:"branch,omitempty"`
	Phase      string          `json:"phase,omitempty"`
	Delta      string          `json:"delta,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Terminal   bool            `json:"terminal,omitempty"`
}

// ApprovalDecision is delivered via Pub/Sub (or in-memory channel) to wake up
// a suspended tool-execution goroutine waiting for human-in-the-loop approval.
type ApprovalDecision struct {
	ApprovalID string `json:"approval_id"`
	IncidentID string `json:"incident_id"`
	Status     string `json:"status"` // approved | rejected | cancelled | expired
	Reviewer   string `json:"reviewer,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type EventBus interface {
	Publish(ctx context.Context, incidentID string, ev StreamEvent) (StreamEvent, error)
	Subscribe(ctx context.Context, incidentID, lastEventID string) (<-chan StreamEvent, error)

	PublishDecision(ctx context.Context, d ApprovalDecision) error
	WaitDecision(ctx context.Context, approvalID string) (ApprovalDecision, error)

	Close() error
}
