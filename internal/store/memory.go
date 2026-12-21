package store

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is an in-memory Store implementation that mirrors PostgreSQL's
// active-fingerprint partial unique index and tenant ownership semantics.
type MemoryStore struct {
	mu            sync.RWMutex
	incidents     map[string]Incident
	nodes         map[string][]SessionNode
	approvals     map[string]ToolApproval
	artifacts     map[string]ToolArtifact
	artifactBlobs map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		incidents:     make(map[string]Incident),
		nodes:         make(map[string][]SessionNode),
		approvals:     make(map[string]ToolApproval),
		artifacts:     make(map[string]ToolArtifact),
		artifactBlobs: make(map[string]string),
	}
}

func (m *MemoryStore) CreateOrReuseActiveIncident(_ context.Context, inc Incident) (Incident, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, existing := range m.incidents {
		if existing.TenantID == inc.TenantID &&
			existing.AlertFingerprint == inc.AlertFingerprint &&
			IsActiveIncidentStatus(existing.Status) {
			return existing, true, nil
		}
	}

	now := time.Now().UTC()
	if inc.ID == "" {
		inc.ID = uuid.NewString()
	}
	if inc.Status == "" {
		inc.Status = StatusPending
	}
	if inc.Phase == "" {
		inc.Phase = "triage"
	}
	inc.CreatedAt = now
	inc.UpdatedAt = now
	m.incidents[inc.ID] = inc
	return inc, false, nil
}

func (m *MemoryStore) GetIncident(_ context.Context, tenantID, id string) (Incident, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	inc, ok := m.incidents[id]
	if !ok {
		return Incident{}, ErrNotFound
	}
	if tenantID != "" && inc.TenantID != tenantID {
		return Incident{}, ErrForbidden
	}
	return inc, nil
}

func (m *MemoryStore) ListIncidents(_ context.Context, tenantID string, limit int) ([]Incident, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	limit = normalizeListLimit(limit)
	out := make([]Incident, 0)
	for _, inc := range m.incidents {
		if tenantID != "" && inc.TenantID != tenantID {
			continue
		}
		out = append(out, inc)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) ListActiveIncidents(_ context.Context) ([]Incident, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]Incident, 0)
	for _, inc := range m.incidents {
		if IsActiveIncidentStatus(inc.Status) {
			out = append(out, inc)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *MemoryStore) UpdateIncidentState(_ context.Context, id, status, phase string, activeNodeID *string, resultJSON json.RawMessage, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	inc, ok := m.incidents[id]
	if !ok {
		return ErrNotFound
	}
	if status != "" {
		inc.Status = status
	}
	if phase != "" {
		inc.Phase = phase
	}
	if activeNodeID != nil {
		cp := *activeNodeID
		inc.ActiveNodeID = &cp
	}
	if len(resultJSON) > 0 {
		inc.ResultJSON = append(json.RawMessage(nil), resultJSON...)
	}
	if errMsg != "" {
		inc.ErrorMessage = errMsg
	}
	inc.UpdatedAt = time.Now().UTC()
	m.incidents[id] = inc
	return nil
}

func (m *MemoryStore) UpdateIncidentMetrics(_ context.Context, id string, totalTokens int, metricsJSON json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	inc, ok := m.incidents[id]
	if !ok {
		return ErrNotFound
	}
	if totalTokens < 0 {
		totalTokens = 0
	}
	inc.TotalTokens = totalTokens
	if len(metricsJSON) > 0 {
		inc.MetricsJSON = NormalizeMetricsJSON(metricsJSON)
	}
	inc.UpdatedAt = time.Now().UTC()
	m.incidents[id] = inc
	return nil
}

func (m *MemoryStore) AppendSessionNode(_ context.Context, node SessionNode) (SessionNode, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.incidents[node.IncidentID]; !ok {
		return SessionNode{}, ErrNotFound
	}
	if node.ID == "" {
		node.ID = uuid.NewString()
	}
	if node.BranchName == "" {
		node.BranchName = "main"
	}
	if node.BranchStatus == "" {
		node.BranchStatus = "active"
	}
	node.CreatedAt = time.Now().UTC()
	m.nodes[node.IncidentID] = append(m.nodes[node.IncidentID], node)
	return node, nil
}

func (m *MemoryStore) ListSessionNodes(_ context.Context, tenantID, incidentID string) ([]SessionNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	inc, ok := m.incidents[incidentID]
	if !ok {
		return nil, ErrNotFound
	}
	if tenantID != "" && inc.TenantID != tenantID {
		return nil, ErrForbidden
	}
	src := m.nodes[incidentID]
	out := make([]SessionNode, len(src))
	copy(out, src)
	return out, nil
}

func (m *MemoryStore) CreateApproval(_ context.Context, a ToolApproval) (ToolApproval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	if a.Status == "" {
		a.Status = ApprovalPending
	}
	a.CreatedAt = time.Now().UTC()
	m.approvals[a.ID] = a
	return a, nil
}

func (m *MemoryStore) GetApproval(_ context.Context, tenantID, id string) (ToolApproval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	a, ok := m.approvals[id]
	if !ok {
		return ToolApproval{}, ErrNotFound
	}
	if tenantID != "" && a.TenantID != tenantID {
		return ToolApproval{}, ErrForbidden
	}
	return a, nil
}

func (m *MemoryStore) ListApprovalsByIncident(_ context.Context, tenantID, incidentID string) ([]ToolApproval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	inc, ok := m.incidents[incidentID]
	if !ok {
		return nil, ErrNotFound
	}
	if tenantID != "" && inc.TenantID != tenantID {
		return nil, ErrForbidden
	}

	var out []ToolApproval
	for _, a := range m.approvals {
		if a.IncidentID == incidentID {
			out = append(out, a)
		}
	}
	return out, nil
}

func (m *MemoryStore) ListPendingApprovals(_ context.Context) ([]ToolApproval, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]ToolApproval, 0)
	for _, a := range m.approvals {
		if a.Status == ApprovalPending {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *MemoryStore) DecideApproval(_ context.Context, tenantID, id, status, reviewer, reason string) (ToolApproval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	a, ok := m.approvals[id]
	if !ok {
		return ToolApproval{}, ErrNotFound
	}
	if tenantID != "" && a.TenantID != tenantID {
		return ToolApproval{}, ErrForbidden
	}
	if a.Status != ApprovalPending {
		return a, ErrAlreadyDecided
	}

	now := time.Now().UTC()
	a.Status = status
	a.Reviewer = reviewer
	a.DecisionReason = reason
	a.DecidedAt = &now
	m.approvals[id] = a
	return a, nil
}

func (m *MemoryStore) CancelPendingApprovals(_ context.Context, incidentID, reason string) ([]ToolApproval, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var cancelled []ToolApproval
	for id, a := range m.approvals {
		if a.IncidentID == incidentID && a.Status == ApprovalPending {
			a.Status = ApprovalCancelled
			a.DecisionReason = reason
			a.DecidedAt = &now
			m.approvals[id] = a
			cancelled = append(cancelled, a)
		}
	}
	return cancelled, nil
}

func (m *MemoryStore) UpdateBranchStatus(_ context.Context, incidentID, branchName, branchStatus string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	nodes, ok := m.nodes[incidentID]
	if !ok {
		return ErrNotFound
	}
	for i := range nodes {
		if nodes[i].BranchName == branchName {
			nodes[i].BranchStatus = branchStatus
		}
	}
	m.nodes[incidentID] = nodes
	return nil
}

func (m *MemoryStore) SaveArtifact(_ context.Context, a ToolArtifact, rawContent string) (ToolArtifact, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.incidents[a.IncidentID]; !ok {
		return ToolArtifact{}, ErrNotFound
	}
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	a.ByteSize = len(rawContent)
	a.RawStorageKey = "memory://" + a.IncidentID + "/" + a.ID
	a.CreatedAt = time.Now().UTC()
	m.artifacts[a.ID] = a
	m.artifactBlobs[a.ID] = rawContent
	return a, nil
}

func (m *MemoryStore) GetArtifact(_ context.Context, tenantID, incidentID, artifactID string) (ToolArtifact, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	inc, ok := m.incidents[incidentID]
	if !ok {
		return ToolArtifact{}, ErrNotFound
	}
	if tenantID != "" && inc.TenantID != tenantID {
		return ToolArtifact{}, ErrForbidden
	}
	a, ok := m.artifacts[artifactID]
	if !ok || a.IncidentID != incidentID {
		return ToolArtifact{}, ErrNotFound
	}
	a.RawContent = m.artifactBlobs[artifactID]
	return a, nil
}

func (m *MemoryStore) Close() error { return nil }
