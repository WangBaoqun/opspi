package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/store"
)

// RecoveryPolicy controls how startup recovery handles interrupted incidents
// that were still in a read-only phase without pending or approved write actions.
type RecoveryPolicy string

const (
	// RecoveryPolicyTerminate transitions interrupted read-only incidents to failed
	// immediately so alert fingerprints are unlocked without spawning sidecars on boot.
	RecoveryPolicyTerminate RecoveryPolicy = "terminate"
	// RecoveryPolicyRequeue re-enqueues interrupted read-only incidents (pending/running
	// in triage or investigate phase with no approvals or high-risk write calls).
	RecoveryPolicyRequeue RecoveryPolicy = "requeue"

	recoveryReviewer = "system-recovery"
)

// ParseRecoveryPolicy parses OPSPI_RECOVERY_POLICY, defaulting to terminate.
func ParseRecoveryPolicy(raw string) RecoveryPolicy {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(RecoveryPolicyRequeue):
		return RecoveryPolicyRequeue
	default:
		return RecoveryPolicyTerminate
	}
}

// RecoveryOptions configures Scheduler.Recover behavior.
type RecoveryOptions struct {
	// ReadOnlyPolicy determines whether read-only interrupted incidents are terminated
	// or requeued. Defaults to RecoveryPolicyTerminate.
	ReadOnlyPolicy RecoveryPolicy
	// VerifyTarget optionally inspects the target service state when an active incident
	// had an already-approved high-risk write approval before the crash.
	VerifyTarget func(ctx context.Context, inc store.Incident, approvals []store.ToolApproval) string
}

// RecoveryAction describes the recovery operation applied to a single incident.
type RecoveryAction struct {
	IncidentID          string   `json:"incident_id"`
	TenantID            string   `json:"tenant_id"`
	PreviousStatus      string   `json:"previous_status"`
	PreviousPhase       string   `json:"previous_phase"`
	NewStatus           string   `json:"new_status"`
	Action              string   `json:"action"`
	Reason              string   `json:"reason"`
	ExpiredApprovalIDs  []string `json:"expired_approval_ids,omitempty"`
	ApprovedApprovalIDs []string `json:"approved_approval_ids,omitempty"`
	ReplayPrevented     bool     `json:"replay_prevented,omitempty"`
	VerifyTargetNeeded  bool     `json:"verify_target_required,omitempty"`
	TargetVerification  string   `json:"target_verification,omitempty"`
	AuditNodeID         string   `json:"audit_node_id,omitempty"`
	RecoveredAt         string   `json:"recovered_at"`
}

// RecoveryReport summarizes what a startup recovery scan found and did.
type RecoveryReport struct {
	Policy                 RecoveryPolicy   `json:"policy"`
	ScannedIncidents       int              `json:"scanned_incidents"`
	ScannedApprovals       int              `json:"scanned_approvals"`
	RequeuedIncidents      []string         `json:"requeued_incidents,omitempty"`
	TerminatedIncidents    []string         `json:"terminated_incidents,omitempty"`
	ExpiredApprovals       []string         `json:"expired_approvals,omitempty"`
	ExpiredOrphanApprovals []string         `json:"expired_orphan_approvals,omitempty"`
	Actions                []RecoveryAction `json:"actions,omitempty"`
}

// Recover performs an idempotent startup scan across all tenants for active incidents
// and pending approvals left behind by a previous process crash or ungraceful restart.
func (s *Scheduler) Recover(ctx context.Context, opts RecoveryOptions) (RecoveryReport, error) {
	policy := ParseRecoveryPolicy(string(opts.ReadOnlyPolicy))
	report := RecoveryReport{Policy: policy}

	activeIncidents, err := s.store.ListActiveIncidents(ctx)
	if err != nil {
		return report, fmt.Errorf("list active incidents for recovery: %w", err)
	}
	pendingApprovals, err := s.store.ListPendingApprovals(ctx)
	if err != nil {
		return report, fmt.Errorf("list pending approvals for recovery: %w", err)
	}

	report.ScannedIncidents = len(activeIncidents)
	report.ScannedApprovals = len(pendingApprovals)

	activeIDs := make(map[string]struct{}, len(activeIncidents))
	for _, inc := range activeIncidents {
		activeIDs[inc.ID] = struct{}{}
	}

	pendingByIncident := make(map[string][]store.ToolApproval)
	for _, a := range pendingApprovals {
		pendingByIncident[a.IncidentID] = append(pendingByIncident[a.IncidentID], a)
	}

	for _, inc := range activeIncidents {
		if s.isActive(inc.ID) {
			continue
		}
		action, err := s.recoverIncident(ctx, inc, pendingByIncident[inc.ID], policy, opts.VerifyTarget)
		if err != nil {
			return report, fmt.Errorf("recover incident %s: %w", inc.ID, err)
		}
		report.Actions = append(report.Actions, action)
		report.ExpiredApprovals = append(report.ExpiredApprovals, action.ExpiredApprovalIDs...)
		if action.Action == "requeued_readonly" {
			report.RequeuedIncidents = append(report.RequeuedIncidents, inc.ID)
		} else {
			report.TerminatedIncidents = append(report.TerminatedIncidents, inc.ID)
		}
	}

	// Expire orphan pending approvals whose parent incident is already terminal or missing.
	for _, a := range pendingApprovals {
		if _, isActive := activeIDs[a.IncidentID]; isActive {
			continue
		}
		expired, err := s.expireApproval(ctx, a, "control plane restarted; parent incident no longer active")
		if err != nil {
			return report, fmt.Errorf("expire orphan approval %s: %w", a.ID, err)
		}
		if !expired {
			continue
		}
		report.ExpiredOrphanApprovals = append(report.ExpiredOrphanApprovals, a.ID)
		report.ExpiredApprovals = append(report.ExpiredApprovals, a.ID)

		inc, getErr := s.store.GetIncident(ctx, "", a.IncidentID)
		if getErr != nil {
			continue
		}
		nodes, _ := s.store.ListSessionNodes(ctx, "", inc.ID)
		parentID, nextSeq := nextTreePosition(nodes, inc.ActiveNodeID)
		act := RecoveryAction{
			IncidentID:         inc.ID,
			TenantID:           inc.TenantID,
			PreviousStatus:     inc.Status,
			PreviousPhase:      inc.Phase,
			NewStatus:          inc.Status,
			Action:             "expired_orphan_approval",
			Reason:             "control plane restarted; orphan pending approval expired without executing write tool",
			ExpiredApprovalIDs: []string{a.ID},
			ReplayPrevented:    true,
			RecoveredAt:        time.Now().UTC().Format(time.RFC3339),
		}
		node, nodeErr := s.appendRecoveryNode(ctx, inc.ID, parentID, nextSeq, act)
		if nodeErr == nil {
			act.AuditNodeID = node.ID
		}
		s.publishRecoveryEvent(ctx, inc.ID, inc.Phase, act)
		report.Actions = append(report.Actions, act)
	}

	return report, nil
}

func (s *Scheduler) isActive(incidentID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.active[incidentID]
	return ok
}

func (s *Scheduler) recoverIncident(
	ctx context.Context,
	inc store.Incident,
	pendingApprovals []store.ToolApproval,
	policy RecoveryPolicy,
	verifyTarget func(context.Context, store.Incident, []store.ToolApproval) string,
) (RecoveryAction, error) {
	allApprovals, err := s.store.ListApprovalsByIncident(ctx, "", inc.ID)
	if err != nil {
		return RecoveryAction{}, err
	}
	nodes, err := s.store.ListSessionNodes(ctx, "", inc.ID)
	if err != nil {
		return RecoveryAction{}, err
	}

	var approvedWriteApprovals []store.ToolApproval
	var approvedWriteIDs []string
	pendingSeen := make(map[string]struct{}, len(pendingApprovals))
	mergedPending := make([]store.ToolApproval, 0, len(pendingApprovals))
	for _, a := range pendingApprovals {
		pendingSeen[a.ID] = struct{}{}
		mergedPending = append(mergedPending, a)
	}
	for _, a := range allApprovals {
		if a.Status == store.ApprovalPending {
			if _, ok := pendingSeen[a.ID]; !ok {
				pendingSeen[a.ID] = struct{}{}
				mergedPending = append(mergedPending, a)
			}
		}
		if a.Status == store.ApprovalApproved && (a.RiskLevel == "write_high_risk" || isHighRiskWriteToolName(a.ToolName)) {
			approvedWriteApprovals = append(approvedWriteApprovals, a)
			approvedWriteIDs = append(approvedWriteIDs, a.ID)
		}
	}

	hasWriteToolCall := hasHighRiskWriteToolCall(nodes)
	inRemediatePhase := strings.EqualFold(inc.Phase, "remediate")
	waitingApproval := inc.Status == store.StatusWaitingApproval
	parentID, nextSeq := nextTreePosition(nodes, inc.ActiveNodeID)
	nowStr := time.Now().UTC().Format(time.RFC3339)

	// Case 1: Active incident already has an approved high-risk write approval.
	// Outcome of the write is uncertain across crash; never replay it automatically.
	if len(approvedWriteApprovals) > 0 {
		expireReason := "control plane restarted after an approved high-risk write; remaining pending approval expired without replay"
		expiredIDs, err := s.expireApprovals(ctx, mergedPending, expireReason)
		if err != nil {
			return RecoveryAction{}, err
		}
		var verifyNote string
		if verifyTarget != nil {
			verifyNote = strings.TrimSpace(verifyTarget(ctx, inc, approvedWriteApprovals))
		}
		reason := "control plane restarted with an approved high-risk write in flight; skipped automatic replay and marked failed pending target state verification"
		if verifyNote != "" {
			reason = reason + " (" + verifyNote + ")"
		}
		act := RecoveryAction{
			IncidentID:          inc.ID,
			TenantID:            inc.TenantID,
			PreviousStatus:      inc.Status,
			PreviousPhase:       inc.Phase,
			NewStatus:           store.StatusFailed,
			Action:              "terminated_dangling_write",
			Reason:              reason,
			ExpiredApprovalIDs:  expiredIDs,
			ApprovedApprovalIDs: approvedWriteIDs,
			ReplayPrevented:     true,
			VerifyTargetNeeded:  true,
			TargetVerification:  verifyNote,
			RecoveredAt:         nowStr,
		}
		return s.finalizeRecoveredIncident(ctx, inc, parentID, nextSeq, act, "error")
	}

	// Case 2: waiting_approval, pending approval, remediate phase, or write tool call in tree.
	// No running executor exists to receive a wakeup signal; expire pending approvals and cancel safely.
	if waitingApproval || len(mergedPending) > 0 || inRemediatePhase || hasWriteToolCall {
		expireReason := "control plane restarted before approval wakeup; expired to prevent duplicate or unguarded write execution"
		expiredIDs, err := s.expireApprovals(ctx, mergedPending, expireReason)
		if err != nil {
			return RecoveryAction{}, err
		}
		actionName := "terminated_write_phase"
		reason := "control plane restarted during write/remediation phase; cancelled safely without replaying high-risk write tool"
		if len(expiredIDs) > 0 || waitingApproval {
			actionName = "expired_pending_approval"
			reason = "control plane restarted while waiting for high-risk write approval; pending approval expired and incident cancelled without executing write"
		}
		act := RecoveryAction{
			IncidentID:         inc.ID,
			TenantID:           inc.TenantID,
			PreviousStatus:     inc.Status,
			PreviousPhase:      inc.Phase,
			NewStatus:          store.StatusCancelled,
			Action:             actionName,
			Reason:             reason,
			ExpiredApprovalIDs: expiredIDs,
			ReplayPrevented:    true,
			RecoveredAt:        nowStr,
		}
		return s.finalizeRecoveredIncident(ctx, inc, parentID, nextSeq, act, "cancelled")
	}

	// Case 3: Safe read-only interrupted incident (pending/running, no approvals, no write calls).
	if policy == RecoveryPolicyRequeue && isRequeueSafeReadOnlyPhase(inc.Phase) {
		act := RecoveryAction{
			IncidentID:     inc.ID,
			TenantID:       inc.TenantID,
			PreviousStatus: inc.Status,
			PreviousPhase:  inc.Phase,
			NewStatus:      store.StatusRunning,
			Action:         "requeued_readonly",
			Reason:         "control plane restarted during read-only phase with no pending writes; safely requeued for re-execution",
			RecoveredAt:    nowStr,
		}
		node, nodeErr := s.appendRecoveryNode(ctx, inc.ID, parentID, nextSeq, act)
		var resumeLeaf *string
		resumeSeq := nextSeq
		if nodeErr == nil {
			id := node.ID
			act.AuditNodeID = id
			resumeLeaf = &id
			resumeSeq = node.SeqNo
		} else {
			resumeLeaf = parentID
			if len(nodes) > 0 {
				resumeSeq = nodes[len(nodes)-1].SeqNo
			}
		}
		_ = s.store.UpdateIncidentState(ctx, inc.ID, store.StatusPending, inc.Phase, resumeLeaf, nil, "")
		s.publishRecoveryEvent(ctx, inc.ID, inc.Phase, act)
		if s.launchIncident(ctx, inc, resumeLeaf, resumeSeq) {
			return act, nil
		}
		// Scheduler capacity full: close out instead of leaving a stuck pending/running incident.
		act.NewStatus = store.StatusFailed
		act.Action = "terminated_readonly"
		act.Reason = "control plane restarted during read-only phase; could not requeue because scheduler capacity was reached"
		nextAfterAudit := resumeSeq + 1
		return s.finalizeRecoveredIncident(ctx, inc, resumeLeaf, nextAfterAudit, act, "error")
	}

	reason := "control plane restarted during read-only phase; marked failed to release alert fingerprint without auto-replaying sidecar"
	if policy == RecoveryPolicyRequeue && !isRequeueSafeReadOnlyPhase(inc.Phase) {
		reason = fmt.Sprintf("control plane restarted during phase %q; terminated instead of auto-requeuing to avoid entering write remediation", inc.Phase)
	}
	act := RecoveryAction{
		IncidentID:     inc.ID,
		TenantID:       inc.TenantID,
		PreviousStatus: inc.Status,
		PreviousPhase:  inc.Phase,
		NewStatus:      store.StatusFailed,
		Action:         "terminated_readonly",
		Reason:         reason,
		RecoveredAt:    nowStr,
	}
	return s.finalizeRecoveredIncident(ctx, inc, parentID, nextSeq, act, "error")
}

func (s *Scheduler) finalizeRecoveredIncident(
	ctx context.Context,
	inc store.Incident,
	parentID *string,
	nextSeq int64,
	act RecoveryAction,
	terminalEventType string,
) (RecoveryAction, error) {
	node, nodeErr := s.appendRecoveryNode(ctx, inc.ID, parentID, nextSeq, act)
	var activeNodeID *string
	if nodeErr == nil {
		id := node.ID
		act.AuditNodeID = id
		activeNodeID = &id
	}
	if err := s.store.UpdateIncidentState(ctx, inc.ID, act.NewStatus, inc.Phase, activeNodeID, nil, act.Reason); err != nil {
		return act, err
	}
	s.publishRecoveryEvent(ctx, inc.ID, inc.Phase, act)

	termPayload, _ := json.Marshal(map[string]any{
		"incident_id":          inc.ID,
		"action":               act.Action,
		"reason":               act.Reason,
		"error":                act.Reason,
		"expired_approval_ids": act.ExpiredApprovalIDs,
		"replay_prevented":     act.ReplayPrevented,
	})
	_, _ = s.bus.Publish(ctx, inc.ID, eventbus.StreamEvent{
		Type:     terminalEventType,
		Branch:   "main",
		Phase:    inc.Phase,
		Delta:    act.Reason,
		Payload:  termPayload,
		Terminal: true,
	})
	return act, nil
}

func (s *Scheduler) expireApprovals(ctx context.Context, approvals []store.ToolApproval, reason string) ([]string, error) {
	var expiredIDs []string
	for _, a := range approvals {
		ok, err := s.expireApproval(ctx, a, reason)
		if err != nil {
			return expiredIDs, err
		}
		if ok {
			expiredIDs = append(expiredIDs, a.ID)
		}
	}
	return expiredIDs, nil
}

func (s *Scheduler) expireApproval(ctx context.Context, a store.ToolApproval, reason string) (bool, error) {
	updated, err := s.store.DecideApproval(ctx, "", a.ID, store.ApprovalExpired, recoveryReviewer, reason)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyDecided) {
			return false, nil
		}
		return false, err
	}
	_ = s.bus.PublishDecision(ctx, eventbus.ApprovalDecision{
		ApprovalID: updated.ID,
		IncidentID: updated.IncidentID,
		Status:     store.ApprovalExpired,
		Reviewer:   recoveryReviewer,
		Reason:     reason,
	})
	return true, nil
}

func (s *Scheduler) appendRecoveryNode(ctx context.Context, incidentID string, parentID *string, seqNo int64, act RecoveryAction) (store.SessionNode, error) {
	content, err := json.Marshal(act)
	if err != nil {
		return store.SessionNode{}, err
	}
	return s.store.AppendSessionNode(ctx, store.SessionNode{
		IncidentID:     incidentID,
		ParentID:       parentID,
		BranchName:     "main",
		BranchStatus:   "active",
		Role:           "system_summary",
		ContentJSON:    content,
		PinnedEvidence: true,
		SeqNo:          seqNo,
	})
}

func (s *Scheduler) publishRecoveryEvent(ctx context.Context, incidentID, phase string, act RecoveryAction) {
	payload, _ := json.Marshal(act)
	_, _ = s.bus.Publish(ctx, incidentID, eventbus.StreamEvent{
		Type:    "recovery",
		Branch:  "main",
		Phase:   phase,
		Delta:   act.Reason,
		Payload: payload,
	})
}

func nextTreePosition(nodes []store.SessionNode, fallbackActiveNodeID *string) (*string, int64) {
	if len(nodes) == 0 {
		if fallbackActiveNodeID != nil {
			cp := *fallbackActiveNodeID
			return &cp, 0
		}
		return nil, 0
	}
	last := nodes[len(nodes)-1]
	id := last.ID
	maxSeq := last.SeqNo
	for _, n := range nodes {
		if n.SeqNo > maxSeq {
			maxSeq = n.SeqNo
		}
	}
	return &id, maxSeq + 1
}

func isRequeueSafeReadOnlyPhase(phase string) bool {
	switch strings.ToLower(strings.TrimSpace(phase)) {
	case "", "triage", "investigate":
		return true
	default:
		return false
	}
}

func hasHighRiskWriteToolCall(nodes []store.SessionNode) bool {
	var payload struct {
		Tool      string `json:"tool"`
		ToolName  string `json:"tool_name"`
		Name      string `json:"name"`
		Risk      string `json:"risk"`
		RiskLevel string `json:"risk_level"`
	}
	for _, n := range nodes {
		if n.Role != "tool_call" || len(n.ContentJSON) == 0 {
			continue
		}
		payload = struct {
			Tool      string `json:"tool"`
			ToolName  string `json:"tool_name"`
			Name      string `json:"name"`
			Risk      string `json:"risk"`
			RiskLevel string `json:"risk_level"`
		}{}
		if err := json.Unmarshal(n.ContentJSON, &payload); err != nil {
			continue
		}
		if payload.Risk == "write_high_risk" || payload.RiskLevel == "write_high_risk" {
			return true
		}
		name := payload.Tool
		if name == "" {
			name = payload.ToolName
		}
		if name == "" {
			name = payload.Name
		}
		if isHighRiskWriteToolName(name) {
			return true
		}
	}
	return false
}

func isHighRiskWriteToolName(name string) bool {
	return strings.HasPrefix(name, "k8s_rollback") ||
		strings.HasPrefix(name, "k8s_restart") ||
		strings.HasPrefix(name, "db_exec")
}
