package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/store"
)

func TestMemoryStoreCrossTenantRecoveryQueries(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	defer st.Close()

	// Empty store should return empty non-nil slices.
	active, err := st.ListActiveIncidents(ctx)
	if err != nil {
		t.Fatalf("ListActiveIncidents empty: %v", err)
	}
	if active == nil || len(active) != 0 {
		t.Fatalf("expected empty non-nil slice, got %#v", active)
	}
	pending, err := st.ListPendingApprovals(ctx)
	if err != nil {
		t.Fatalf("ListPendingApprovals empty: %v", err)
	}
	if pending == nil || len(pending) != 0 {
		t.Fatalf("expected empty non-nil slice, got %#v", pending)
	}

	// Create incidents across two tenants in all statuses.
	incPending, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "fp-pending", Status: store.StatusPending, Phase: "triage",
	})
	time.Sleep(2 * time.Millisecond)
	incRunning, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "fp-running", Status: store.StatusRunning, Phase: "investigate",
	})
	time.Sleep(2 * time.Millisecond)
	incWaiting, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "fp-waiting", Status: store.StatusWaitingApproval, Phase: "remediate",
	})
	incCompleted, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "fp-done", Status: store.StatusCompleted, Phase: "verify",
	})
	incCancelled, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "fp-cancel", Status: store.StatusCancelled, Phase: "triage",
	})
	incFailed, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "fp-fail", Status: store.StatusFailed, Phase: "remediate",
	})

	active, err = st.ListActiveIncidents(ctx)
	if err != nil {
		t.Fatalf("ListActiveIncidents: %v", err)
	}
	if len(active) != 3 {
		t.Fatalf("expected 3 active incidents across tenants, got %d (%+v)", len(active), active)
	}
	wantOrder := []string{incPending.ID, incRunning.ID, incWaiting.ID}
	for i, wantID := range wantOrder {
		if active[i].ID != wantID {
			t.Fatalf("active[%d].ID = %s, want %s", i, active[i].ID, wantID)
		}
	}

	// Approvals across active and terminal incidents.
	appPendingA, _ := st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incWaiting.ID,
		TenantID:   "tenant-a",
		ToolCallID: "tc-1",
		ToolName:   "k8s_rollback",
		ArgsJSON:   json.RawMessage(`{"service":"order"}`),
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalPending,
	})
	time.Sleep(2 * time.Millisecond)
	appOrphanB, _ := st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incCompleted.ID,
		TenantID:   "tenant-b",
		ToolCallID: "tc-2",
		ToolName:   "k8s_restart",
		ArgsJSON:   json.RawMessage(`{"service":"inventory"}`),
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalPending,
	})
	_, _ = st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incCancelled.ID,
		TenantID:   "tenant-a",
		ToolCallID: "tc-3",
		ToolName:   "k8s_rollback",
		ArgsJSON:   json.RawMessage(`{}`),
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalCancelled,
	})
	_, _ = st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incFailed.ID,
		TenantID:   "tenant-b",
		ToolCallID: "tc-4",
		ToolName:   "k8s_rollback",
		ArgsJSON:   json.RawMessage(`{}`),
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalExpired,
	})

	pending, err = st.ListPendingApprovals(ctx)
	if err != nil {
		t.Fatalf("ListPendingApprovals: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending approvals across tenants, got %d (%+v)", len(pending), pending)
	}
	if pending[0].ID != appPendingA.ID || pending[1].ID != appOrphanB.ID {
		t.Fatalf("unexpected pending approval order: %+v", pending)
	}

	// Verify expiring one approval removes it from ListPendingApprovals immediately.
	if _, err := st.DecideApproval(ctx, "", appPendingA.ID, store.ApprovalExpired, "system-recovery", "restart"); err != nil {
		t.Fatalf("DecideApproval expired: %v", err)
	}
	pending, err = st.ListPendingApprovals(ctx)
	if err != nil {
		t.Fatalf("ListPendingApprovals after expire: %v", err)
	}
	if len(pending) != 1 || pending[0].ID != appOrphanB.ID {
		t.Fatalf("expected only orphan approval pending, got %+v", pending)
	}
}
