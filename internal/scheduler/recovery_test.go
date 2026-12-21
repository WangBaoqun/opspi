package scheduler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
)

func collectStreamEvents(t *testing.T, bus eventbus.EventBus, incidentID string) []eventbus.StreamEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	ch, err := bus.Subscribe(ctx, incidentID, "")
	if err != nil {
		t.Fatalf("Subscribe %s: %v", incidentID, err)
	}
	var out []eventbus.StreamEvent
	for ev := range ch {
		out = append(out, ev)
		if ev.Terminal {
			break
		}
	}
	return out
}

func TestRecoverTerminateDefaultPolicyAndIdempotency(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	defer st.Close()
	bus := eventbus.NewMemoryBus()
	defer bus.Close()

	var writeHits atomic.Int32
	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/debug/fault" {
			writeHits.Add(1)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}))
	defer fakeLab.Close()

	// Seed 1: tenant-a running in read-only investigate phase
	incReadOnly, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "order:ro", AlertName: "LatencyHigh",
		Service: "order", Status: store.StatusRunning, Phase: "investigate",
	})
	rootRO, _ := st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incReadOnly.ID, BranchName: "main", Role: "user",
		ContentJSON: json.RawMessage(`{"alert":"LatencyHigh"}`), SeqNo: 0,
	})
	_, _ = st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incReadOnly.ID, ParentID: &rootRO.ID, BranchName: "hyp-order-db", Role: "tool_call",
		ContentJSON: json.RawMessage(`{"tool":"query_metrics","risk":"read_only","args":{"service":"order"}}`), SeqNo: 1,
	})

	// Seed 2: tenant-b waiting_approval with pending k8s_rollback
	incWait, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "order:write", AlertName: "ErrorSpike",
		Service: "order", Status: store.StatusWaitingApproval, Phase: "remediate",
	})
	rootWait, _ := st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incWait.ID, BranchName: "main", Role: "user",
		ContentJSON: json.RawMessage(`{"alert":"ErrorSpike"}`), SeqNo: 0,
	})
	_, _ = st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incWait.ID, ParentID: &rootWait.ID, BranchName: "main", Role: "tool_call",
		ContentJSON: json.RawMessage(`{"tool":"k8s_rollback","risk":"write_high_risk","args":{"service":"order"}}`), SeqNo: 1,
	})
	pendingApp, _ := st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incWait.ID, TenantID: "tenant-b", ToolCallID: "tc-rb-1",
		ToolName: "k8s_rollback", ArgsJSON: json.RawMessage(`{"service":"order","revision":12}`),
		RiskLevel: "write_high_risk", Status: store.ApprovalPending,
	})

	// Seed 3: tenant-a active incident with already-approved write approval (uncertain crash mid-write)
	incInFlight, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "order:inflight", AlertName: "CrashMidWrite",
		Service: "order", Status: store.StatusRunning, Phase: "remediate",
	})
	_, _ = st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incInFlight.ID, TenantID: "tenant-a", ToolCallID: "tc-rb-2",
		ToolName: "k8s_rollback", ArgsJSON: json.RawMessage(`{"service":"order","revision":12}`),
		RiskLevel: "write_high_risk", Status: store.ApprovalApproved,
	})

	// Seed 4: tenant-b already-completed incident with an orphan pending approval
	incDone, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "inv:done", AlertName: "DoneAlert",
		Service: "inventory", Status: store.StatusCompleted, Phase: "verify",
	})
	orphanApp, _ := st.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incDone.ID, TenantID: "tenant-b", ToolCallID: "tc-orphan",
		ToolName: "k8s_restart", ArgsJSON: json.RawMessage(`{"service":"inventory"}`),
		RiskLevel: "write_high_risk", Status: store.ApprovalPending,
	})

	// Seed 5: tenant-a running incident that already persisted a write tool_call node (no approval row yet)
	incWriteNode, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "inv:writenode", AlertName: "WriteNodeOnly",
		Service: "inventory", Status: store.StatusRunning, Phase: "verify",
	})
	_, _ = st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incWriteNode.ID, BranchName: "main", Role: "tool_call",
		ContentJSON: json.RawMessage(`{"tool":"k8s_restart","risk":"write_high_risk","args":{"service":"inventory"}}`), SeqNo: 0,
	})

	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New(fakeLab.URL, 4, gateway.WithApprovalBackend(st, bus, 5*time.Second))
	mgr := sidecar.NewManager("node", script, gw).WithMode("mock")
	sched := scheduler.New(st, bus, mgr, 4)
	defer sched.Shutdown()

	var verifyCalled atomic.Bool
	report, err := sched.Recover(ctx, scheduler.RecoveryOptions{
		ReadOnlyPolicy: scheduler.RecoveryPolicyTerminate,
		VerifyTarget: func(_ context.Context, inc store.Incident, approvals []store.ToolApproval) string {
			verifyCalled.Store(true)
			if inc.ID != incInFlight.ID || len(approvals) != 1 {
				t.Errorf("unexpected VerifyTarget args: inc=%s approvals=%d", inc.ID, len(approvals))
			}
			return "target order health check pending manual confirmation"
		},
	})
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	if report.ScannedIncidents != 4 || report.ScannedApprovals != 2 {
		t.Fatalf("unexpected scan counts: %+v", report)
	}
	if len(report.TerminatedIncidents) != 4 || len(report.RequeuedIncidents) != 0 {
		t.Fatalf("unexpected recovery report counts: %+v", report)
	}
	if len(report.ExpiredOrphanApprovals) != 1 || report.ExpiredOrphanApprovals[0] != orphanApp.ID {
		t.Fatalf("expected orphan approval %s expired, got %+v", orphanApp.ID, report.ExpiredOrphanApprovals)
	}
	if !verifyCalled.Load() {
		t.Fatalf("expected VerifyTarget hook to be called for in-flight approved write")
	}
	if writeHits.Load() != 0 {
		t.Fatalf("recovery must NEVER replay high-risk write tool, got %d hits", writeHits.Load())
	}

	// Verify Seed 1 (read-only) -> failed + audit node + recovery & error events
	gotRO, _ := st.GetIncident(ctx, "tenant-a", incReadOnly.ID)
	if gotRO.Status != store.StatusFailed || gotRO.ErrorMessage == "" {
		t.Fatalf("expected read-only incident failed with reason, got %+v", gotRO)
	}
	roNodes, _ := st.ListSessionNodes(ctx, "tenant-a", incReadOnly.ID)
	if len(roNodes) != 3 || roNodes[2].Role != "system_summary" || !roNodes[2].PinnedEvidence || roNodes[2].SeqNo != 2 {
		t.Fatalf("unexpected read-only audit nodes: %+v", roNodes)
	}
	roEvents := collectStreamEvents(t, bus, incReadOnly.ID)
	if len(roEvents) < 2 || roEvents[0].Type != "recovery" || !roEvents[len(roEvents)-1].Terminal || roEvents[len(roEvents)-1].Type != "error" {
		t.Fatalf("unexpected read-only events: %+v", roEvents)
	}

	// Verify Seed 2 (waiting_approval) -> approval expired + incident cancelled + audit + events
	gotWait, _ := st.GetIncident(ctx, "tenant-b", incWait.ID)
	if gotWait.Status != store.StatusCancelled {
		t.Fatalf("expected waiting_approval incident cancelled, got %+v", gotWait)
	}
	gotApp, _ := st.GetApproval(ctx, "tenant-b", pendingApp.ID)
	if gotApp.Status != store.ApprovalExpired || gotApp.Reviewer != "system-recovery" {
		t.Fatalf("expected pending approval expired by system-recovery, got %+v", gotApp)
	}
	waitEvents := collectStreamEvents(t, bus, incWait.ID)
	if len(waitEvents) < 2 || waitEvents[0].Type != "recovery" || !waitEvents[len(waitEvents)-1].Terminal || waitEvents[len(waitEvents)-1].Type != "cancelled" {
		t.Fatalf("unexpected waiting_approval events: %+v", waitEvents)
	}

	// Verify Seed 3 (in-flight approved write) -> failed with verification note
	gotInFlight, _ := st.GetIncident(ctx, "tenant-a", incInFlight.ID)
	if gotInFlight.Status != store.StatusFailed {
		t.Fatalf("expected in-flight approved write incident failed, got %+v", gotInFlight)
	}
	inFlightNodes, _ := st.ListSessionNodes(ctx, "tenant-a", incInFlight.ID)
	if len(inFlightNodes) != 1 {
		t.Fatalf("expected 1 recovery node on in-flight incident, got %d", len(inFlightNodes))
	}
	var act scheduler.RecoveryAction
	if err := json.Unmarshal(inFlightNodes[0].ContentJSON, &act); err != nil {
		t.Fatalf("unmarshal recovery node: %v", err)
	}
	if !act.ReplayPrevented || !act.VerifyTargetNeeded || act.TargetVerification == "" {
		t.Fatalf("unexpected in-flight recovery action: %+v", act)
	}

	// Verify Seed 4 (orphan approval) -> expired, incident remains completed
	gotOrphan, _ := st.GetApproval(ctx, "tenant-b", orphanApp.ID)
	if gotOrphan.Status != store.ApprovalExpired {
		t.Fatalf("expected orphan approval expired, got %+v", gotOrphan)
	}
	gotDone, _ := st.GetIncident(ctx, "tenant-b", incDone.ID)
	if gotDone.Status != store.StatusCompleted {
		t.Fatalf("expected completed incident status unchanged, got %+v", gotDone)
	}

	// Verify Seed 5 (write tool_call node) -> cancelled
	gotWriteNode, _ := st.GetIncident(ctx, "tenant-a", incWriteNode.ID)
	if gotWriteNode.Status != store.StatusCancelled {
		t.Fatalf("expected write-tool-call incident cancelled, got %+v", gotWriteNode)
	}

	// Verify strict idempotency: second Recover() does nothing.
	report2, err := sched.Recover(ctx, scheduler.RecoveryOptions{ReadOnlyPolicy: scheduler.RecoveryPolicyTerminate})
	if err != nil {
		t.Fatalf("second Recover failed: %v", err)
	}
	if report2.ScannedIncidents != 0 || report2.ScannedApprovals != 0 || len(report2.Actions) != 0 {
		t.Fatalf("expected second Recover to be a no-op, got %+v", report2)
	}

	// Same fingerprints can now be accepted as fresh incidents.
	freshRO, reusedRO, err := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-a", AlertFingerprint: "order:ro", Status: store.StatusPending, Phase: "triage",
	})
	if err != nil || reusedRO || freshRO.ID == incReadOnly.ID {
		t.Fatalf("expected fresh incident for order:ro, got reused=%v id=%s err=%v", reusedRO, freshRO.ID, err)
	}
	freshWait, reusedWait, err := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-b", AlertFingerprint: "order:write", Status: store.StatusPending, Phase: "triage",
	})
	if err != nil || reusedWait || freshWait.ID == incWait.ID {
		t.Fatalf("expected fresh incident for order:write, got reused=%v id=%s err=%v", reusedWait, freshWait.ID, err)
	}
}

func TestRecoverRequeueReadOnlyResumesWithValidTree(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	defer st.Close()
	bus := eventbus.NewMemoryBus()
	defer bus.Close()

	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}))
	defer fakeLab.Close()

	incRO, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-r", AlertFingerprint: "order:requeue", AlertName: "LatencyAlert",
		Service: "gateway", Severity: "P1", Status: store.StatusRunning, Phase: "investigate",
	})
	rootNode, _ := st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incRO.ID, BranchName: "main", Role: "user",
		ContentJSON: json.RawMessage(`{"alert":"LatencyAlert"}`), SeqNo: 0,
	})
	_, _ = st.AppendSessionNode(ctx, store.SessionNode{
		IncidentID: incRO.ID, ParentID: &rootNode.ID, BranchName: "hyp-order-db", Role: "tool_call",
		ContentJSON: json.RawMessage(`{"tool":"query_metrics","risk":"read_only"}`), SeqNo: 1,
	})

	// Also seed a write-phase incident in verify with write tool_call: MUST NOT requeue even under requeue policy.
	incWritePhase, _, _ := st.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID: "tenant-r", AlertFingerprint: "order:norequeue", AlertName: "WriteAlert",
		Service: "order", Status: store.StatusRunning, Phase: "remediate",
	})

	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New(fakeLab.URL, 4, gateway.WithApprovalBackend(st, bus, 5*time.Second))
	mgr := sidecar.NewManager("node", script, gw).WithMode("mock")
	sched := scheduler.New(st, bus, mgr, 4)
	defer sched.Shutdown()

	report, err := sched.Recover(ctx, scheduler.RecoveryOptions{
		ReadOnlyPolicy: scheduler.RecoveryPolicyRequeue,
	})
	if err != nil {
		t.Fatalf("Recover requeue failed: %v", err)
	}
	if len(report.RequeuedIncidents) != 1 || report.RequeuedIncidents[0] != incRO.ID {
		t.Fatalf("expected %s requeued, got %+v", incRO.ID, report)
	}
	if len(report.TerminatedIncidents) != 1 || report.TerminatedIncidents[0] != incWritePhase.ID {
		t.Fatalf("expected %s terminated (not requeued), got %+v", incWritePhase.ID, report)
	}

	// Second Recover while incRO is actively running in-process must skip it (no duplicate spawn!).
	report2, err := sched.Recover(ctx, scheduler.RecoveryOptions{
		ReadOnlyPolicy: scheduler.RecoveryPolicyRequeue,
	})
	if err != nil {
		t.Fatalf("second Recover failed: %v", err)
	}
	if len(report2.RequeuedIncidents) != 0 || len(report2.TerminatedIncidents) != 0 {
		t.Fatalf("expected second Recover to skip active requeued incident, got %+v", report2)
	}

	// Wait for requeued mock run to reach waiting_approval, then reject so it completes cleanly.
	deadline := time.Now().Add(5 * time.Second)
	var approvalID string
	for time.Now().Before(deadline) {
		apps, _ := st.ListApprovalsByIncident(ctx, "tenant-r", incRO.ID)
		for _, a := range apps {
			if a.Status == store.ApprovalPending {
				approvalID = a.ID
				break
			}
		}
		if approvalID != "" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatalf("timed out waiting for requeued incident to reach approval gate")
	}
	_, _ = st.DecideApproval(ctx, "tenant-r", approvalID, store.ApprovalRejected, "sre", "test cleanup")
	_ = bus.PublishDecision(ctx, eventbus.ApprovalDecision{
		ApprovalID: approvalID, IncidentID: incRO.ID, Status: store.ApprovalRejected, Reviewer: "sre", Reason: "test cleanup",
	})

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := st.GetIncident(ctx, "tenant-r", incRO.ID)
		if !store.IsActiveIncidentStatus(got.Status) {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Verify Session Tree remains strictly single-rooted with monotonic seq_no and no duplicate root node.
	nodes, _ := st.ListSessionNodes(ctx, "tenant-r", incRO.ID)
	seen := make(map[string]bool, len(nodes))
	var rootCount int
	var sawRecoveryNode bool
	for i, n := range nodes {
		if i > 0 && n.SeqNo <= nodes[i-1].SeqNo {
			t.Fatalf("expected strictly increasing seq_no at idx %d: prev=%d curr=%d", i, nodes[i-1].SeqNo, n.SeqNo)
		}
		if n.ParentID == nil {
			rootCount++
		} else if !seen[*n.ParentID] {
			t.Fatalf("invalid parent_id %s at node %d", *n.ParentID, i)
		}
		if n.Role == "system_summary" {
			sawRecoveryNode = true
		}
		seen[n.ID] = true
	}
	if rootCount != 1 {
		t.Fatalf("expected exactly 1 root node across crash+requeue, got %d", rootCount)
	}
	if !sawRecoveryNode {
		t.Fatalf("expected recovery system_summary node in resumed session tree")
	}
}
