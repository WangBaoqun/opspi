package api_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
)

func bootServerWithSharedStore(t *testing.T, st store.Store, labURL string, runRecovery bool) (*httptest.Server, *scheduler.Scheduler, eventbus.EventBus) {
	t.Helper()
	bus := eventbus.NewMemoryBus()
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New(labURL, 4, gateway.WithApprovalBackend(st, bus, 10*time.Second))
	mgr := sidecar.NewManager("node", script, gw).WithMode("mock")
	sched := scheduler.New(st, bus, mgr, 4)

	if runRecovery {
		if _, err := sched.Recover(context.Background(), scheduler.RecoveryOptions{
			ReadOnlyPolicy: scheduler.RecoveryPolicyTerminate,
		}); err != nil {
			t.Fatalf("Recover failed: %v", err)
		}
	}

	srv := httptest.NewServer(api.NewServer(st, bus, sched, api.Config{
		RateRPS:   100,
		RateBurst: 100,
	}).Handler())
	t.Cleanup(func() {
		sched.Shutdown()
		srv.Close()
		_ = bus.Close()
	})
	return srv, sched, bus
}

func TestCrashRestartRecoveryEndToEnd(t *testing.T) {
	sharedStore := store.NewMemoryStore()
	defer sharedStore.Close()

	var faultWriteCalls atomic.Int32
	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/debug/fault" {
			faultWriteCalls.Add(1)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}))
	defer fakeLab.Close()

	// --- Server generation #1: create a real incident and let it reach waiting_approval ---
	srv1, sched1, bus1 := bootServerWithSharedStore(t, sharedStore, fakeLab.URL, false)

	resp := doJSON(t, http.MethodPost, srv1.URL+"/api/v1/incidents", "team-ops", map[string]string{
		"alert_fingerprint": "order:crash_waiting",
		"alert_name":        "CheckoutLatencyCrash",
		"service":           "gateway",
		"severity":          "P1",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}
	var created struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()

	oldApprovalID := waitForPendingApproval(t, srv1.URL, "team-ops", created.IncidentID)

	// Simulate an ungraceful process crash by closing the HTTP server / bus without cancelling
	// persistent state in sharedStore (and resetting the incident/approval back to waiting_approval
	// because sched1.Shutdown cancels its in-process context).
	srv1.Close()
	sched1.Shutdown()
	_ = bus1.Close()

	// Reconstruct the exact pre-crash durable snapshot in sharedStore:
	// 1) Waiting-approval incident with pending write approval.
	ctx := context.Background()
	crashedWaitID := created.IncidentID
	crashedWaitAppID := oldApprovalID
	_ = sharedStore.UpdateIncidentState(ctx, crashedWaitID, store.StatusWaitingApproval, "remediate", nil, nil, "")
	// Replace crashed approval row with a fresh pending row simulating crash before graceful shutdown.
	freshPending, _ := sharedStore.CreateApproval(ctx, store.ToolApproval{
		IncidentID: crashedWaitID,
		TenantID:   "team-ops",
		ToolCallID: "tc-crash-rb",
		ToolName:   "k8s_rollback",
		ArgsJSON:   json.RawMessage(`{"service":"order","revision":12}`),
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalPending,
	})
	crashedWaitAppID = freshPending.ID

	// 2) Running incident stuck in read-only investigate phase.
	crashedRO, _, _ := sharedStore.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID:         "team-ops",
		AlertFingerprint: "order:crash_readonly",
		AlertName:        "ReadOnlyCrash",
		Service:          "order",
		Severity:         "P2",
		Status:           store.StatusRunning,
		Phase:            "investigate",
	})
	_, _ = sharedStore.AppendSessionNode(ctx, store.SessionNode{
		IncidentID:  crashedRO.ID,
		BranchName:  "main",
		Role:        "user",
		ContentJSON: json.RawMessage(`{"alert":"ReadOnlyCrash"}`),
		SeqNo:       0,
	})

	// --- Server generation #2: restart against the SAME store with startup recovery ---
	srv2, _, _ := bootServerWithSharedStore(t, sharedStore, fakeLab.URL, true)

	// Verify waiting_approval incident is cancelled and pending approval is expired.
	getWait := doJSON(t, http.MethodGet, srv2.URL+"/api/v1/incidents/"+crashedWaitID, "team-ops", nil)
	var waitDetail struct {
		Incident  store.Incident       `json:"incident"`
		Approvals []store.ToolApproval `json:"approvals"`
	}
	_ = json.NewDecoder(getWait.Body).Decode(&waitDetail)
	getWait.Body.Close()
	if waitDetail.Incident.Status != store.StatusCancelled {
		t.Fatalf("expected crashed waiting_approval incident cancelled, got %+v", waitDetail.Incident)
	}
	foundExpired := false
	for _, a := range waitDetail.Approvals {
		if a.ID == crashedWaitAppID && a.Status == store.ApprovalExpired && a.Reviewer == "system-recovery" {
			foundExpired = true
		}
	}
	if !foundExpired {
		t.Fatalf("expected crashed approval %s expired by system-recovery, got %+v", crashedWaitAppID, waitDetail.Approvals)
	}

	// Stale approval decision after restart MUST be rejected with 409 Conflict and NOT call write tool.
	staleDec := doJSON(t, http.MethodPost, srv2.URL+"/api/v1/approvals/"+crashedWaitAppID+"/decision", "team-ops", map[string]string{
		"decision": "approve",
		"reviewer": "sre-late",
		"reason":   "stale browser click",
	})
	staleDec.Body.Close()
	if staleDec.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for stale approval after restart, got %d", staleDec.StatusCode)
	}
	if faultWriteCalls.Load() != 0 {
		t.Fatalf("expected zero high-risk write tool calls after restart recovery, got %d", faultWriteCalls.Load())
	}

	// Verify read-only crashed incident is terminated to failed.
	getRO := doJSON(t, http.MethodGet, srv2.URL+"/api/v1/incidents/"+crashedRO.ID, "team-ops", nil)
	var roDetail struct {
		Incident store.Incident `json:"incident"`
	}
	_ = json.NewDecoder(getRO.Body).Decode(&roDetail)
	getRO.Body.Close()
	if roDetail.Incident.Status != store.StatusFailed {
		t.Fatalf("expected crashed read-only incident failed, got %+v", roDetail.Incident)
	}

	// Verify Session Tree contains structured recovery audit node.
	treeResp := doJSON(t, http.MethodGet, srv2.URL+"/api/v1/incidents/"+crashedRO.ID+"/tree", "team-ops", nil)
	var treeBody struct {
		Nodes []store.SessionNode `json:"nodes"`
	}
	_ = json.NewDecoder(treeResp.Body).Decode(&treeBody)
	treeResp.Body.Close()
	if len(treeBody.Nodes) != 2 || treeBody.Nodes[1].Role != "system_summary" || !strings.Contains(string(treeBody.Nodes[1].ContentJSON), "terminated_readonly") {
		t.Fatalf("expected recovery audit node in tree, got %+v", treeBody.Nodes)
	}

	// Verify SSE streams recovery event + terminal event on restarted server.
	sseReq, _ := http.NewRequest(http.MethodGet, srv2.URL+"/api/v1/incidents/"+crashedWaitID+"/events", nil)
	sseReq.Header.Set("X-Tenant-ID", "team-ops")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	defer sseResp.Body.Close()
	var sawRecovery, sawCancelled bool
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "event: recovery" {
			sawRecovery = true
		}
		if line == "event: cancelled" {
			sawCancelled = true
		}
	}
	if !sawRecovery || !sawCancelled {
		t.Fatalf("expected recovery and cancelled SSE events, sawRecovery=%v sawCancelled=%v", sawRecovery, sawCancelled)
	}

	// Verify same alert fingerprints can be accepted as fresh incidents right after recovery!
	for _, fp := range []string{"order:crash_waiting", "order:crash_readonly"} {
		reResp := doJSON(t, http.MethodPost, srv2.URL+"/api/v1/incidents", "team-ops", map[string]string{
			"alert_fingerprint": fp,
			"alert_name":        "ReTriggeredAfterRestart",
			"service":           "gateway",
		})
		if reResp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202 for re-alert %s, got %d", fp, reResp.StatusCode)
		}
		var reBody struct {
			IncidentID   string `json:"incident_id"`
			Deduplicated bool   `json:"deduplicated"`
		}
		_ = json.NewDecoder(reResp.Body).Decode(&reBody)
		reResp.Body.Close()
		if reBody.Deduplicated || reBody.IncidentID == crashedWaitID || reBody.IncidentID == crashedRO.ID {
			t.Fatalf("expected fresh non-deduplicated incident for %s, got %+v", fp, reBody)
		}
		cResp := doJSON(t, http.MethodPost, srv2.URL+"/api/v1/incidents/"+reBody.IncidentID+"/cancel", "team-ops", nil)
		cResp.Body.Close()
	}
}
