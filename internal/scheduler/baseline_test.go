package scheduler

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func boolPtr(v bool) *bool { return &v }

func approveAndWaitComplete(t *testing.T, st store.Store, bus eventbus.EventBus, tenant, incidentID string) store.Incident {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	approved := false
	for time.Now().Before(deadline) {
		if !approved {
			approvals, _ := st.ListApprovalsByIncident(context.Background(), tenant, incidentID)
			for _, a := range approvals {
				if a.Status == store.ApprovalPending {
					updated, err := st.DecideApproval(context.Background(), tenant, a.ID, store.ApprovalApproved, "eval-sre", "ok")
					if err == nil {
						_ = bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
							ApprovalID: updated.ID,
							IncidentID: incidentID,
							Status:     updated.Status,
							Reviewer:   updated.Reviewer,
							Reason:     updated.DecisionReason,
						})
						approved = true
					}
					break
				}
			}
		}
		inc, _ := st.GetIncident(context.Background(), tenant, incidentID)
		if !store.IsActiveIncidentStatus(inc.Status) {
			return inc
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for incident %s completion", incidentID)
	return store.Incident{}
}

func TestSchedulerSingleBranchBaselineToggleAndOTel(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	provider, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName:  "opspi-baseline-test",
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("init telemetry: %v", err)
	}
	defer func() { _ = provider.Shutdown(context.Background()) }()

	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	gw := gateway.New("http://127.0.0.1:18999", 4, gateway.WithApprovalBackend(st, bus, 20*time.Second))
	mgr := sidecar.NewManager("node", script, gw).WithMode("pi-scripted")
	// Default scheduler has Fork-Join enabled; per-request override switches to clean Vanilla Pi baseline.
	sched := New(st, bus, mgr, 4)
	defer sched.Shutdown()

	inc, _, err := sched.Submit(context.Background(), SubmitRequest{
		TenantID:         "team-base",
		AlertFingerprint: "baseline:single",
		AlertName:        "BaselineSingleBranch",
		Service:          "gateway",
		Severity:         "P1",
		ForkJoin:         boolPtr(false),
		HarnessEnabled:   boolPtr(false),
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	final := approveAndWaitComplete(t, st, bus, "team-base", inc.ID)
	if final.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s (err=%s)", final.Status, final.ErrorMessage)
	}

	// Verify report explicitly records harness_enabled=false and no evidence_verification.
	var report struct {
		HarnessEnabled       bool `json:"harness_enabled"`
		GuardEventsCount     int  `json:"guard_events_count"`
		EvidenceVerification any  `json:"evidence_verification"`
	}
	if err := json.Unmarshal(final.ResultJSON, &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if report.HarnessEnabled || report.GuardEventsCount != 0 || report.EvidenceVerification != nil {
		t.Fatalf("expected clean Vanilla Pi baseline report, got %+v", report)
	}

	// Verify metrics persisted single full stage with positive tokens, turns, tools, and duration.
	m := store.ParseMetrics(final.MetricsJSON)
	if m == nil || len(m.Stages) != 1 || m.Stages[0].Stage != "full" {
		t.Fatalf("expected full single-branch stage metrics, got %+v", m)
	}
	if final.TotalTokens <= 0 || m.TotalTokens != final.TotalTokens || m.LLMTurns < 3 || m.ToolCalls < 3 {
		t.Fatalf("unexpected single-branch metrics: total=%d metrics=%+v", final.TotalTokens, m)
	}
	if m.HarnessGuardCount != 0 {
		t.Fatalf("expected zero harness guards in baseline mode, got %d", m.HarnessGuardCount)
	}

	// Verify session tree stays strictly on main branch.
	nodes, _ := st.ListSessionNodes(context.Background(), "team-base", inc.ID)
	for _, n := range nodes {
		if n.BranchName != "main" {
			t.Fatalf("expected only main branch nodes in single-branch mode, got %q", n.BranchName)
		}
	}

	// Verify OTel span tree recorded incident.run (single_branch) -> incident.single, zero investigate.branch spans.
	var sawRun, sawSingle, sawBranch bool
	for _, sp := range exp.GetSpans() {
		attrs := make(map[string]attribute.Value, len(sp.Attributes))
		for _, kv := range sp.Attributes {
			attrs[string(kv.Key)] = kv.Value
		}
		switch sp.Name {
		case "incident.run":
			if attrs["opspi.incident_id"].AsString() == inc.ID {
				sawRun = true
				if attrs["opspi.fork_join_enabled"].AsBool() || attrs["opspi.execution_mode"].AsString() != "single_branch" {
					t.Fatalf("unexpected incident.run mode attrs: %+v", attrs)
				}
			}
		case "incident.single":
			if attrs["opspi.incident_id"].AsString() == inc.ID {
				sawSingle = true
			}
		case "investigate.branch":
			if attrs["opspi.incident_id"].AsString() == inc.ID {
				sawBranch = true
			}
		}
	}
	if !sawRun || !sawSingle || sawBranch {
		t.Fatalf("unexpected OTel spans for single-branch run: run=%v single=%v branch=%v", sawRun, sawSingle, sawBranch)
	}
}

func TestSchedulerWithForkJoinEnabledDefaultFalse(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	gw := gateway.New("http://127.0.0.1:18999", 4, gateway.WithApprovalBackend(st, bus, 20*time.Second))
	mgr := sidecar.NewManager("node", script, gw).WithMode("mock")
	sched := New(st, bus, mgr, 4).WithForkJoinEnabled(false)
	defer sched.Shutdown()

	inc, _, err := sched.Submit(context.Background(), SubmitRequest{
		TenantID:         "team-def",
		AlertFingerprint: "baseline:default-off",
		AlertName:        "DefaultOffSingleBranch",
		Service:          "gateway",
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	final := approveAndWaitComplete(t, st, bus, "team-def", inc.ID)
	if final.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s", final.Status)
	}
	m := store.ParseMetrics(final.MetricsJSON)
	if m == nil || len(m.Stages) != 1 || m.Stages[0].Stage != "full" {
		t.Fatalf("expected full single-branch stage when WithForkJoinEnabled(false), got %+v", m)
	}
}
