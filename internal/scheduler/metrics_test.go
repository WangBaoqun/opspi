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
)

func TestIncidentMetricsTrackerNoDoubleCountAndPreservesCancelledBranches(t *testing.T) {
	base := time.Now().Add(-500 * time.Millisecond)
	tr := newIncidentMetricsTracker(base)

	// Stage 1: triage emits stage_metrics AND returns same metrics in JSON -> must NOT double-count.
	sTriage := tr.startStage("triage", "main")
	triageRaw := json.RawMessage(`{"stage":"triage","branch":"main","status":"completed","input_tokens":100,"output_tokens":20,"cache_tokens":30,"total_tokens":150,"llm_turns":2,"tool_calls":2,"duration_ms":80,"phase_gate_blocks":1,"harness_guard_count":1}`)
	tr.recordEventPayload(sTriage, triageRaw)
	tr.recordResultJSON(sTriage, json.RawMessage(`{"summary":"ok","metrics":`+string(triageRaw)+`}`))
	tr.finalizeStage(sTriage, 85*time.Millisecond, "completed")
	tr.setPhaseDuration("triage", 85*time.Millisecond)

	// Stage 2: Fork-Join parallel branches (one completed, one cancelled after partial token usage, one failed).
	sB1 := tr.startStage("investigate_branch", "hyp-order-db")
	tr.recordEventPayload(sB1, json.RawMessage(`{"stage":"investigate_branch","branch":"hyp-order-db","status":"completed","input_tokens":200,"output_tokens":50,"cache_tokens":100,"total_tokens":350,"llm_turns":3,"tool_calls":4,"duration_ms":120,"evidence_rejections":1,"harness_guard_count":1}`))
	tr.finalizeStage(sB1, 120*time.Millisecond, "completed")

	sB2 := tr.startStage("investigate_branch", "hyp-inventory-redis")
	tr.recordEventPayload(sB2, json.RawMessage(`{"stage":"investigate_branch","branch":"hyp-inventory-redis","status":"cancelled","input_tokens":90,"output_tokens":10,"cache_tokens":20,"total_tokens":120,"llm_turns":1,"tool_calls":1,"duration_ms":60}`))
	tr.finalizeStage(sB2, 65*time.Millisecond, "cancelled")

	sB3 := tr.startStage("investigate_branch", "hyp-gateway-cfg")
	tr.recordEventPayload(sB3, json.RawMessage(`{"stage":"investigate_branch","branch":"hyp-gateway-cfg","status":"failed","input_tokens":40,"output_tokens":5,"cache_tokens":0,"total_tokens":45,"llm_turns":1,"tool_calls":1,"duration_ms":40}`))
	tr.finalizeStage(sB3, 45*time.Millisecond, "failed")
	tr.setPhaseDuration("investigate", 125*time.Millisecond)

	snap := tr.snapshot(base.Add(400 * time.Millisecond))

	if snap.InputTokens != 430 || snap.OutputTokens != 85 || snap.CacheTokens != 150 || snap.TotalTokens != 665 {
		t.Fatalf("unexpected aggregated tokens: %+v", snap)
	}
	if snap.LLMTurns != 7 || snap.ToolCalls != 8 {
		t.Fatalf("expected llm_turns=7 tool_calls=8, got %+v", snap)
	}
	if snap.HarnessGuardCount != 2 || snap.PhaseGateBlocks != 1 || snap.EvidenceRejections != 1 {
		t.Fatalf("unexpected harness stats: %+v", snap)
	}
	if snap.TriageDurationMS != 85 || snap.InvestigateDurationMS != 125 || snap.TotalDurationMS != 400 {
		t.Fatalf("unexpected durations: %+v", snap)
	}
	if len(snap.Stages) != 4 {
		t.Fatalf("expected 4 stage entries, got %d", len(snap.Stages))
	}
	if snap.Stages[2].Status != "cancelled" || snap.Stages[3].Status != "failed" {
		t.Fatalf("expected cancelled/failed statuses preserved, got %+v %+v", snap.Stages[2], snap.Stages[3])
	}
}

func TestSchedulerPersistsAggregatedMetricsOnCompleteAndCancel(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")

	t.Run("completed pi-scripted Fork-Join aggregates all stages", func(t *testing.T) {
		st := store.NewMemoryStore()
		bus := eventbus.NewMemoryBus()
		gw := gateway.New("http://127.0.0.1:18999", 4, gateway.WithApprovalBackend(st, bus, 10*time.Second))
		mgr := sidecar.NewManager("node", script, gw).WithMode("pi-scripted")
		sched := New(st, bus, mgr, 4)
		defer sched.Shutdown()

		inc, _, err := sched.Submit(context.Background(), SubmitRequest{
			TenantID:         "team-m",
			AlertFingerprint: "metrics:complete",
			AlertName:        "MetricsComplete",
			Service:          "gateway",
			Severity:         "P1",
		})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}

		// Approve rollback during merge stage.
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			approvals, _ := st.ListApprovalsByIncident(context.Background(), "team-m", inc.ID)
			for _, a := range approvals {
				if a.Status == store.ApprovalPending {
					// Even while paused on HITL approval in merge, live merge tokens must already be persisted.
					waitingInc, gErr := st.GetIncident(context.Background(), "team-m", inc.ID)
					if gErr != nil {
						t.Fatalf("get waiting incident: %v", gErr)
					}
					wm := store.ParseMetrics(waitingInc.MetricsJSON)
					if wm == nil || len(wm.Stages) < 4 {
						t.Fatalf("expected live merge stage persisted while waiting_approval, got %+v", wm)
					}
					var mergeLive *store.StageMetrics
					for i := range wm.Stages {
						if wm.Stages[i].Stage == "merge" {
							mergeLive = &wm.Stages[i]
							break
						}
					}
					if mergeLive == nil || mergeLive.TotalTokens <= 0 || mergeLive.LLMTurns < 1 {
						t.Fatalf("expected positive live merge tokens/turns while waiting_approval, got %+v", mergeLive)
					}

					updated, err := st.DecideApproval(context.Background(), "team-m", a.ID, store.ApprovalApproved, "sre", "ok")
					if err == nil {
						_ = bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
							ApprovalID: updated.ID, IncidentID: inc.ID, Status: updated.Status, Reviewer: updated.Reviewer, Reason: updated.DecisionReason,
						})
					}
					goto waitDone
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatal("timed out waiting for pending approval")

	waitDone:
		var final store.Incident
		deadline = time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			final, _ = st.GetIncident(context.Background(), "team-m", inc.ID)
			if !store.IsActiveIncidentStatus(final.Status) {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if final.Status != store.StatusCompleted {
			t.Fatalf("expected completed, got %s (err=%s)", final.Status, final.ErrorMessage)
		}

		m := store.ParseMetrics(final.MetricsJSON)
		if m == nil {
			t.Fatalf("expected persisted metrics_json, got %s", string(final.MetricsJSON))
		}
		if final.TotalTokens <= 0 || final.TotalTokens != m.TotalTokens {
			t.Fatalf("expected matching positive TotalTokens (col=%d json=%d)", final.TotalTokens, m.TotalTokens)
		}
		// triage + 2 investigate branches + merge = 4 stages
		if len(m.Stages) != 4 {
			t.Fatalf("expected 4 stages, got %d (%+v)", len(m.Stages), m.Stages)
		}
		if m.LLMTurns < 4 || m.ToolCalls < 4 || m.TotalDurationMS <= 0 {
			t.Fatalf("unexpected aggregated metrics: %+v", m)
		}
		if m.TriageDurationMS <= 0 || m.InvestigateDurationMS <= 0 || m.MergeDurationMS <= 0 {
			t.Fatalf("expected positive phase durations: %+v", m)
		}
		// Ensure stage_metrics did not pollute cold session_nodes.
		nodes, _ := st.ListSessionNodes(context.Background(), "team-m", inc.ID)
		for _, n := range nodes {
			if n.Role == "stage_metrics" {
				t.Fatalf("stage_metrics must not be persisted as a session_node")
			}
		}
	})

	t.Run("cancelled while waiting approval preserves consumed tokens", func(t *testing.T) {
		st := store.NewMemoryStore()
		bus := eventbus.NewMemoryBus()
		gw := gateway.New("http://127.0.0.1:18999", 4, gateway.WithApprovalBackend(st, bus, 10*time.Second))
		mgr := sidecar.NewManager("node", script, gw).WithMode("pi-scripted")
		sched := New(st, bus, mgr, 4)
		defer sched.Shutdown()

		inc, _, err := sched.Submit(context.Background(), SubmitRequest{
			TenantID:         "team-mc",
			AlertFingerprint: "metrics:cancel",
			AlertName:        "MetricsCancel",
			Service:          "gateway",
			Severity:         "P1",
		})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}

		// Wait until merge stage hits approval gate (triage + both branches + partial merge have run).
		deadline := time.Now().Add(15 * time.Second)
		found := false
		for time.Now().Before(deadline) {
			approvals, _ := st.ListApprovalsByIncident(context.Background(), "team-mc", inc.ID)
			if len(approvals) > 0 {
				found = true
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if !found {
			t.Fatal("timed out waiting for approval gate")
		}

		if err := sched.Cancel(context.Background(), "team-mc", inc.ID, "abort to verify metrics"); err != nil {
			t.Fatalf("cancel: %v", err)
		}

		var final store.Incident
		deadline = time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			final, _ = st.GetIncident(context.Background(), "team-mc", inc.ID)
			if !store.IsActiveIncidentStatus(final.Status) {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if final.Status != store.StatusCancelled {
			t.Fatalf("expected cancelled, got %s", final.Status)
		}

		m := store.ParseMetrics(final.MetricsJSON)
		if m == nil || final.TotalTokens <= 0 || final.TotalTokens != m.TotalTokens {
			t.Fatalf("cancelled incident lost consumed tokens: total=%d metrics=%+v", final.TotalTokens, m)
		}
		if len(m.Stages) < 3 {
			t.Fatalf("expected at least triage + 2 branches preserved on cancel, got %d (%+v)", len(m.Stages), m.Stages)
		}
	})
}
