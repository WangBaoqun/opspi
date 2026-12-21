package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/lab/scenarios"
)

func TestBuildDatasetCoversAll20ScenariosWithoutLeakage(t *testing.T) {
	ds, err := BuildDataset()
	if err != nil {
		t.Fatalf("BuildDataset: %v", err)
	}
	all := scenarios.List()
	if len(ds) != len(all) || len(ds) < 15 {
		t.Fatalf("expected %d cases matching lab/scenarios, got %d", len(all), len(ds))
	}

	seen := make(map[string]bool, len(ds))
	for _, ec := range ds {
		if seen[ec.ID] {
			t.Fatalf("duplicate case id %q", ec.ID)
		}
		seen[ec.ID] = true
		if ec.AlertName == "" || ec.Summary == "" || ec.EntryService == "" {
			t.Fatalf("case %s missing alert input fields: %+v", ec.ID, ec)
		}
		if ec.FaultCommand.Fault != ec.ID || len(ec.FaultCommand.Targets) == 0 || ec.FaultCommand.CheckoutCalls < 1 {
			t.Fatalf("case %s invalid fault command: %+v", ec.ID, ec.FaultCommand)
		}
		if len(ec.ExpectedRule.ExpectedServices) == 0 || len(ec.ExpectedRule.SignatureKeywords) == 0 {
			t.Fatalf("case %s missing grading rules: %+v", ec.ID, ec.ExpectedRule)
		}
		if ec.CleanupAction.Fault != "reset" || len(ec.CleanupAction.Services) != 3 {
			t.Fatalf("case %s invalid cleanup action: %+v", ec.ID, ec.CleanupAction)
		}
		// Ensure alert text never leaks the raw injected fault name.
		if strings.Contains(strings.ToLower(ec.AlertName+" "+ec.Summary), strings.ToLower(ec.ID)) {
			t.Fatalf("case %s leaks raw fault name in alert prompt", ec.ID)
		}
	}
}

func TestFilterCases(t *testing.T) {
	ds, err := BuildDataset()
	if err != nil {
		t.Fatalf("BuildDataset: %v", err)
	}
	byName, err := FilterCases(ds, "slow_sql,noisy_log_oom", 0)
	if err != nil || len(byName) != 2 {
		t.Fatalf("filter by name failed: len=%d err=%v", len(byName), err)
	}
	byCat, err := FilterCases(ds, "category:artifact_noise", 2)
	if err != nil || len(byCat) != 2 {
		t.Fatalf("filter by category+limit failed: len=%d err=%v", len(byCat), err)
	}
	if _, err := FilterCases(ds, "nonexistent_case", 0); err == nil {
		t.Fatalf("expected error on unknown selector")
	}
}

func TestScoreCaseGroundingAndAggregation(t *testing.T) {
	ds, _ := BuildDataset()
	byID := make(map[string]EvalCase, len(ds))
	for _, ec := range ds {
		byID[ec.ID] = ec
	}

	// 1. Grounded OpsPi hit on slow_sql.
	good := ScoreCase(byID["slow_sql"], CaseOutcome{
		Group: GroupOpsPi,
		Incident: store.Incident{
			ID:          "inc-1",
			Status:      store.StatusCompleted,
			TotalTokens: 1200,
			MetricsJSON: store.MarshalMetrics(store.IncidentMetrics{
				InputTokens:        900,
				OutputTokens:       300,
				TotalTokens:        1200,
				LLMTurns:           5,
				ToolCalls:          6,
				TotalDurationMS:    420,
				HarnessGuardCount:  2,
				PhaseGateBlocks:    1,
				EvidenceRejections: 1,
			}),
			ResultJSON: json.RawMessage(`{
				"suspected_service": "order",
				"root_cause": "Missing index idx_user_status caused slow query 1502ms",
				"conclusion": "Confirmed via order logs",
				"cited_evidence": ["order_logs", "recent_commit_a1b2c3d"],
				"evidence_verification": {"status": "verified_after_retry", "checked_count": 2, "unverified_items": [], "retries": 1}
			}`),
		},
		Nodes: []store.SessionNode{
			{BranchName: "hyp-order-db", Role: "tool_call", ContentJSON: json.RawMessage(`{"tool":"query_logs","args":{"service":"order"}}`)},
			{BranchName: "hyp-order-db", Role: "tool_result", ContentJSON: json.RawMessage(`{"tool":"git_recent_commits","result":{"commit":"a1b2c3d"}}`)},
		},
	})
	if !good.RootCauseHit || !good.SignatureHit || good.Untraced || good.ForkedBranches != 1 {
		t.Fatalf("expected grounded hit on slow_sql, got %+v", good)
	}

	// 2. Unverified/hallucinated baseline report citing fabricated artifact & commit.
	bad := ScoreCase(byID["slow_sql"], CaseOutcome{
		Group: GroupBaseline,
		Incident: store.Incident{
			ID:          "inc-2",
			Status:      store.StatusCompleted,
			TotalTokens: 800,
			MetricsJSON: store.MarshalMetrics(store.IncidentMetrics{
				TotalTokens:     800,
				LLMTurns:        3,
				ToolCalls:       2,
				TotalDurationMS: 600,
			}),
			ResultJSON: json.RawMessage(`{
				"suspected_service": "gateway",
				"root_cause": "Blamed gateway timeout",
				"cited_evidence": ["artifact:art-fake-999", "recent_commit_dead999", "inventory_logs"]
			}`),
		},
		Nodes: []store.SessionNode{
			{BranchName: "main", Role: "tool_call", ContentJSON: json.RawMessage(`{"tool":"query_logs","args":{"service":"gateway"}}`)},
		},
	})
	if bad.RootCauseHit || !bad.Untraced || len(bad.UntracedReasons) < 3 {
		t.Fatalf("expected miss + 3 untraced reasons, got %+v", bad)
	}

	// 3. Multi-branch RequireAllTargets check.
	dualMiss := ScoreCase(byID["multi_branch_dual_5xx"], CaseOutcome{
		Group: GroupOpsPi,
		Incident: store.Incident{
			ID:         "inc-3",
			Status:     store.StatusCompleted,
			ResultJSON: json.RawMessage(`{"suspected_service":"order","root_cause":"NaN in discount_ratio","cited_evidence":["order_logs"]}`),
		},
		Nodes: []store.SessionNode{
			{BranchName: "main", Role: "tool_call", ContentJSON: json.RawMessage(`{"tool":"query_logs","args":{"service":"order"}}`)},
		},
	})
	if dualMiss.RootCauseHit {
		t.Fatalf("multi_branch_dual_5xx must miss when inventory root cause is omitted")
	}

	noiseSet := map[string]bool{"noisy_log_oom": true}
	baseSum := AggregateGroup(GroupBaseline, []CaseScore{bad}, noiseSet)
	opsSum := AggregateGroup(GroupOpsPi, []CaseScore{good}, noiseSet)
	delta := ComputeDelta(baseSum, opsSum)
	if delta.RootCauseHitRateDelta != 1.0 || delta.UntracedRateDelta != -1.0 || delta.HarnessGuardsDelta != 2 {
		t.Fatalf("unexpected A/B delta: %+v", delta)
	}

	report := EvalReport{
		GeneratedAt:    "2026-12-21T00:00:00Z",
		Mode:           ModeAB,
		SidecarMode:    "pi-scripted",
		ApprovalPolicy: ApprovalAutoApprove,
		CaseCount:      1,
		CaseIDs:        []string{"slow_sql"},
		Baseline:       &baseSum,
		OpsPi:          &opsSum,
		Delta:          delta,
		Results:        []CaseScore{bad, good},
	}
	dir := t.TempDir()
	mdPath := filepath.Join(dir, "report.md")
	jsonPath := filepath.Join(dir, "report.json")
	if err := WriteReports(report, mdPath, jsonPath); err != nil {
		t.Fatalf("WriteReports: %v", err)
	}
	mdRaw, err := os.ReadFile(mdPath)
	if err != nil || !strings.Contains(string(mdRaw), "Vanilla Pi 基线") || !strings.Contains(string(mdRaw), "slow_sql") {
		t.Fatalf("unexpected markdown report: err=%v body=%s", err, string(mdRaw))
	}
	var decoded EvalReport
	jsonRaw, err := os.ReadFile(jsonPath)
	if err != nil || json.Unmarshal(jsonRaw, &decoded) != nil || decoded.Delta == nil || decoded.Delta.RootCauseHitRateDelta != 1.0 {
		t.Fatalf("unexpected json report: err=%v body=%s", err, string(jsonRaw))
	}
}

type fakeLabService struct {
	name  string
	mu    sync.Mutex
	fault string
	logs  []string
}

func (f *fakeLabService) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_ = json.NewEncoder(w).Encode(map[string]any{"service": f.name, "status": "ok"})
		case "/debug/metrics":
			f.mu.Lock()
			errCnt := 0
			if f.fault != "" {
				errCnt = 2
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"service": f.name, "request_count": 3, "error_count": errCnt, "avg_latency_ms": 120})
		case "/debug/logs":
			f.mu.Lock()
			logs := append([]string(nil), f.logs...)
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"service": f.name, "logs": logs})
		case "/debug/fault":
			var body struct {
				Fault string `json:"fault"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			if body.Fault == "reset" {
				f.fault = ""
				f.logs = nil
			} else {
				f.fault = body.Fault
				if f.name == "order" && body.Fault == "noisy_log_oom" {
					for i := 0; i < 40; i++ {
						f.logs = append(f.logs, fmt.Sprintf("2026-12-21T00:00:00Z [INFO] [order] heartbeat ok worker=pool-%02d trace_id=tr-%04d", i%4, i))
					}
					f.logs = append(f.logs, "2026-12-21T00:00:01Z [ERROR] [order] fatal heap allocation failure out of memory oom_kill_count=1")
				} else {
					f.logs = append(f.logs, "2026-12-21T00:00:01Z [WARN] ["+f.name+"] slow query latency elevated")
				}
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"service": f.name, "ok": true})
		case "/api/checkout":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "simulated"})
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestRunnerABSmokePiScriptedEndToEnd(t *testing.T) {
	gw := &fakeLabService{name: "gateway"}
	ord := &fakeLabService{name: "order"}
	inv := &fakeLabService{name: "inventory"}
	sGW, sOrd, sInv := gw.server(), ord.server(), inv.server()
	defer sGW.Close()
	defer sOrd.Close()
	defer sInv.Close()

	runner, err := NewRunner(RunnerConfig{
		Mode:            ModeAB,
		SidecarMode:     "pi-scripted",
		SidecarScript:   filepath.Join("..", "sidecar-pi", "src", "rpc-bridge.mjs"),
		LabGatewayURL:   sGW.URL,
		LabOrderURL:     sOrd.URL,
		LabInventoryURL: sInv.URL,
		MaxInlineBytes:  2048,
		ApprovalPolicy:  ApprovalAutoApprove,
		CaseFilter:      "slow_sql,noisy_log_oom",
		CaseTimeout:     30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	report, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("runner.Run: %v", err)
	}
	if report.Baseline == nil || report.OpsPi == nil || report.Delta == nil {
		t.Fatalf("expected baseline, opspi, and delta in AB report: %+v", report)
	}
	if report.Baseline.TotalCases != 2 || report.OpsPi.TotalCases != 2 {
		t.Fatalf("expected 2 cases per group, got baseline=%d opspi=%d", report.Baseline.TotalCases, report.OpsPi.TotalCases)
	}
	if report.Baseline.CompletedCases != 2 || report.OpsPi.CompletedCases != 2 {
		t.Fatalf("expected all cases completed, got results=%+v", report.Results)
	}
	if report.Baseline.AvgTotalTokens <= 0 || report.OpsPi.AvgTotalTokens <= 0 {
		t.Fatalf("expected positive token metrics: base=%+v ops=%+v", report.Baseline, report.OpsPi)
	}
	if report.OpsPi.NoiseArtifactReadRate != 1.0 {
		t.Fatalf("expected opspi to read offloaded artifact on noisy_log_oom, got %+v", report.OpsPi)
	}
	if report.OpsPi.RootCauseHitRate != 1.0 {
		t.Fatalf("expected opspi hits on order cases, got %+v", report.OpsPi)
	}
	// Verify post-case cleanup left all 3 lab services healthy.
	for _, svc := range []*fakeLabService{gw, ord, inv} {
		svc.mu.Lock()
		fault := svc.fault
		svc.mu.Unlock()
		if fault != "" {
			t.Fatalf("expected lab service %s reset after eval, still has fault=%q", svc.name, fault)
		}
	}
	// Verify baseline ran single branch (0 forked branches) and opspi ran Fork-Join (2 forked branches).
	for _, sc := range report.Results {
		if sc.Group == GroupBaseline && sc.ForkedBranches != 0 {
			t.Fatalf("expected 0 forked branches for baseline %s, got %d", sc.CaseID, sc.ForkedBranches)
		}
		if sc.Group == GroupOpsPi && sc.ForkedBranches < 2 {
			t.Fatalf("expected >=2 forked branches for opspi %s, got %d", sc.CaseID, sc.ForkedBranches)
		}
	}
}
