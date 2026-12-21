package api_test

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/store"
)

func TestCreateIncidentSupportsBaselineOverrides(t *testing.T) {
	t.Setenv("OPSPI_HARNESS_ENABLED", "true")
	srv, _ := newTestServerWithOpts(t, api.Config{}, "pi-scripted", "", 0)

	// 1. Explicit baseline override: fork_join=false, harness_enabled=false
	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-ab", map[string]any{
		"alert_fingerprint": "api:baseline-override",
		"alert_name":        "BaselineOverrideAlert",
		"service":           "gateway",
		"severity":          "P1",
		"fork_join":         false,
		"harness_enabled":   false,
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}
	var baseCreated struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&baseCreated)
	resp.Body.Close()

	approvalID := waitForPendingApproval(t, srv.URL, "team-ab", baseCreated.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-ab", map[string]string{
		"decision": "approve",
		"reviewer": "sre-ab",
		"reason":   "baseline override test",
	})
	decResp.Body.Close()

	baseInc := waitForTerminalIncident(t, srv.URL, "team-ab", baseCreated.IncidentID)
	if baseInc.Status != store.StatusCompleted {
		t.Fatalf("expected baseline completed, got %s (err=%s)", baseInc.Status, baseInc.ErrorMessage)
	}
	baseMetrics := store.ParseMetrics(baseInc.MetricsJSON)
	if baseMetrics == nil || len(baseMetrics.Stages) != 1 || baseMetrics.Stages[0].Stage != "full" {
		t.Fatalf("expected full single-branch stage metrics for baseline override, got %+v", baseMetrics)
	}
	var baseReport struct {
		HarnessEnabled bool `json:"harness_enabled"`
	}
	_ = json.Unmarshal(baseInc.ResultJSON, &baseReport)
	if baseReport.HarnessEnabled {
		t.Fatalf("expected harness_enabled=false on baseline override")
	}

	// 2. Explicit opspi override: fork_join=true, harness_enabled=true -> 4 stages & evidence_verification present
	resp2 := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-ab", map[string]any{
		"alert_fingerprint": "api:opspi-override",
		"alert_name":        "OpsPiOverrideAlert",
		"service":           "gateway",
		"severity":          "P1",
		"fork_join":         true,
		"harness_enabled":   true,
	})
	if resp2.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp2.StatusCode)
	}
	var opsCreated struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&opsCreated)
	resp2.Body.Close()

	approvalID2 := waitForPendingApproval(t, srv.URL, "team-ab", opsCreated.IncidentID)
	decResp2 := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID2+"/decision", "team-ab", map[string]string{
		"decision": "approve",
		"reviewer": "sre-ab",
		"reason":   "opspi override test",
	})
	decResp2.Body.Close()

	opsInc := waitForTerminalIncident(t, srv.URL, "team-ab", opsCreated.IncidentID)
	if opsInc.Status != store.StatusCompleted {
		t.Fatalf("expected opspi completed, got %s (err=%s)", opsInc.Status, opsInc.ErrorMessage)
	}
	opsMetrics := store.ParseMetrics(opsInc.MetricsJSON)
	if opsMetrics == nil || len(opsMetrics.Stages) != 4 {
		t.Fatalf("expected 4 Fork-Join stages for opspi override, got %+v", opsMetrics)
	}
	var opsReport struct {
		HarnessEnabled       bool `json:"harness_enabled"`
		EvidenceVerification any  `json:"evidence_verification"`
	}
	_ = json.Unmarshal(opsInc.ResultJSON, &opsReport)
	if !opsReport.HarnessEnabled || opsReport.EvidenceVerification == nil {
		t.Fatalf("expected harness_enabled=true and evidence_verification on opspi override, got %+v", opsReport)
	}
}
