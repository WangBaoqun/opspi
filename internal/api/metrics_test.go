package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/store"
)

func TestIncidentAPIReturnsMetricsAndSupportsLegacyRecords(t *testing.T) {
	t.Run("pi-scripted incident detail and list expose usage and latency metrics", func(t *testing.T) {
		t.Setenv("OPSPI_PI_SCRIPT_SCENARIO", "out-of-phase")
		t.Setenv("OPSPI_HARNESS_ENABLED", "true")

		srv, _ := newTestServerWithOpts(t, api.Config{}, "pi-scripted", "", 0)

		resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-api-m", map[string]string{
			"alert_fingerprint": "metrics:api_e2e",
			"alert_name":        "APIMetricsE2E",
			"service":           "gateway",
			"severity":          "P1",
		})
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202, got %d", resp.StatusCode)
		}
		var createRes struct {
			IncidentID string `json:"incident_id"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&createRes)
		resp.Body.Close()

		approvalID := waitForPendingApproval(t, srv.URL, "team-api-m", createRes.IncidentID)
		decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-api-m", map[string]string{
			"decision": "approve",
			"reviewer": "sre-metrics",
			"reason":   "metrics e2e",
		})
		decResp.Body.Close()

		inc := waitForTerminalIncident(t, srv.URL, "team-api-m", createRes.IncidentID)
		if inc.Status != store.StatusCompleted {
			t.Fatalf("expected completed, got %s", inc.Status)
		}

		m := store.ParseMetrics(inc.MetricsJSON)
		if m == nil || inc.TotalTokens <= 0 || m.TotalTokens != inc.TotalTokens {
			t.Fatalf("detail API missing metrics: total=%d raw=%s", inc.TotalTokens, string(inc.MetricsJSON))
		}
		if m.LLMTurns < 4 || m.ToolCalls < 4 || m.PhaseGateBlocks != 1 || m.TotalDurationMS <= 0 {
			t.Fatalf("unexpected detail metrics: %+v", m)
		}

		// List API must include the same metrics.
		listResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents?limit=10", "team-api-m", nil)
		defer listResp.Body.Close()
		if listResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on list, got %d", listResp.StatusCode)
		}
		var listBody struct {
			Incidents []store.Incident `json:"incidents"`
		}
		if err := json.NewDecoder(listResp.Body).Decode(&listBody); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		if len(listBody.Incidents) != 1 || listBody.Incidents[0].TotalTokens != inc.TotalTokens {
			t.Fatalf("list API metrics mismatch: %+v", listBody.Incidents)
		}
		if store.ParseMetrics(listBody.Incidents[0].MetricsJSON) == nil {
			t.Fatalf("list API missing structured metrics field")
		}
	})

	t.Run("legacy incidents without metrics return cleanly", func(t *testing.T) {
		st := store.NewMemoryStore()
		legacy, _, err := st.CreateOrReuseActiveIncident(context.Background(), store.Incident{
			TenantID:         "team-legacy",
			AlertFingerprint: "legacy:old",
			AlertName:        "LegacyAlert",
			Service:          "order",
			Severity:         "P2",
			Status:           store.StatusCompleted,
		})
		if err != nil {
			t.Fatalf("seed legacy incident: %v", err)
		}
		srv := newConsoleTestServer(t, st, api.Config{})

		detailResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+legacy.ID, "team-legacy", nil)
		defer detailResp.Body.Close()
		if detailResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for legacy detail, got %d", detailResp.StatusCode)
		}
		var detail struct {
			Incident store.Incident `json:"incident"`
		}
		if err := json.NewDecoder(detailResp.Body).Decode(&detail); err != nil {
			t.Fatalf("decode legacy detail: %v", err)
		}
		if detail.Incident.TotalTokens != 0 || store.ParseMetrics(detail.Incident.MetricsJSON) != nil {
			t.Fatalf("unexpected metrics on legacy incident: %+v", detail.Incident)
		}

		listResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents", "team-legacy", nil)
		defer listResp.Body.Close()
		if listResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for legacy list, got %d", listResp.StatusCode)
		}
	})
}
