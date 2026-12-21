package api_test

import (
	"bufio"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/store"
)

func TestPiHarnessGuardsVisibleInSSEAndSessionTree(t *testing.T) {
	cases := []struct {
		name      string
		scenario  string
		wantGuard string
	}{
		{
			name:      "phase-gate blocks out-of-phase rollback in triage",
			scenario:  "out-of-phase",
			wantGuard: `"guard":"phase-gate"`,
		},
		{
			name:      "doom-loop-guard steers repeated identical calls",
			scenario:  "doom-loop",
			wantGuard: `"guard":"doom-loop-guard"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OPSPI_PI_SCRIPT_SCENARIO", tc.scenario)
			t.Setenv("OPSPI_HARNESS_ENABLED", "true")

			srv, _ := newTestServerWithOpts(t, api.Config{}, "pi-scripted", "", 0)

			resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-harness", map[string]string{
				"alert_fingerprint": "harness:" + tc.scenario,
				"alert_name":        "HarnessGuardE2E",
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

			// Approve the legitimate k8s_rollback in Stage 3 (merge).
			approvalID := waitForPendingApproval(t, srv.URL, "team-harness", createRes.IncidentID)
			decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-harness", map[string]string{
				"decision": "approve",
				"reviewer": "sre-harness",
				"reason":   "verified after guard recovery",
			})
			decResp.Body.Close()

			inc := waitForTerminalIncident(t, srv.URL, "team-harness", createRes.IncidentID)
			if inc.Status != store.StatusCompleted {
				t.Fatalf("expected completed, got %s (err=%s)", inc.Status, inc.ErrorMessage)
			}

			// 1. Verify harness_guard node persisted in cold-tier Session Tree.
			treeResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/tree", "team-harness", nil)
			var treeBody struct {
				Nodes []store.SessionNode `json:"nodes"`
			}
			_ = json.NewDecoder(treeResp.Body).Decode(&treeBody)
			treeResp.Body.Close()

			var foundInTree bool
			for _, n := range treeBody.Nodes {
				if n.Role == "harness_guard" && n.PinnedEvidence && strings.Contains(string(n.ContentJSON), tc.wantGuard) {
					foundInTree = true
					break
				}
			}
			if !foundInTree {
				t.Fatalf("expected pinned harness_guard node containing %s in session tree", tc.wantGuard)
			}

			// 2. Verify harness_guard event streamed over SSE.
			sseReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/events", nil)
			sseReq.Header.Set("X-Tenant-ID", "team-harness")
			sseResp, err := http.DefaultClient.Do(sseReq)
			if err != nil {
				t.Fatalf("sse request: %v", err)
			}
			defer sseResp.Body.Close()

			var sawSSEGuard bool
			scanner := bufio.NewScanner(sseResp.Body)
			for scanner.Scan() {
				line := scanner.Text()
				if line == "event: harness_guard" {
					sawSSEGuard = true
					break
				}
			}
			if !sawSSEGuard {
				t.Fatalf("expected harness_guard event in SSE stream for scenario=%s", tc.scenario)
			}
		})
	}
}

func TestPiEvidenceVerifierVisibleInSSEAndSessionTree(t *testing.T) {
	t.Setenv("OPSPI_PI_SCRIPT_SCENARIO", "fabricated-report")
	t.Setenv("OPSPI_HARNESS_ENABLED", "true")

	srv, _ := newTestServerWithOpts(t, api.Config{}, "pi-scripted", "", 0)

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-verifier", map[string]string{
		"alert_fingerprint": "harness:evidence-verifier",
		"alert_name":        "EvidenceVerifierE2E",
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

	approvalID := waitForPendingApproval(t, srv.URL, "team-verifier", createRes.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-verifier", map[string]string{
		"decision": "approve",
		"reviewer": "sre-verifier",
		"reason":   "approved for merge verifier test",
	})
	decResp.Body.Close()

	inc := waitForTerminalIncident(t, srv.URL, "team-verifier", createRes.IncidentID)
	if inc.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s (err=%s)", inc.Status, inc.ErrorMessage)
	}

	var report struct {
		EvidenceVerification struct {
			Status       string `json:"status"`
			Retries      int    `json:"retries"`
			CheckedCount int    `json:"checked_count"`
		} `json:"evidence_verification"`
	}
	if err := json.Unmarshal(inc.ResultJSON, &report); err != nil {
		t.Fatalf("unmarshal final report: %v", err)
	}
	if report.EvidenceVerification.Status != "verified_after_retry" || report.EvidenceVerification.Retries != 1 {
		t.Fatalf("expected evidence_verification.status=verified_after_retry retries=1, got %+v", report.EvidenceVerification)
	}

	// Verify pinned harness_guard nodes for evidence-verifier in Session Tree.
	treeResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/tree", "team-verifier", nil)
	var treeBody struct {
		Nodes []store.SessionNode `json:"nodes"`
	}
	_ = json.NewDecoder(treeResp.Body).Decode(&treeBody)
	treeResp.Body.Close()

	var sawRejectedNode, sawVerifiedNode bool
	for _, n := range treeBody.Nodes {
		raw := string(n.ContentJSON)
		if n.Role == "harness_guard" && n.PinnedEvidence && strings.Contains(raw, `"guard":"evidence-verifier"`) {
			if strings.Contains(raw, `"action":"reject"`) {
				sawRejectedNode = true
			}
			if strings.Contains(raw, `"status":"verified_after_retry"`) {
				sawVerifiedNode = true
			}
		}
	}
	if !sawRejectedNode || !sawVerifiedNode {
		t.Fatalf("expected pinned evidence-verifier reject and verified_after_retry nodes in session tree (rejected=%v verified=%v)", sawRejectedNode, sawVerifiedNode)
	}

	// Verify evidence_rejected and evidence_verified events streamed over SSE.
	sseReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/events", nil)
	sseReq.Header.Set("X-Tenant-ID", "team-verifier")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	defer sseResp.Body.Close()

	var sawSSERejected, sawSSEVerified bool
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "event: evidence_rejected" {
			sawSSERejected = true
		}
		if line == "event: evidence_verified" {
			sawSSEVerified = true
		}
	}
	if !sawSSERejected || !sawSSEVerified {
		t.Fatalf("expected evidence_rejected and evidence_verified in SSE stream (rejected=%v verified=%v)", sawSSERejected, sawSSEVerified)
	}
}
