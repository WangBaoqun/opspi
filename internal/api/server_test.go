package api_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
)

func newTestServerWithOpts(t *testing.T, cfg api.Config, mode, labURL string, maxInline int) (*httptest.Server, *scheduler.Scheduler) {
	t.Helper()
	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	if labURL == "" {
		labURL = "http://127.0.0.1:18999"
	}
	opts := []gateway.Option{gateway.WithApprovalBackend(st, bus, 10*time.Second)}
	if maxInline > 0 {
		opts = append(opts, gateway.WithMaxInlineBytes(maxInline))
	}
	gw := gateway.New(labURL, 4, opts...)
	mgr := sidecar.NewManager("node", script, gw).WithMode(mode)
	sched := scheduler.New(st, bus, mgr, 4)

	if cfg.RateRPS == 0 {
		cfg.RateRPS = 100
		cfg.RateBurst = 100
	}
	srv := httptest.NewServer(api.NewServer(st, bus, sched, cfg).Handler())
	t.Cleanup(func() {
		sched.Shutdown()
		srv.Close()
		_ = bus.Close()
		_ = st.Close()
	})
	return srv, sched
}

func newTestServer(t *testing.T, cfg api.Config) (*httptest.Server, *scheduler.Scheduler) {
	return newTestServerWithOpts(t, cfg, "mock", "", 0)
}

func doJSON(t *testing.T, method, url, tenant string, body any) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req, err := http.NewRequest(method, url, &buf)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if tenant != "" {
		req.Header.Set("X-Tenant-ID", tenant)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	return resp
}

func waitForPendingApproval(t *testing.T, baseURL, tenant, incidentID string) string {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp := doJSON(t, http.MethodGet, baseURL+"/api/v1/incidents/"+incidentID, tenant, nil)
		var detail struct {
			Incident  store.Incident       `json:"incident"`
			Approvals []store.ToolApproval `json:"approvals"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&detail)
		resp.Body.Close()

		for _, a := range detail.Approvals {
			if a.Status == store.ApprovalPending {
				return a.ID
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pending approval on incident %s", incidentID)
	return ""
}

func waitForTerminalIncident(t *testing.T, baseURL, tenant, incidentID string) store.Incident {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp := doJSON(t, http.MethodGet, baseURL+"/api/v1/incidents/"+incidentID, tenant, nil)
		var detail struct {
			Incident store.Incident `json:"incident"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&detail)
		resp.Body.Close()

		if !store.IsActiveIncidentStatus(detail.Incident.Status) {
			return detail.Incident
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for terminal state on incident %s", incidentID)
	return store.Incident{}
}

func TestIncidentIdempotencyApprovalSSEReplayAndTree(t *testing.T) {
	srv, _ := newTestServer(t, api.Config{})

	// 1. Submit incident -> 202 Accepted
	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-a", map[string]string{
		"alert_fingerprint": "order:slow_sql",
		"alert_name":        "CheckoutHighLatency",
		"service":           "gateway",
		"severity":          "P1",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}
	var createRes struct {
		IncidentID   string `json:"incident_id"`
		Deduplicated bool   `json:"deduplicated"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	resp.Body.Close()
	if createRes.IncidentID == "" || createRes.Deduplicated {
		t.Fatalf("unexpected create response: %+v", createRes)
	}

	// 2. Duplicate alert while active -> idempotently reused
	dupResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-a", map[string]string{
		"alert_fingerprint": "order:slow_sql",
		"alert_name":        "CheckoutHighLatency",
		"service":           "gateway",
	})
	var dupRes struct {
		IncidentID   string `json:"incident_id"`
		Deduplicated bool   `json:"deduplicated"`
	}
	_ = json.NewDecoder(dupResp.Body).Decode(&dupRes)
	dupResp.Body.Close()
	if !dupRes.Deduplicated || dupRes.IncidentID != createRes.IncidentID {
		t.Fatalf("expected deduplicated reuse of %s, got %+v", createRes.IncidentID, dupRes)
	}

	// 3. Cross-tenant isolation -> 403 Forbidden
	forbiddenResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID, "team-b", nil)
	forbiddenResp.Body.Close()
	if forbiddenResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-tenant access, got %d", forbiddenResp.StatusCode)
	}

	// 4. Wait for approval_required and approve it
	approvalID := waitForPendingApproval(t, srv.URL, "team-a", createRes.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-a", map[string]string{
		"decision": "approve",
		"reviewer": "sre-alice",
		"reason":   "verified slow sql",
	})
	if decResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on approval decision, got %d", decResp.StatusCode)
	}
	decResp.Body.Close()

	// 5. Wait for completed status and verify remediation executed
	inc := waitForTerminalIncident(t, srv.URL, "team-a", createRes.IncidentID)
	if inc.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s (err=%s)", inc.Status, inc.ErrorMessage)
	}
	var report map[string]any
	_ = json.Unmarshal(inc.ResultJSON, &report)
	if report["remediation_status"] != "executed" {
		t.Fatalf("expected remediation_status=executed, got %v", report["remediation_status"])
	}

	// 6. Verify cold-tier Session Tree (forked branches + merged/pruned status, no text_delta)
	treeResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/tree", "team-a", nil)
	var treeBody struct {
		Count int                 `json:"count"`
		Nodes []store.SessionNode `json:"nodes"`
	}
	_ = json.NewDecoder(treeResp.Body).Decode(&treeBody)
	treeResp.Body.Close()
	if treeBody.Count < 8 {
		t.Fatalf("expected >=8 semantic session nodes across Fork-Join tree, got %d", treeBody.Count)
	}
	seenIDs := make(map[string]bool)
	branchStatuses := make(map[string]string)
	for i, n := range treeBody.Nodes {
		if n.Role == "text_delta" {
			t.Fatalf("text_delta should not be persisted into cold session_nodes")
		}
		if i > 0 {
			if n.ParentID == nil || !seenIDs[*n.ParentID] {
				t.Fatalf("invalid parent_id %v at node %d (branch=%s)", n.ParentID, i, n.BranchName)
			}
		}
		seenIDs[n.ID] = true
		branchStatuses[n.BranchName] = n.BranchStatus
	}
	if branchStatuses["hyp-order-db"] != "merged" {
		t.Fatalf("expected hyp-order-db branch to be merged, got %q (all=%v)", branchStatuses["hyp-order-db"], branchStatuses)
	}
	if branchStatuses["hyp-inventory-redis"] != "pruned" {
		t.Fatalf("expected hyp-inventory-redis branch to be pruned, got %q (all=%v)", branchStatuses["hyp-inventory-redis"], branchStatuses)
	}

	// 7. Verify SSE Last-Event-ID reconnection replay strictly after ID=3
	sseReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/events", nil)
	sseReq.Header.Set("X-Tenant-ID", "team-a")
	sseReq.Header.Set("Last-Event-ID", "3")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	defer sseResp.Body.Close()

	var replayedIDs []int
	var sawDone bool
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "id: ") {
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "id: "))
			replayedIDs = append(replayedIDs, n)
		}
		if line == "event: done" {
			sawDone = true
		}
	}
	if len(replayedIDs) == 0 || replayedIDs[0] != 4 || !sawDone {
		t.Fatalf("unexpected SSE replay after Last-Event-ID=3: ids=%v sawDone=%v", replayedIDs, sawDone)
	}

	// 8. After terminal state, same alert_fingerprint can start a fresh incident
	reAlertResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-a", map[string]string{
		"alert_fingerprint": "order:slow_sql",
		"alert_name":        "CheckoutHighLatency",
		"service":           "gateway",
	})
	var reAlertRes struct {
		IncidentID   string `json:"incident_id"`
		Deduplicated bool   `json:"deduplicated"`
	}
	_ = json.NewDecoder(reAlertResp.Body).Decode(&reAlertRes)
	reAlertResp.Body.Close()
	if reAlertRes.Deduplicated || reAlertRes.IncidentID == createRes.IncidentID {
		t.Fatalf("expected fresh incident after terminal state, got %+v", reAlertRes)
	}
	// Cleanly cancel the newly spawned incident
	cResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents/"+reAlertRes.IncidentID+"/cancel", "team-a", nil)
	cResp.Body.Close()
}

func TestApprovalRejectFlow(t *testing.T) {
	srv, _ := newTestServer(t, api.Config{})

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-a", map[string]string{
		"alert_fingerprint": "order:reject_case",
		"alert_name":        "HighErrorRate",
		"service":           "gateway",
	})
	var createRes struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	resp.Body.Close()

	approvalID := waitForPendingApproval(t, srv.URL, "team-a", createRes.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-a", map[string]string{
		"decision": "reject",
		"reviewer": "sre-bob",
		"reason":   "peak traffic window, hold rollback",
	})
	decResp.Body.Close()

	inc := waitForTerminalIncident(t, srv.URL, "team-a", createRes.IncidentID)
	if inc.Status != store.StatusCompleted {
		t.Fatalf("expected graceful completion after rejection, got %s", inc.Status)
	}
	var report map[string]any
	_ = json.Unmarshal(inc.ResultJSON, &report)
	if status, _ := report["remediation_status"].(string); !strings.Contains(status, "rejected_by_human") {
		t.Fatalf("expected rejected_by_human in report, got %v", status)
	}
}

func TestCancelWhileWaitingApproval(t *testing.T) {
	srv, _ := newTestServer(t, api.Config{})

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-a", map[string]string{
		"alert_fingerprint": "order:cancel_case",
		"alert_name":        "FalsePositive",
		"service":           "gateway",
	})
	var createRes struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	resp.Body.Close()

	_ = waitForPendingApproval(t, srv.URL, "team-a", createRes.IncidentID)
	cResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/cancel", "team-a", map[string]string{
		"reason": "false positive alert",
	})
	if cResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on cancel, got %d", cResp.StatusCode)
	}
	cResp.Body.Close()

	inc := waitForTerminalIncident(t, srv.URL, "team-a", createRes.IncidentID)
	if inc.Status != store.StatusCancelled {
		t.Fatalf("expected cancelled status, got %s", inc.Status)
	}
}

func TestTenantRateLimiting(t *testing.T) {
	srv, _ := newTestServer(t, api.Config{RateRPS: 1, RateBurst: 2})

	got429 := false
	for i := 0; i < 5; i++ {
		resp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/nonexistent", "team-rl", nil)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			got429 = true
			break
		}
	}
	if !got429 {
		t.Fatalf("expected 429 Too Many Requests for rate-limited tenant")
	}

	// Independent tenant bucket should not be affected.
	other := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/nonexistent", "team-other", nil)
	other.Body.Close()
	if other.StatusCode != http.StatusNotFound {
		t.Fatalf("expected unaffected tenant to receive 404 (not 429), got %d", other.StatusCode)
	}
}

func TestRealPiSDKForkJoinAndArtifactOffloading(t *testing.T) {
	// Fake lab returning >2KB noisy logs + secret token to exercise offloading, redaction, and read_artifact.
	largeLogs := make([]string, 0, 40)
	for i := 0; i < 35; i++ {
		largeLogs = append(largeLogs, "2026-12-21T17:00:00Z [INFO] [order] routine heartbeat ok request_id=req-"+strconv.Itoa(i))
	}
	largeLogs = append(largeLogs,
		"2026-12-21T17:01:00Z [WARN] [order] SLOW_SQL duration=1840ms sql='SELECT * FROM orders WHERE user_id=42' Bearer super-secret-token-999",
	)
	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/debug/logs":
			_ = json.NewEncoder(w).Encode(map[string]any{"service": "order", "logs": largeLogs})
		case "/debug/metrics":
			_ = json.NewEncoder(w).Encode(map[string]any{"service": "gateway", "avg_latency_ms": 1820, "error_count": 3})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		}
	}))
	defer fakeLab.Close()

	// Run with REAL official @earendil-works/pi-coding-agent@1.10.0 via pi-scripted fauxProvider
	// and low maxInlineBytes (120) so even fallback/large tool outputs trigger artifact offloading!
	srv, _ := newTestServerWithOpts(t, api.Config{}, "pi-scripted", fakeLab.URL, 120)

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-pi", map[string]string{
		"alert_fingerprint": "pi:fork_join_artifact",
		"alert_name":        "PiSDKLatencyAlert",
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

	// Approve high-risk k8s_rollback issued by real Pi AgentSession in merge stage.
	approvalID := waitForPendingApproval(t, srv.URL, "team-pi", createRes.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-pi", map[string]string{
		"decision": "approve",
		"reviewer": "sre-pi",
		"reason":   "confirmed via offloaded artifact",
	})
	decResp.Body.Close()

	inc := waitForTerminalIncident(t, srv.URL, "team-pi", createRes.IncidentID)
	if inc.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s (err=%s)", inc.Status, inc.ErrorMessage)
	}

	var report map[string]any
	_ = json.Unmarshal(inc.ResultJSON, &report)
	if report["engine"] != "pi-coding-agent@1.10.0" {
		t.Fatalf("expected official pi-coding-agent@1.10.0 engine, got %v", report["engine"])
	}
	if report["remediation_status"] != "executed" {
		t.Fatalf("expected remediation_status=executed, got %v", report["remediation_status"])
	}

	// Inspect Session Tree: confirm forked branches + pruned status + read_artifact call + artifact_id audit API.
	treeResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/tree", "team-pi", nil)
	var treeBody struct {
		Nodes []store.SessionNode `json:"nodes"`
	}
	_ = json.NewDecoder(treeResp.Body).Decode(&treeBody)
	treeResp.Body.Close()

	var (
		sawReadArtifact bool
		artifactID      string
		branchStatuses  = make(map[string]string)
	)
	for _, n := range treeBody.Nodes {
		branchStatuses[n.BranchName] = n.BranchStatus
		raw := string(n.ContentJSON)
		if n.Role == "tool_call" && strings.Contains(raw, `"read_artifact"`) {
			sawReadArtifact = true
		}
		if artifactID == "" && n.Role == "tool_result" && strings.Contains(raw, `"offloaded":true`) {
			var parsed struct {
				Result struct {
					ArtifactID string `json:"artifact_id"`
				} `json:"result"`
			}
			if json.Unmarshal(n.ContentJSON, &parsed) == nil && parsed.Result.ArtifactID != "" {
				artifactID = parsed.Result.ArtifactID
			}
		}
	}

	if branchStatuses["hyp-order-db"] != "merged" || branchStatuses["hyp-inventory-redis"] != "pruned" {
		t.Fatalf("unexpected Fork-Join branch statuses: %v", branchStatuses)
	}
	if !sawReadArtifact || artifactID == "" {
		t.Fatalf("expected artifact offloading and read_artifact call (sawReadArtifact=%v artifactID=%q)", sawReadArtifact, artifactID)
	}

	// Verify Artifact audit endpoint enforces tenant isolation and returns persisted raw content.
	artResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/artifacts/"+artifactID, "team-pi", nil)
	if artResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for artifact audit, got %d", artResp.StatusCode)
	}
	var artBody struct {
		Artifact store.ToolArtifact `json:"artifact"`
	}
	_ = json.NewDecoder(artResp.Body).Decode(&artBody)
	artResp.Body.Close()
	if artBody.Artifact.ByteSize <= 120 || artBody.Artifact.RawContent == "" {
		t.Fatalf("unexpected artifact body: %+v", artBody.Artifact)
	}

	// Cross-tenant artifact access must be rejected with 403.
	crossArt := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/artifacts/"+artifactID, "team-other", nil)
	crossArt.Body.Close()
	if crossArt.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-tenant artifact read, got %d", crossArt.StatusCode)
	}
}
