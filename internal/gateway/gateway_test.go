package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/store"
)

func TestGitRecentCommitsMultiServiceWithDistractors(t *testing.T) {
	gw := New("http://127.0.0.1:18999", 4)
	res, err := gw.Execute(context.Background(), "inc-1", "tc-commits", "git_recent_commits", "read_only", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("git_recent_commits failed: %v", err)
	}

	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	if len(raw) > gw.maxInlineBytes {
		t.Fatalf("expected inline git_recent_commits under %d bytes, got %d", gw.maxInlineBytes, len(raw))
	}

	lower := strings.ToLower(string(raw))
	for _, forbidden := range []string{"slow_sql", "code_500", "conn_pool", "redis_timeout", "bad_config", "is_root_cause", "suspect"} {
		if strings.Contains(lower, forbidden) {
			t.Fatalf("git_recent_commits leaked %q: %s", forbidden, string(raw))
		}
	}

	var decoded struct {
		Available     bool          `json:"available"`
		Source        string        `json:"source"`
		RecentDeploys []DeployEntry `json:"recent_deploys"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if !decoded.Available {
		t.Fatalf("expected available=true")
	}
	if len(decoded.RecentDeploys) < 6 {
		t.Fatalf("expected at least 6 deploy entries with distractors, got %d", len(decoded.RecentDeploys))
	}

	perService := make(map[string]int)
	var sawDistractor bool
	for _, d := range decoded.RecentDeploys {
		if d.Commit == "" || d.Service == "" || d.Author == "" || d.Message == "" || d.Revision <= 0 {
			t.Fatalf("incomplete deploy entry: %+v", d)
		}
		if _, err := time.Parse(time.RFC3339, d.DeployedAt); err != nil {
			t.Fatalf("invalid deployed_at %q: %v", d.DeployedAt, err)
		}
		perService[d.Service]++
		if strings.HasPrefix(d.Message, "docs(") || strings.Contains(d.Message, "access-log sampling") || strings.Contains(d.Message, "prometheus latency buckets") {
			sawDistractor = true
		}
	}
	for _, svc := range []string{"gateway", "order", "inventory"} {
		if perService[svc] < 2 {
			t.Fatalf("expected >= 2 deploy entries for %s (with distractors), got %d (all=%v)", svc, perService[svc], perService)
		}
	}
	if !sawDistractor {
		t.Fatalf("expected normal distractor releases in recent_deploys, got %+v", decoded.RecentDeploys)
	}
}

func TestExecuteRedactsSecretsInLogs(t *testing.T) {
	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service": "gateway",
			"logs": []string{
				"2026-12-21T12:00:00Z [ERROR] [gateway] upstream timeout misconfigured to 5ms; Bearer sk-demo-secret-12345 rejected",
				"2026-12-21T12:00:01Z [ERROR] [order] db connection pool exhausted api_key=demo-db-key-999",
			},
		})
	}))
	defer fakeLab.Close()

	gw := New(fakeLab.URL, 4)
	res, err := gw.Execute(context.Background(), "inc-2", "tc-logs", "query_logs", "read_only", json.RawMessage(`{"service":"gateway"}`))
	if err != nil {
		t.Fatalf("query_logs failed: %v", err)
	}
	raw, _ := json.Marshal(res)
	s := string(raw)
	if strings.Contains(s, "sk-demo-secret-12345") || strings.Contains(s, "demo-db-key-999") {
		t.Fatalf("secret was not redacted: %s", s)
	}
	if strings.Count(s, "[REDACTED]") != 2 {
		t.Fatalf("expected 2 redacted placeholders, got: %s", s)
	}
}

func TestApprovedRemediationResetsLabFault(t *testing.T) {
	var receivedFault string
	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/debug/fault" {
			b, _ := io.ReadAll(r.Body)
			var payload struct {
				Fault string `json:"fault"`
			}
			_ = json.Unmarshal(b, &payload)
			receivedFault = payload.Fault
			_ = json.NewEncoder(w).Encode(map[string]any{"service": "gateway", "active_fault": ""})
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeLab.Close()

	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	defer st.Close()
	defer bus.Close()

	inc, _, err := st.CreateOrReuseActiveIncident(context.Background(), store.Incident{
		TenantID:         "team-a",
		AlertFingerprint: "gw:timeout",
		AlertName:        "GatewayTimeout",
		Service:          "gateway",
		Severity:         "P1",
	})
	if err != nil {
		t.Fatalf("create incident: %v", err)
	}

	gw := New(fakeLab.URL, 4, WithApprovalBackend(st, bus, 5*time.Second))

	type execOut struct {
		res any
		err error
	}
	done := make(chan execOut, 1)
	go func() {
		r, e := gw.Execute(context.Background(), inc.ID, "tc-rb", "k8s_rollback", "write_high_risk", json.RawMessage(`{"deployment":"gateway","revision":17}`))
		done <- execOut{r, e}
	}()

	var approvalID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		approvals, _ := st.ListApprovalsByIncident(context.Background(), "team-a", inc.ID)
		if len(approvals) > 0 && approvals[0].Status == store.ApprovalPending {
			approvalID = approvals[0].ID
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatalf("timed out waiting for pending approval")
	}

	decided, err := st.DecideApproval(context.Background(), "team-a", approvalID, store.ApprovalApproved, "sre-alice", "approved reset")
	if err != nil {
		t.Fatalf("decide approval: %v", err)
	}
	if err := bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
		ApprovalID: decided.ID,
		IncidentID: decided.IncidentID,
		Status:     decided.Status,
		Reviewer:   decided.Reviewer,
		Reason:     decided.DecisionReason,
	}); err != nil {
		t.Fatalf("publish decision: %v", err)
	}

	out := <-done
	if out.err != nil {
		t.Fatalf("expected approved execution to succeed, got %v", out.err)
	}
	if receivedFault != "reset" {
		t.Fatalf("expected lab POST /debug/fault with reset, got %q", receivedFault)
	}
	m, ok := out.res.(map[string]any)
	if !ok || m["status"] != "executed" || m["lab_healed"] != true {
		t.Fatalf("unexpected remediation response: %+v", out.res)
	}
}
