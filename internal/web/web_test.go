package web

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/opspi/opspi/lab/scenarios"
)

func TestHandlerServesEmbeddedConsole(t *testing.T) {
	h := Handler()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	res := rec.Result()
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Fatalf("expected Content-Type text/html; charset=utf-8, got %q", ct)
	}
	if cc := res.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("expected Cache-Control no-cache, got %q", cc)
	}

	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	body := string(bodyBytes)
	if len(body) == 0 {
		t.Fatal("expected non-empty embedded index.html")
	}

	requiredMarkers := []string{
		"OpsPi",
		"Go Control Plane · Pi Harness · Fork-Join",
		"X-Tenant-ID",
		"Last-Event-ID",
		"ReadableStream",
		"/api/v1/incidents",
		"/api/v1/lab/status",
		"/api/v1/lab/fault",
		"/approvals/",
		"/artifacts/",
		"模拟断线续传",
		"一键注入并排障",
		"fork_started",
		"fork_joined",
		"harness_guard",
		"doom_loop_triggered",
		"evidence_rejected",
		"evidence_verified",
		"evidence_verification",
		"stage_metrics",
		"成本与耗时指标",
		"各阶段耗时分布",
		"total_tokens",
		"input_tokens",
		"output_tokens",
		"cache_tokens",
		"llm_turns",
		"tool_calls",
		"HITL 人工审批闸门",
		"Artifact 原始日志审计",
		"escapeHtml",
	}
	for _, marker := range requiredMarkers {
		if !strings.Contains(body, marker) {
			t.Errorf("embedded index.html missing expected marker %q", marker)
		}
	}

	for _, sc := range scenarios.List() {
		if !strings.Contains(body, `value="`+sc.Name+`"`) {
			t.Errorf("embedded index.html chaos select missing scenario option %q", sc.Name)
		}
		if !strings.Contains(body, `data-preset="`+sc.Name+`"`) {
			t.Errorf("embedded index.html preset chips missing scenario %q", sc.Name)
		}
		if !strings.Contains(body, sc.Name+": {") {
			t.Errorf("embedded index.html FAULT_PRESETS missing scenario %q", sc.Name)
		}
	}

	// Ensure zero external CDN / font / script references.
	forbiddenPatterns := []string{
		"https://",
		"http://",
		"cdn.",
		"fonts.googleapis.com",
		"unpkg.com",
		"jsdelivr.net",
		"new EventSource",
	}
	for _, pat := range forbiddenPatterns {
		if strings.Contains(body, pat) {
			t.Errorf("embedded index.html must not contain %q (offline/self-contained & fetch-SSE requirement)", pat)
		}
	}
}

func TestHandlerHeadAndSubpaths(t *testing.T) {
	h := Handler()

	// GET /index.html returns 200 with identical HTML and headers.
	idxRec := httptest.NewRecorder()
	h.ServeHTTP(idxRec, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	if idxRec.Code != http.StatusOK {
		t.Fatalf("GET /index.html expected 200, got %d", idxRec.Code)
	}
	if ct := idxRec.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Fatalf("GET /index.html expected Content-Type text/html; charset=utf-8, got %q", ct)
	}
	if idxRec.Body.String() != string(indexHTML) {
		t.Fatal("GET /index.html body did not match embedded index.html")
	}

	// HEAD / and HEAD /index.html return 200 with headers and empty body.
	for _, path := range []string{"/", "/index.html"} {
		headRec := httptest.NewRecorder()
		h.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, path, nil))
		if headRec.Code != http.StatusOK {
			t.Fatalf("HEAD %s expected 200, got %d", path, headRec.Code)
		}
		if headRec.Body.Len() != 0 {
			t.Fatalf("HEAD %s expected empty body, got %d bytes", path, headRec.Body.Len())
		}
	}

	// Unknown paths and API paths must return 404 (not hijacked by SPA).
	for _, path := range []string{"/api/v1/incidents", "/api/v1/lab/status", "/unknown", "/assets/app.js", "/healthz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s expected 404, got %d", path, rec.Code)
		}
	}

	// Non-GET/HEAD on / and /index.html returns 405.
	for _, path := range []string{"/", "/index.html"} {
		postRec := httptest.NewRecorder()
		h.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, path, nil))
		if postRec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST %s expected 405, got %d", path, postRec.Code)
		}
	}
}

func TestInlineScriptSyntax(t *testing.T) {
	re := regexp.MustCompile(`(?s)<script>(.*?)</script>`)
	matches := re.FindAllSubmatch(indexHTML, -1)
	if len(matches) == 0 {
		t.Fatal("expected at least one inline <script> block in index.html")
	}

	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed; skipping JS syntax check")
	}

	tmpDir := t.TempDir()
	for i, m := range matches {
		jsFile := filepath.Join(tmpDir, "inline.js")
		if err := os.WriteFile(jsFile, m[1], 0o600); err != nil {
			t.Fatalf("write script %d: %v", i, err)
		}
		cmd := exec.Command(nodePath, "--check", jsFile)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("inline script %d failed node --check: %v\n%s", i, err, string(out))
		}
	}
}
