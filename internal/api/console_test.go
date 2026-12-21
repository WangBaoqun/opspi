package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/web"
	"github.com/opspi/opspi/lab/scenarios"
)

func newClosedLocalURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NewServeMux())
	url := srv.URL
	srv.Close()
	return url
}

func newConsoleTestServer(t *testing.T, st store.Store, cfg api.Config) *httptest.Server {
	t.Helper()
	if st == nil {
		st = store.NewMemoryStore()
	}
	bus := eventbus.NewMemoryBus()
	sched := scheduler.New(st, bus, nil, 2)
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
	return srv
}

func TestConsoleUIPublicAndAPIProtected(t *testing.T) {
	uiCalled := 0
	uiHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uiCalled++
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<!doctype html><title>OpsPi Test Console</title>"))
	})

	srv := newConsoleTestServer(t, nil, api.Config{
		APIKeys:   map[string]string{"secret-a": "tenant-a"},
		RateRPS:   0.01,
		RateBurst: 1,
		UIHandler: uiHandler,
	})

	// Public GET /, HEAD /, /index.html, /favicon.ico must succeed without API key or rate limit consumption.
	for _, path := range []string{"/", "/index.html", "/favicon.ico"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d body=%s", path, resp.StatusCode, string(body))
		}
		if path == "/" && !strings.Contains(string(body), "OpsPi Test Console") {
			t.Fatalf("unexpected UI body: %s", string(body))
		}
	}

	headReq, _ := http.NewRequest(http.MethodHead, srv.URL+"/", nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD / failed: %v", err)
	}
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD / expected 200, got %d", headResp.StatusCode)
	}

	// API endpoint still requires Bearer API key.
	resp, err := http.Get(srv.URL + "/api/v1/incidents")
	if err != nil {
		t.Fatalf("GET /api/v1/incidents failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer key, got %d", resp.StatusCode)
	}

	// Unknown /api/... path must not fall through to UIHandler.
	before := uiCalled
	apiReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/does-not-exist", nil)
	apiReq.Header.Set("Authorization", "Bearer secret-a")
	apiResp, err := http.DefaultClient.Do(apiReq)
	if err != nil {
		t.Fatalf("GET /api/v1/does-not-exist failed: %v", err)
	}
	apiResp.Body.Close()
	if apiResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown API path, got %d", apiResp.StatusCode)
	}
	if uiCalled != before {
		t.Fatalf("expected UIHandler not to be called for /api/ path")
	}

	// When UIHandler is nil, GET / returns 404 placeholder.
	nilUISrv := newConsoleTestServer(t, nil, api.Config{
		APIKeys: map[string]string{"secret-a": "tenant-a"},
	})
	nilResp, err := http.Get(nilUISrv.URL + "/")
	if err != nil {
		t.Fatalf("GET / (nil UI) failed: %v", err)
	}
	nilResp.Body.Close()
	if nilResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 when UIHandler is nil, got %d", nilResp.StatusCode)
	}
}

func TestListIncidentsTenantIsolationOrderAndLimit(t *testing.T) {
	st := store.NewMemoryStore()
	srv := newConsoleTestServer(t, st, api.Config{})

	// Empty list must encode [] rather than null.
	emptyResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents", "team-a", nil)
	defer emptyResp.Body.Close()
	if emptyResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on empty list, got %d", emptyResp.StatusCode)
	}
	rawEmpty, _ := io.ReadAll(emptyResp.Body)
	if !strings.Contains(string(rawEmpty), `"incidents":[]`) {
		t.Fatalf("expected empty JSON array for incidents, got %s", string(rawEmpty))
	}

	// Seed 3 incidents for team-a and 2 for team-b with distinct creation timestamps.
	ctx := context.Background()
	var teamAIDS []string
	for _, fp := range []string{"fp-1", "fp-2", "fp-3"} {
		inc, _, err := st.CreateOrReuseActiveIncident(ctx, store.Incident{
			TenantID:         "team-a",
			AlertFingerprint: fp,
			AlertName:        "Alert " + fp,
			Service:          "order",
			Severity:         "critical",
			Summary:          "summary " + fp,
		})
		if err != nil {
			t.Fatalf("seed incident %s: %v", fp, err)
		}
		teamAIDS = append(teamAIDS, inc.ID)
		time.Sleep(10 * time.Millisecond)
	}
	for _, fp := range []string{"fp-b1", "fp-b2"} {
		if _, _, err := st.CreateOrReuseActiveIncident(ctx, store.Incident{
			TenantID:         "team-b",
			AlertFingerprint: fp,
			AlertName:        "Alert " + fp,
			Service:          "inventory",
			Severity:         "warning",
		}); err != nil {
			t.Fatalf("seed team-b incident %s: %v", fp, err)
		}
	}

	// All incidents for team-a must be sorted newest-first and exclude team-b.
	resp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents", "team-a", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var payload struct {
		Count     int              `json:"count"`
		Incidents []store.Incident `json:"incidents"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Count != 3 || len(payload.Incidents) != 3 {
		t.Fatalf("expected 3 team-a incidents, got count=%d len=%d", payload.Count, len(payload.Incidents))
	}
	if payload.Incidents[0].ID != teamAIDS[2] || payload.Incidents[1].ID != teamAIDS[1] || payload.Incidents[2].ID != teamAIDS[0] {
		t.Fatalf("expected newest-first order %v, got [%s %s %s]",
			[]string{teamAIDS[2], teamAIDS[1], teamAIDS[0]},
			payload.Incidents[0].ID, payload.Incidents[1].ID, payload.Incidents[2].ID,
		)
	}
	for _, inc := range payload.Incidents {
		if inc.TenantID != "team-a" {
			t.Fatalf("tenant leak: got tenant %q", inc.TenantID)
		}
	}

	// ?limit=2 restricts returned count.
	limResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents?limit=2", "team-a", nil)
	defer limResp.Body.Close()
	var limPayload struct {
		Count     int              `json:"count"`
		Incidents []store.Incident `json:"incidents"`
	}
	if err := json.NewDecoder(limResp.Body).Decode(&limPayload); err != nil {
		t.Fatalf("decode limit response: %v", err)
	}
	if limPayload.Count != 2 || len(limPayload.Incidents) != 2 || limPayload.Incidents[0].ID != teamAIDS[2] {
		t.Fatalf("unexpected limited payload: %+v", limPayload)
	}

	// Invalid limit returns 400.
	badResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/incidents?limit=notanint", "team-a", nil)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid limit, got %d", badResp.StatusCode)
	}
}

func newMockLabService(t *testing.T, name string, reqCount, errCount int64, avgLatency float64, faults *[]string, mu *sync.Mutex) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"service": name, "status": "ok"})
	})
	mux.HandleFunc("GET /debug/metrics", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service":        name,
			"request_count":  reqCount,
			"error_count":    errCount,
			"avg_latency_ms": avgLatency,
		})
	})
	mux.HandleFunc("POST /debug/fault", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Fault string `json:"fault"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		*faults = append(*faults, name+":"+body.Fault)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"service": name, "active_fault": body.Fault})
	})
	if name == "gateway" {
		mux.HandleFunc("GET /api/checkout", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte("upstream timeout api_key=sk-super-secret-123 " + strings.Repeat("x", 600)))
		})
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestLabStatusAndFaultAgainstMockLab(t *testing.T) {
	var mu sync.Mutex
	var recorded []string

	gw := newMockLabService(t, "gateway", 10, 2, 42.5, &recorded, &mu)
	ord := newMockLabService(t, "order", 25, 5, 180.25, &recorded, &mu)
	inv := newMockLabService(t, "inventory", 30, 1, 12.0, &recorded, &mu)

	srv := newConsoleTestServer(t, nil, api.Config{
		LabBaseURL:      gw.URL,
		LabOrderURL:     ord.URL,
		LabInventoryURL: inv.URL,
	})

	// 1. GET /api/v1/lab/status
	stResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/lab/status", "team-a", nil)
	defer stResp.Body.Close()
	if stResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on lab status, got %d", stResp.StatusCode)
	}
	var status struct {
		LabReachable bool `json:"lab_reachable"`
		Services     []struct {
			Service      string  `json:"service"`
			Reachable    bool    `json:"reachable"`
			Status       string  `json:"status"`
			RequestCount int64   `json:"request_count"`
			ErrorCount   int64   `json:"error_count"`
			AvgLatencyMs float64 `json:"avg_latency_ms"`
			Error        string  `json:"error"`
		} `json:"services"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&status); err != nil {
		t.Fatalf("decode lab status: %v", err)
	}
	if !status.LabReachable || len(status.Services) != 3 {
		t.Fatalf("unexpected lab status: %+v", status)
	}
	if status.Services[0].Service != "gateway" || status.Services[0].RequestCount != 10 || status.Services[0].ErrorCount != 2 {
		t.Fatalf("unexpected gateway status: %+v", status.Services[0])
	}
	if status.Services[1].Service != "order" || status.Services[1].AvgLatencyMs != 180.25 {
		t.Fatalf("unexpected order status: %+v", status.Services[1])
	}
	if status.Services[2].Service != "inventory" || status.Services[2].RequestCount != 30 {
		t.Fatalf("unexpected inventory status: %+v", status.Services[2])
	}

	// 1b. GET /api/v1/lab/scenarios lists all scenarios.
	scResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/lab/scenarios", "team-a", nil)
	defer scResp.Body.Close()
	if scResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on lab scenarios, got %d", scResp.StatusCode)
	}
	var scPayload struct {
		Count     int                  `json:"count"`
		Scenarios []scenarios.Scenario `json:"scenarios"`
	}
	if err := json.NewDecoder(scResp.Body).Decode(&scPayload); err != nil {
		t.Fatalf("decode lab scenarios: %v", err)
	}
	if scPayload.Count != len(scenarios.List()) || len(scPayload.Scenarios) != len(scenarios.List()) {
		t.Fatalf("expected %d scenarios, got count=%d len=%d", len(scenarios.List()), scPayload.Count, len(scPayload.Scenarios))
	}

	// 2. Unknown fault returns 400.
	badResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/lab/fault", "team-a", map[string]any{"fault": "meteor_strike"})
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown fault, got %d", badResp.StatusCode)
	}

	// 3. Inject all catalog scenarios + reset, verifying reset-before-inject and target mapping.
	allScenarios := scenarios.List()
	for _, sc := range allScenarios {
		mu.Lock()
		recorded = nil
		mu.Unlock()

		fResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/lab/fault", "team-a", map[string]any{
			"fault":            sc.Name,
			"trigger_checkout": sc.Name == "slow_sql",
		})
		var res struct {
			OK                bool     `json:"ok"`
			LabReachable      bool     `json:"lab_reachable"`
			Fault             string   `json:"fault"`
			TargetService     string   `json:"target_service"`
			TargetServices    []string `json:"target_services"`
			CheckoutTriggered bool     `json:"checkout_triggered"`
			CheckoutStatus    int      `json:"checkout_status"`
			CheckoutLatencyMs int64    `json:"checkout_latency_ms"`
			CheckoutBody      string   `json:"checkout_body"`
			Error             string   `json:"error"`
		}
		err := json.NewDecoder(fResp.Body).Decode(&res)
		fResp.Body.Close()
		if err != nil {
			t.Fatalf("decode fault %s: %v", sc.Name, err)
		}
		if fResp.StatusCode != http.StatusOK || !res.OK || !res.LabReachable || res.TargetService != sc.TargetString() {
			t.Fatalf("fault %s unexpected response (http=%d): %+v", sc.Name, fResp.StatusCode, res)
		}
		if len(res.TargetServices) != len(sc.Targets) {
			t.Fatalf("fault %s target_services=%v, want %v", sc.Name, res.TargetServices, sc.Targets)
		}

		mu.Lock()
		got := append([]string(nil), recorded...)
		mu.Unlock()
		// Expect 3 resets first, followed by exact scenario targets.
		want := []string{"gateway:reset", "order:reset", "inventory:reset"}
		for _, tgt := range sc.Targets {
			want = append(want, tgt+":"+sc.Name)
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("fault %s calls=%v, want %v", sc.Name, got, want)
		}

		if sc.Name == "slow_sql" {
			if !res.CheckoutTriggered || res.CheckoutStatus != http.StatusGatewayTimeout {
				t.Fatalf("expected checkout triggered with 504 on %s, got %+v", sc.Name, res)
			}
			if strings.Contains(res.CheckoutBody, "sk-super-secret-123") || !strings.Contains(res.CheckoutBody, "[REDACTED]") {
				t.Fatalf("expected checkout body to be redacted, got %q", res.CheckoutBody)
			}
			if len(res.CheckoutBody) > 520 {
				t.Fatalf("expected checkout body truncated, got len=%d", len(res.CheckoutBody))
			}
		}
	}

	// 4. Reset hits all 3 services once.
	mu.Lock()
	recorded = nil
	mu.Unlock()
	rResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/lab/fault", "team-a", map[string]any{
		"fault":            "reset",
		"trigger_checkout": true,
	})
	var rRes struct {
		OK                bool   `json:"ok"`
		TargetService     string `json:"target_service"`
		CheckoutTriggered bool   `json:"checkout_triggered"`
		CheckoutStatus    int    `json:"checkout_status"`
		CheckoutBody      string `json:"checkout_body"`
	}
	err := json.NewDecoder(rResp.Body).Decode(&rRes)
	rResp.Body.Close()
	if err != nil || rResp.StatusCode != http.StatusOK || !rRes.OK || rRes.TargetService != "all" {
		t.Fatalf("unexpected reset response: err=%v http=%d body=%+v", err, rResp.StatusCode, rRes)
	}
	mu.Lock()
	gotReset := append([]string(nil), recorded...)
	mu.Unlock()
	if len(gotReset) != 3 {
		t.Fatalf("reset expected 3 targets, got %v", gotReset)
	}
	if !rRes.CheckoutTriggered || rRes.CheckoutStatus != http.StatusGatewayTimeout || !strings.Contains(rRes.CheckoutBody, "[REDACTED]") {
		t.Fatalf("unexpected reset checkout result: %+v", rRes)
	}
}

func TestLabEndpointsDegradeGracefullyWhenOffline(t *testing.T) {
	closed := newClosedLocalURL(t)
	srv := newConsoleTestServer(t, nil, api.Config{
		LabBaseURL:      closed,
		LabOrderURL:     closed,
		LabInventoryURL: closed,
	})

	// Status returns 200 with lab_reachable=false.
	stResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/lab/status", "team-a", nil)
	defer stResp.Body.Close()
	if stResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 when lab offline, got %d", stResp.StatusCode)
	}
	var stBody struct {
		LabReachable bool `json:"lab_reachable"`
		Services     []struct {
			Reachable bool   `json:"reachable"`
			Error     string `json:"error"`
		} `json:"services"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&stBody); err != nil {
		t.Fatalf("decode offline status: %v", err)
	}
	if stBody.LabReachable || len(stBody.Services) != 3 {
		t.Fatalf("expected offline lab status, got %+v", stBody)
	}
	for _, svc := range stBody.Services {
		if svc.Reachable || svc.Error == "" {
			t.Fatalf("expected unreachable service with error, got %+v", svc)
		}
	}

	// Fault returns 200 with ok=false, lab_reachable=false.
	raw := bytes.NewBufferString(`{"fault":"slow_sql","trigger_checkout":true}`)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/lab/fault", raw)
	req.Header.Set("Content-Type", "application/json")
	fResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/lab/fault failed: %v", err)
	}
	defer fResp.Body.Close()
	if fResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 when lab offline for fault, got %d", fResp.StatusCode)
	}
	var fBody struct {
		OK                bool   `json:"ok"`
		LabReachable      bool   `json:"lab_reachable"`
		CheckoutTriggered bool   `json:"checkout_triggered"`
		Error             string `json:"error"`
	}
	if err := json.NewDecoder(fResp.Body).Decode(&fBody); err != nil {
		t.Fatalf("decode offline fault: %v", err)
	}
	if fBody.OK || fBody.LabReachable || !fBody.CheckoutTriggered || fBody.Error == "" {
		t.Fatalf("unexpected offline fault response: %+v", fBody)
	}
}

func TestRealWebConsoleIntegrationWithAuth(t *testing.T) {
	srv := newConsoleTestServer(t, nil, api.Config{
		APIKeys:   map[string]string{"ops-secret": "team-a"},
		UIHandler: web.Handler(),
	})

	// Public GET / and GET /index.html serve the real embedded OpsPi Console HTML without auth.
	for _, path := range []string{"/", "/index.html"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d", path, resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "text/html; charset=utf-8" {
			t.Fatalf("GET %s expected text/html; charset=utf-8, got %q", path, ct)
		}
		text := string(body)
		if !strings.Contains(text, "OpsPi 运维控制台") || !strings.Contains(text, "Go Control Plane · Pi Harness · Fork-Join") {
			t.Fatalf("GET %s did not return real OpsPi Console HTML", path)
		}
	}

	// API endpoint rejects unauthenticated request with 401.
	unauthResp, err := http.Get(srv.URL + "/api/v1/incidents")
	if err != nil {
		t.Fatalf("GET /api/v1/incidents (no key) failed: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without API key, got %d", unauthResp.StatusCode)
	}

	// API endpoint succeeds with valid Bearer API key.
	authReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/incidents", nil)
	authReq.Header.Set("Authorization", "Bearer ops-secret")
	authResp, err := http.DefaultClient.Do(authReq)
	if err != nil {
		t.Fatalf("GET /api/v1/incidents (with key) failed: %v", err)
	}
	authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid API key, got %d", authResp.StatusCode)
	}
}

func TestLabFaultRedactsSecretStraddlingLimit(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /debug/fault", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"service": "order", "active_fault": "slow_sql"})
	})
	mux.HandleFunc("GET /api/checkout", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		// Place api_key starting right before byte 512 so its value straddles the 512B truncation boundary.
		_, _ = w.Write([]byte(strings.Repeat("a", 500) + " api_key=sk-straddle-secret-987654321"))
	})
	mock := httptest.NewServer(mux)
	t.Cleanup(mock.Close)

	srv := newConsoleTestServer(t, nil, api.Config{
		LabBaseURL:  mock.URL,
		LabOrderURL: mock.URL,
	})

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/lab/fault", "team-a", map[string]any{
		"fault":            "slow_sql",
		"trigger_checkout": true,
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var res struct {
		CheckoutBody string `json:"checkout_body"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if strings.Contains(res.CheckoutBody, "sk-straddle") || !strings.Contains(res.CheckoutBody, "[REDACTED]") {
		t.Fatalf("expected straddling secret to be fully redacted before truncation, got len=%d tail=%q", len(res.CheckoutBody), res.CheckoutBody[len(res.CheckoutBody)-40:])
	}
}
