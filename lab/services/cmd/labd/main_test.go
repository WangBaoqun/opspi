package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opspi/opspi/lab/scenarios"
)

var forbiddenLeakMarkers = []string{
	"active_fault",
	"chaos fault updated",
	"fault_name",
	"injected",
	"is_root_cause",
	"red_herring",
	"noisy_log",
	"multi_branch",
	"slow_probe",
	"intermittent_",
	"cascade_",
}

type labCluster struct {
	gateway   *httptest.Server
	order     *httptest.Server
	inventory *httptest.Server
	client    *http.Client
}

func newTestLabCluster(t *testing.T) *labCluster {
	t.Helper()
	invState := &serviceState{name: "inventory"}
	invSrv := httptest.NewServer(newInventoryHandler(invState))
	t.Cleanup(invSrv.Close)

	ordState := &serviceState{name: "order"}
	ordSrv := httptest.NewServer(newOrderHandler(ordState, invSrv.URL+"/internal/inventory/deduct"))
	t.Cleanup(ordSrv.Close)

	gwState := &serviceState{name: "gateway"}
	gwSrv := httptest.NewServer(newGatewayHandler(gwState, ordSrv.URL+"/internal/orders/create"))
	t.Cleanup(gwSrv.Close)

	return &labCluster{
		gateway:   gwSrv,
		order:     ordSrv,
		inventory: invSrv,
		client:    &http.Client{Timeout: 6 * time.Second},
	}
}

func (c *labCluster) serverFor(service string) *httptest.Server {
	switch service {
	case "gateway":
		return c.gateway
	case "order":
		return c.order
	case "inventory":
		return c.inventory
	default:
		panic("unknown service: " + service)
	}
}

func (c *labCluster) resetAll(t *testing.T) {
	t.Helper()
	for _, svc := range scenarios.AllServices {
		resp := postFault(t, c.client, c.serverFor(svc).URL, "reset")
		if got := resp["active_fault"]; got != "" {
			t.Fatalf("reset on %s returned active_fault=%v, want empty string", svc, got)
		}
	}
}

func postFault(t *testing.T, client *http.Client, baseURL, fault string) map[string]any {
	t.Helper()
	body, err := json.Marshal(map[string]string{"fault": fault})
	if err != nil {
		t.Fatalf("marshal fault payload: %v", err)
	}
	resp, err := client.Post(baseURL+"/debug/fault", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /debug/fault (%s): %v", fault, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /debug/fault (%s) expected 200, got %d: %s", fault, resp.StatusCode, string(b))
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode fault response: %v", err)
	}
	return out
}

func getJSONWithRaw(t *testing.T, client *http.Client, url string) (string, map[string]any, time.Duration) {
	t.Helper()
	start := time.Now()
	resp, err := client.Get(url)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s expected 200, got %d", url, resp.StatusCode)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal %s (%q): %v", url, string(b), err)
	}
	return string(b), decoded, elapsed
}

func assertNoLeakage(t *testing.T, c *labCluster, stage string) {
	t.Helper()
	allFaultNames := scenarios.Names()
	for _, svc := range scenarios.AllServices {
		base := c.serverFor(svc).URL
		for _, ep := range []string{"/healthz", "/debug/metrics", "/debug/logs"} {
			raw, decoded, _ := getJSONWithRaw(t, c.client, base+ep)
			lower := strings.ToLower(raw)

			if _, hasKey := decoded["active_fault"]; hasKey {
				t.Errorf("[%s] %s%s must not contain active_fault key: %s", stage, svc, ep, raw)
			}
			for _, marker := range forbiddenLeakMarkers {
				if strings.Contains(lower, marker) {
					t.Errorf("[%s] %s%s leaked forbidden marker %q: %s", stage, svc, ep, marker, raw)
				}
			}
			for _, fault := range allFaultNames {
				if strings.Contains(lower, fault) {
					t.Errorf("[%s] %s%s leaked fault name %q: %s", stage, svc, ep, fault, raw)
				}
			}
		}
	}
}

func TestObservabilityEndpointsNeverLeakFaultsAndShowRealSymptoms(t *testing.T) {
	type logExpect struct {
		svc  string
		hint string
	}
	type caseSpec struct {
		fault             string
		requests          int
		wantStatuses      []int // allowed/expected statuses (if len > 1, assert all appear)
		wantErrSvc        string
		wantNoErrSvc      string
		wantMinMsSvc      string
		wantMinMs         float64
		wantLogHints      []logExpect
		wantNoiseSvc      string
		wantBuriedHint    string
		wantSlowProbeSvc  string
		wantSlowProbePath string
	}

	cases := []caseSpec{
		// Group A: Base single-point (5)
		{
			fault:        "slow_sql",
			wantStatuses: []int{http.StatusOK},
			wantNoErrSvc: "order",
			wantMinMsSvc: "order",
			wantMinMs:    1000,
			wantLogHints: []logExpect{{svc: "order", hint: "missing index idx_user_status"}},
		},
		{
			fault:        "code_500",
			wantStatuses: []int{http.StatusInternalServerError},
			wantErrSvc:   "order",
			wantLogHints: []logExpect{{svc: "order", hint: "nil pointer dereference"}},
		},
		{
			fault:        "conn_pool",
			wantStatuses: []int{http.StatusServiceUnavailable},
			wantErrSvc:   "order",
			wantLogHints: []logExpect{{svc: "order", hint: "db connection pool exhausted"}},
		},
		{
			fault:        "redis_timeout",
			wantStatuses: []int{http.StatusGatewayTimeout},
			wantErrSvc:   "inventory",
			wantMinMsSvc: "inventory",
			wantMinMs:    900,
			wantLogHints: []logExpect{{svc: "inventory", hint: "redis GET stock:sku-1001 i/o timeout"}},
		},
		{
			fault:        "bad_config",
			wantStatuses: []int{http.StatusGatewayTimeout},
			wantErrSvc:   "gateway",
			wantLogHints: []logExpect{{svc: "gateway", hint: "upstream timeout misconfigured"}},
		},

		// Group B: Multi-hop cascading (3)
		{
			fault:        "cascade_retry_storm",
			wantStatuses: []int{http.StatusServiceUnavailable},
			wantErrSvc:   "inventory",
			wantLogHints: []logExpect{
				{svc: "gateway", hint: "circuit breaker state=open"},
				{svc: "order", hint: "inventory lock contention after 3 retries"},
				{svc: "inventory", hint: "lock wait timeout exceeded"},
			},
		},
		{
			fault:        "cascade_pool_saturation",
			wantStatuses: []int{http.StatusServiceUnavailable},
			wantErrSvc:   "order",
			wantNoErrSvc: "inventory",
			wantMinMsSvc: "inventory",
			wantMinMs:    250,
			wantLogHints: []logExpect{
				{svc: "inventory", hint: "gc pause duration=340ms"},
				{svc: "order", hint: "acquired db tx before downstream RPC"},
			},
		},
		{
			fault:        "cascade_tls_expiry",
			wantStatuses: []int{http.StatusBadGateway},
			wantErrSvc:   "order",
			wantLogHints: []logExpect{
				{svc: "gateway", hint: "upstream TLS handshake failure"},
				{svc: "order", hint: "mTLS leaf certificate expired"},
			},
		},

		// Group C: High-noise logs triggering >2KB Artifact offload (3)
		{
			fault:          "noisy_log_oom",
			wantStatuses:   []int{http.StatusInternalServerError},
			wantErrSvc:     "order",
			wantNoiseSvc:   "order",
			wantBuriedHint: "runtime out of memory",
			wantLogHints:   []logExpect{{svc: "order", hint: "invoice_pdf_exporter"}},
		},
		{
			fault:          "noisy_log_deadlock",
			wantStatuses:   []int{http.StatusInternalServerError},
			wantErrSvc:     "inventory",
			wantNoiseSvc:   "inventory",
			wantBuriedHint: "mysql error 1213: deadlock",
			wantLogHints:   []logExpect{{svc: "inventory", hint: "e7c42f1"}},
		},
		{
			fault:          "noisy_log_dns_flap",
			wantStatuses:   []int{http.StatusBadGateway},
			wantErrSvc:     "gateway",
			wantNoiseSvc:   "gateway",
			wantBuriedHint: "coredns SERVFAIL",
			wantLogHints:   []logExpect{{svc: "gateway", hint: "lookup order.prod.svc"}},
		},

		// Group D: Misleading recent deploy / red herring (3)
		{
			fault:        "red_herring_deploy",
			wantStatuses: []int{http.StatusServiceUnavailable},
			wantErrSvc:   "inventory",
			wantLogHints: []logExpect{
				{svc: "gateway", hint: "commit=f8c2a19"},
				{svc: "inventory", hint: "READONLY You can't write against a read only replica"},
			},
		},
		{
			fault:        "red_herring_hotkey",
			wantStatuses: []int{http.StatusServiceUnavailable},
			wantErrSvc:   "inventory",
			wantLogHints: []logExpect{
				{svc: "order", hint: "commit=3a7f6c1"},
				{svc: "inventory", hint: "cache hotkey saturation"},
			},
		},
		{
			fault:        "red_herring_config_drift",
			wantStatuses: []int{http.StatusTooManyRequests},
			wantErrSvc:   "gateway",
			wantNoErrSvc: "order",
			wantLogHints: []logExpect{
				{svc: "order", hint: "commit=7e3a5f6"},
				{svc: "gateway", hint: "consul_kv/prod/checkout"},
			},
		},

		// Group E: Multi-branch concurrent anomalies (2)
		{
			fault:        "multi_branch_dual_5xx",
			wantStatuses: []int{http.StatusInternalServerError},
			wantErrSvc:   "order",
			wantLogHints: []logExpect{
				{svc: "order", hint: "unsupported float NaN in discount_ratio"},
				{svc: "inventory", hint: "grpc ResourceExhausted calling warehouse-sync"},
			},
		},
		{
			fault:        "multi_branch_split_latency",
			wantStatuses: []int{http.StatusOK},
			wantNoErrSvc: "gateway",
			wantMinMsSvc: "gateway",
			wantMinMs:    400,
			wantLogHints: []logExpect{
				{svc: "gateway", hint: "event loop stall"},
				{svc: "inventory", hint: "slow batch reserve"},
			},
		},

		// Group F: Slow tool / read-only probe timeout (2)
		{
			fault:             "slow_probe_metrics",
			wantStatuses:      []int{http.StatusOK},
			wantNoErrSvc:      "order",
			wantSlowProbeSvc:  "order",
			wantSlowProbePath: "/debug/metrics",
			wantLogHints:      []logExpect{{svc: "order", hint: "prometheus registry mutex contention"}},
		},
		{
			fault:             "slow_probe_logs",
			wantStatuses:      []int{http.StatusServiceUnavailable},
			wantErrSvc:        "inventory",
			wantSlowProbeSvc:  "inventory",
			wantSlowProbePath: "/debug/logs",
			wantLogHints:      []logExpect{{svc: "inventory", hint: "audit sink buffer full"}},
		},

		// Group G: Intermittent error / flapping & jitter (2)
		{
			fault:        "intermittent_502_flap",
			requests:     4,
			wantStatuses: []int{http.StatusBadGateway, http.StatusOK},
			wantErrSvc:   "order",
			wantLogHints: []logExpect{{svc: "order", hint: "upstream connection reset by peer"}},
		},
		{
			fault:        "intermittent_latency_jitter",
			requests:     4,
			wantStatuses: []int{http.StatusOK},
			wantNoErrSvc: "inventory",
			wantMinMsSvc: "inventory",
			wantMinMs:    120,
			wantLogHints: []logExpect{{svc: "inventory", hint: "stop-the-world minor gc spike"}},
		},
	}

	// Guarantee the test suite exercises 100% of catalog scenarios.
	if len(cases) != len(scenarios.List()) {
		t.Fatalf("test cases (%d) do not match scenario catalog (%d)", len(cases), len(scenarios.List()))
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.fault, func(t *testing.T) {
			t.Parallel()
			sc, ok := scenarios.Lookup(tc.fault)
			if !ok {
				t.Fatalf("scenario %q not found in catalog", tc.fault)
			}

			c := newTestLabCluster(t)
			c.resetAll(t)

			for _, tgt := range sc.Targets {
				faultResp := postFault(t, c.client, c.serverFor(tgt).URL, tc.fault)
				if got := faultResp["active_fault"]; got != tc.fault {
					t.Fatalf("POST /debug/fault on %s returned active_fault=%v, want %q", tgt, got, tc.fault)
				}
			}

			// Immediately after injection (before traffic), zero leakage across all endpoints.
			if tc.wantSlowProbeSvc == "" {
				assertNoLeakage(t, c, "after-inject")
			}

			reqs := tc.requests
			if reqs <= 0 {
				reqs = 1
			}
			seenStatuses := make(map[int]int)
			for i := 0; i < reqs; i++ {
				resp, err := c.client.Get(c.gateway.URL + "/api/checkout")
				if err != nil {
					t.Fatalf("GET /api/checkout #%d: %v", i+1, err)
				}
				bodyBytes, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				seenStatuses[resp.StatusCode]++
				lowerBody := strings.ToLower(string(bodyBytes))
				if strings.Contains(lowerBody, tc.fault) {
					t.Fatalf("GET /api/checkout body leaked fault name %q: %q", tc.fault, string(bodyBytes))
				}
			}

			for _, wantStatus := range tc.wantStatuses {
				if seenStatuses[wantStatus] == 0 {
					t.Fatalf("expected HTTP %d in responses, got %v", wantStatus, seenStatuses)
				}
			}
			if len(tc.wantStatuses) == 1 && len(seenStatuses) != 1 {
				t.Fatalf("expected only HTTP %d, got %v", tc.wantStatuses[0], seenStatuses)
			}

			// After traffic, still zero leakage across all 3 services' observability endpoints.
			assertNoLeakage(t, c, "after-traffic")

			if tc.wantErrSvc != "" {
				_, metrics, _ := getJSONWithRaw(t, c.client, c.serverFor(tc.wantErrSvc).URL+"/debug/metrics")
				errCount, _ := metrics["error_count"].(float64)
				if errCount < 1 {
					t.Fatalf("expected error_count >= 1 on %s, got %v", tc.wantErrSvc, metrics["error_count"])
				}
			}
			if tc.wantNoErrSvc != "" {
				_, metrics, _ := getJSONWithRaw(t, c.client, c.serverFor(tc.wantNoErrSvc).URL+"/debug/metrics")
				errCount, _ := metrics["error_count"].(float64)
				if errCount != 0 {
					t.Fatalf("expected error_count == 0 on %s, got %v", tc.wantNoErrSvc, metrics["error_count"])
				}
			}
			if tc.wantMinMsSvc != "" && tc.wantMinMs > 0 {
				_, metrics, _ := getJSONWithRaw(t, c.client, c.serverFor(tc.wantMinMsSvc).URL+"/debug/metrics")
				avgLatency, _ := metrics["avg_latency_ms"].(float64)
				if avgLatency < tc.wantMinMs {
					t.Fatalf("expected avg_latency_ms >= %.0f on %s, got %.2f", tc.wantMinMs, tc.wantMinMsSvc, avgLatency)
				}
			}
			if tc.wantSlowProbeSvc != "" {
				_, _, elapsed := getJSONWithRaw(t, c.client, c.serverFor(tc.wantSlowProbeSvc).URL+tc.wantSlowProbePath)
				if elapsed < 1500*time.Millisecond {
					t.Fatalf("expected slow probe %s%s >= 1500ms, got %v", tc.wantSlowProbeSvc, tc.wantSlowProbePath, elapsed)
				}
			}

			for _, exp := range tc.wantLogHints {
				rawLogs, logsResp, _ := getJSONWithRaw(t, c.client, c.serverFor(exp.svc).URL+"/debug/logs")
				if !strings.Contains(rawLogs, exp.hint) {
					t.Fatalf("expected genuine log containing %q on %s, got %v", exp.hint, exp.svc, logsResp["logs"])
				}
			}

			if tc.wantNoiseSvc != "" {
				rawLogs, _, _ := getJSONWithRaw(t, c.client, c.serverFor(tc.wantNoiseSvc).URL+"/debug/logs")
				if len(rawLogs) <= 2048 {
					t.Fatalf("expected noisy logs > 2048 bytes on %s to trigger Artifact offload, got %d bytes", tc.wantNoiseSvc, len(rawLogs))
				}
				if strings.Contains(rawLogs[:400], tc.wantBuriedHint) {
					t.Fatalf("expected root cause %q to be buried past first 400B preview on %s", tc.wantBuriedHint, tc.wantNoiseSvc)
				}
				if !strings.Contains(rawLogs, tc.wantBuriedHint) {
					t.Fatalf("expected buried root cause %q in full logs on %s", tc.wantBuriedHint, tc.wantNoiseSvc)
				}
			}

			// Reset all services and verify healthy checkout & fast observability baseline.
			c.resetAll(t)
			for _, svc := range scenarios.AllServices {
				_, metrics, mDur := getJSONWithRaw(t, c.client, c.serverFor(svc).URL+"/debug/metrics")
				if mDur > 300*time.Millisecond {
					t.Fatalf("expected fast metrics after reset on %s, took %v", svc, mDur)
				}
				if reqs, _ := metrics["request_count"].(float64); reqs != 0 {
					t.Fatalf("expected request_count == 0 after reset on %s, got %v", svc, reqs)
				}
				if errs, _ := metrics["error_count"].(float64); errs != 0 {
					t.Fatalf("expected error_count == 0 after reset on %s, got %v", svc, errs)
				}
				_, _, lDur := getJSONWithRaw(t, c.client, c.serverFor(svc).URL+"/debug/logs")
				if lDur > 300*time.Millisecond {
					t.Fatalf("expected fast logs after reset on %s, took %v", svc, lDur)
				}
			}

			start := time.Now()
			healResp, err := c.client.Get(c.gateway.URL + "/api/checkout")
			if err != nil {
				t.Fatalf("GET /api/checkout after reset: %v", err)
			}
			healBody, _ := io.ReadAll(healResp.Body)
			healResp.Body.Close()
			if healResp.StatusCode != http.StatusOK {
				t.Fatalf("expected 200 after reset, got %d (body=%q)", healResp.StatusCode, string(healBody))
			}
			if !strings.Contains(string(healBody), `"order_created"`) {
				t.Fatalf("expected order_created after reset, got %q", string(healBody))
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("expected fast checkout after reset (<500ms), took %v", elapsed)
			}
		})
	}
}

func TestSwitchingScenariosLeavesNoStaleState(t *testing.T) {
	c := newTestLabCluster(t)

	// 1. Inject 3-service compound fault and generate traffic.
	for _, svc := range []string{"gateway", "order", "inventory"} {
		postFault(t, c.client, c.serverFor(svc).URL, "cascade_retry_storm")
	}
	resp, err := c.client.Get(c.gateway.URL + "/api/checkout")
	if err != nil {
		t.Fatalf("checkout cascade_retry_storm: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 during cascade_retry_storm, got %d", resp.StatusCode)
	}

	// 2. Switch to single-service fault (reset all first, then inject code_500 on order).
	c.resetAll(t)
	postFault(t, c.client, c.order.URL, "code_500")

	resp2, err := c.client.Get(c.gateway.URL + "/api/checkout")
	if err != nil {
		t.Fatalf("checkout code_500: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500 after switching to code_500, got %d", resp2.StatusCode)
	}

	// Inventory must have zero stale logs/errors from cascade_retry_storm.
	invRaw, invMetrics, _ := getJSONWithRaw(t, c.client, c.inventory.URL+"/debug/metrics")
	if invErrs, _ := invMetrics["error_count"].(float64); invErrs != 0 {
		t.Fatalf("expected 0 stale errors on inventory, got %s", invRaw)
	}
	invLogs, _, _ := getJSONWithRaw(t, c.client, c.inventory.URL+"/debug/logs")
	if strings.Contains(invLogs, "lock wait timeout") {
		t.Fatalf("stale cascade_retry_storm log leaked on inventory: %s", invLogs)
	}

	gwLogs, _, _ := getJSONWithRaw(t, c.client, c.gateway.URL+"/debug/logs")
	if strings.Contains(gwLogs, "circuit breaker state=open") {
		t.Fatalf("stale cascade_retry_storm log leaked on gateway: %s", gwLogs)
	}
}

func TestRejectsUnsupportedFaultForService(t *testing.T) {
	c := newTestLabCluster(t)
	body := bytes.NewBufferString(`{"fault":"slow_sql"}`)
	resp, err := c.client.Post(c.inventory.URL+"/debug/fault", "application/json", body)
	if err != nil {
		t.Fatalf("POST /debug/fault: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when injecting slow_sql on inventory, got %d", resp.StatusCode)
	}
}
