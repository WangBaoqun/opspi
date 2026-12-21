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
)

var allFaultNames = []string{
	"slow_sql",
	"code_500",
	"conn_pool",
	"redis_timeout",
	"bad_config",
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
		client:    &http.Client{Timeout: 5 * time.Second},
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
		t.Fatalf("POST /debug/fault expected 200, got %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode fault response: %v", err)
	}
	return out
}

func getJSONWithRaw(t *testing.T, client *http.Client, url string) (string, map[string]any) {
	t.Helper()
	resp, err := client.Get(url)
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
	return string(b), decoded
}

func assertNoLeakage(t *testing.T, c *labCluster, stage string) {
	t.Helper()
	for _, svc := range []string{"gateway", "order", "inventory"} {
		base := c.serverFor(svc).URL
		for _, ep := range []string{"/healthz", "/debug/metrics", "/debug/logs"} {
			raw, decoded := getJSONWithRaw(t, c.client, base+ep)
			lower := strings.ToLower(raw)

			if _, hasKey := decoded["active_fault"]; hasKey {
				t.Errorf("[%s] %s%s must not contain active_fault key: %s", stage, svc, ep, raw)
			}
			if strings.Contains(lower, "active_fault") {
				t.Errorf("[%s] %s%s leaked active_fault substring: %s", stage, svc, ep, raw)
			}
			if strings.Contains(lower, "chaos fault updated") {
				t.Errorf("[%s] %s%s leaked chaos fault update log: %s", stage, svc, ep, raw)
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
	cases := []struct {
		fault       string
		targetSvc   string
		wantStatus  int
		wantErr     bool
		wantMinMs   float64
		wantLogHint string
	}{
		{
			fault:       "slow_sql",
			targetSvc:   "order",
			wantStatus:  http.StatusOK,
			wantErr:     false,
			wantMinMs:   1000,
			wantLogHint: "missing index idx_user_status",
		},
		{
			fault:       "code_500",
			targetSvc:   "order",
			wantStatus:  http.StatusInternalServerError,
			wantErr:     true,
			wantLogHint: "nil pointer dereference",
		},
		{
			fault:       "conn_pool",
			targetSvc:   "order",
			wantStatus:  http.StatusServiceUnavailable,
			wantErr:     true,
			wantLogHint: "db connection pool exhausted",
		},
		{
			fault:       "redis_timeout",
			targetSvc:   "inventory",
			wantStatus:  http.StatusGatewayTimeout,
			wantErr:     true,
			wantMinMs:   900,
			wantLogHint: "redis GET stock:sku-1001 i/o timeout",
		},
		{
			fault:       "bad_config",
			targetSvc:   "gateway",
			wantStatus:  http.StatusGatewayTimeout,
			wantErr:     true,
			wantLogHint: "upstream timeout misconfigured",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.fault, func(t *testing.T) {
			t.Parallel()
			c := newTestLabCluster(t)

			// Inject fault and confirm admin endpoint response still works.
			faultResp := postFault(t, c.client, c.serverFor(tc.targetSvc).URL, tc.fault)
			if got := faultResp["active_fault"]; got != tc.fault {
				t.Fatalf("admin POST /debug/fault returned active_fault=%v, want %q", got, tc.fault)
			}

			// Immediately after injection (before traffic), no observability endpoint leaks fault info.
			assertNoLeakage(t, c, "after-inject")

			// Hit gateway checkout endpoint to trigger real request-path symptoms.
			resp, err := c.client.Get(c.gateway.URL + "/api/checkout")
			if err != nil {
				t.Fatalf("GET /api/checkout: %v", err)
			}
			bodyBytes, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("GET /api/checkout status=%d, want %d (body=%q)", resp.StatusCode, tc.wantStatus, string(bodyBytes))
			}
			if strings.Contains(strings.ToLower(string(bodyBytes)), tc.fault) {
				t.Fatalf("GET /api/checkout body leaked fault name %q: %q", tc.fault, string(bodyBytes))
			}

			// After traffic, still zero leakage across all 3 services' observability endpoints.
			assertNoLeakage(t, c, "after-traffic")

			// Verify real runtime symptoms exist on the target service.
			_, metrics := getJSONWithRaw(t, c.client, c.serverFor(tc.targetSvc).URL+"/debug/metrics")
			reqCount, _ := metrics["request_count"].(float64)
			errCount, _ := metrics["error_count"].(float64)
			avgLatency, _ := metrics["avg_latency_ms"].(float64)
			if reqCount < 1 {
				t.Fatalf("expected request_count >= 1 on %s, got %v", tc.targetSvc, metrics["request_count"])
			}
			if tc.wantErr && errCount < 1 {
				t.Fatalf("expected error_count >= 1 on %s, got %v", tc.targetSvc, metrics["error_count"])
			}
			if !tc.wantErr && errCount != 0 {
				t.Fatalf("expected error_count == 0 on %s, got %v", tc.targetSvc, metrics["error_count"])
			}
			if tc.wantMinMs > 0 && avgLatency < tc.wantMinMs {
				t.Fatalf("expected avg_latency_ms >= %.0f on %s, got %.2f", tc.wantMinMs, tc.targetSvc, avgLatency)
			}

			rawLogs, logsResp := getJSONWithRaw(t, c.client, c.serverFor(tc.targetSvc).URL+"/debug/logs")
			if !strings.Contains(rawLogs, tc.wantLogHint) {
				t.Fatalf("expected genuine business log containing %q on %s, got %v", tc.wantLogHint, tc.targetSvc, logsResp["logs"])
			}

			// Reset all services and verify healthy checkout behavior is restored.
			for _, svc := range []string{"gateway", "order", "inventory"} {
				resetResp := postFault(t, c.client, c.serverFor(svc).URL, "reset")
				if got := resetResp["active_fault"]; got != "" {
					t.Fatalf("reset on %s returned active_fault=%v, want empty string", svc, got)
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
