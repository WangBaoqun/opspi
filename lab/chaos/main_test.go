package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opspi/opspi/lab/scenarios"
)

func TestPrintScenariosIncludesAllAndReset(t *testing.T) {
	var buf bytes.Buffer
	printScenarios(&buf)
	out := buf.String()
	for _, sc := range scenarios.List() {
		if !strings.Contains(out, sc.Name) {
			t.Fatalf("printScenarios missing %q:\n%s", sc.Name, out)
		}
	}
	if !strings.Contains(out, "reset") {
		t.Fatalf("printScenarios missing reset option:\n%s", out)
	}
}

func TestApplyScenarioResetsAllBeforeInjecting(t *testing.T) {
	var mu sync.Mutex
	var calls []string

	makeSrv := func(svc string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Fault string `json:"fault"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			calls = append(calls, svc+":"+body.Fault)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"service": svc, "active_fault": body.Fault})
		}))
	}

	gw := makeSrv("gateway")
	ord := makeSrv("order")
	inv := makeSrv("inventory")
	defer gw.Close()
	defer ord.Close()
	defer inv.Close()

	urls := map[string]string{
		"gateway":   gw.URL + "/debug/fault",
		"order":     ord.URL + "/debug/fault",
		"inventory": inv.URL + "/debug/fault",
	}
	client := &http.Client{Timeout: 2 * time.Second}

	sc, ok := scenarios.Lookup("cascade_retry_storm")
	if !ok {
		t.Fatal("cascade_retry_storm not found")
	}
	if err := applyScenario(client, urls, sc); err != nil {
		t.Fatalf("applyScenario failed: %v", err)
	}

	want := []string{
		"gateway:reset",
		"order:reset",
		"inventory:reset",
		"gateway:cascade_retry_storm",
		"order:cascade_retry_storm",
		"inventory:cascade_retry_storm",
	}
	if strings.Join(calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls=%v, want %v", calls, want)
	}

	calls = nil
	if err := resetAll(client, urls); err != nil {
		t.Fatalf("resetAll failed: %v", err)
	}
	if strings.Join(calls, ",") != "gateway:reset,order:reset,inventory:reset" {
		t.Fatalf("reset calls=%v", calls)
	}
}
