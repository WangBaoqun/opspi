package sidecar

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/gateway"
)

func TestSidecarBidirectionalRPCAndApprovalGate(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New("http://127.0.0.1:18999", 4) // unreachable lab still returns structured JSON
	mgr := NewManager("node", script, gw)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var events []EventPayload
	res, err := mgr.Run(ctx, RunParams{
		IncidentID: "test-inc-1",
		AlertName:  "CheckoutHighLatency",
		Service:    "gateway",
		Severity:   "P1",
		Summary:    "P99 > 2s",
		Branch:     "main",
		Phase:      "triage",
		Budget:     RunBudget{MaxSteps: 6, TimeoutMS: 5000},
	}, func(ev EventPayload) {
		events = append(events, ev)
	})
	if err != nil {
		t.Fatalf("unexpected sidecar error: %v", err)
	}
	if len(events) < 5 {
		t.Fatalf("expected >=5 streamed events, got %d", len(events))
	}

	var report map[string]any
	if err := json.Unmarshal(res, &report); err != nil {
		t.Fatalf("invalid final report json: %v", err)
	}
	if report["incident_id"] != "test-inc-1" {
		t.Fatalf("unexpected incident_id: %v", report["incident_id"])
	}
	// Verify high-risk write tool was blocked by Go Gateway
	if status, _ := report["remediation_status"].(string); status == "executed" {
		t.Fatalf("expected k8s_rollback to be blocked by gateway, got executed")
	}
}

func TestSidecarContextCascadeCancel(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New("http://127.0.0.1:18999", 4)
	mgr := NewManager("node", script, gw)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancel()
	}()

	_, err := mgr.Run(ctx, RunParams{
		IncidentID: "test-inc-cancel",
		AlertName:  "CancelTest",
		Service:    "gateway",
		Branch:     "main",
		Phase:      "triage",
	}, nil)
	if err == nil {
		t.Fatalf("expected context cancellation error, got nil")
	}
}
