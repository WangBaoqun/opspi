package sidecar

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/gateway"
)

func boolPtr(v bool) *bool { return &v }

func TestSidecarHarnessPhaseGateAndBaselineToggle(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New("http://127.0.0.1:18999", 4)

	// 1. Harness enabled (default): out-of-phase k8s_rollback in triage is blocked and emits harness_guard.
	{
		mgr := NewManager("node", script, gw).WithMode("pi-scripted")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var events []EventPayload
		raw, err := mgr.Run(ctx, RunParams{
			IncidentID:     "inc-t02-pg-on",
			AlertName:      "OutOfPhaseAlert",
			Service:        "gateway",
			Branch:         "main",
			Phase:          "triage",
			Stage:          "triage",
			ScriptScenario: "out-of-phase",
		}, func(ev EventPayload) {
			events = append(events, ev)
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		var tr TriageResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			t.Fatalf("unmarshal triage result: %v", err)
		}
		if len(tr.Hypotheses) != 2 {
			t.Fatalf("expected 2 hypotheses after recovery, got %d", len(tr.Hypotheses))
		}

		var sawGuard, sawRollbackToolCall bool
		for _, ev := range events {
			if ev.Type == "harness_guard" && strings.Contains(string(ev.Payload), `"phase-gate"`) {
				sawGuard = true
			}
			if ev.Type == "tool_call" && strings.Contains(string(ev.Payload), `"k8s_rollback"`) {
				sawRollbackToolCall = true
			}
		}
		if !sawGuard {
			t.Fatalf("expected phase-gate harness_guard event, got events=%+v", events)
		}
		if sawRollbackToolCall {
			t.Fatalf("blocked k8s_rollback must not reach gateway.exec_tool")
		}
	}

	// 2. Harness disabled (baseline A/B mode): no guard event emitted and k8s_rollback reaches gateway.
	{
		mgr := NewManager("node", script, gw).WithMode("pi-scripted").WithHarnessEnabled(false)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var events []EventPayload
		_, err := mgr.Run(ctx, RunParams{
			IncidentID:     "inc-t02-pg-off",
			AlertName:      "BaselineOutOfPhaseAlert",
			Service:        "gateway",
			Branch:         "main",
			Phase:          "triage",
			Stage:          "triage",
			HarnessEnabled: boolPtr(false),
			ScriptScenario: "out-of-phase",
		}, func(ev EventPayload) {
			events = append(events, ev)
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		var sawGuard, sawRollbackToolCall bool
		for _, ev := range events {
			if ev.Type == "harness_guard" || ev.Type == "doom_loop_triggered" {
				sawGuard = true
			}
			if ev.Type == "tool_call" && strings.Contains(string(ev.Payload), `"k8s_rollback"`) {
				sawRollbackToolCall = true
			}
		}
		if sawGuard {
			t.Fatalf("expected zero guard events when harness disabled")
		}
		if !sawRollbackToolCall {
			t.Fatalf("expected baseline mode to forward k8s_rollback to gateway")
		}
	}
}

func TestSidecarHarnessDoomLoopGuard(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New("http://127.0.0.1:18999", 4)
	mgr := NewManager("node", script, gw).WithMode("pi-scripted")

	// Soft threshold steering + convergence.
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var events []EventPayload
		raw, err := mgr.Run(ctx, RunParams{
			IncidentID:     "inc-t02-dl-steer",
			AlertName:      "DoomLoopSteer",
			Service:        "gateway",
			Branch:         "main",
			Phase:          "triage",
			Stage:          "triage",
			ScriptScenario: "doom-loop",
		}, func(ev EventPayload) {
			events = append(events, ev)
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		var tr TriageResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			t.Fatalf("unmarshal triage result: %v", err)
		}
		if len(tr.Hypotheses) != 2 {
			t.Fatalf("expected 2 hypotheses after steering, got %d", len(tr.Hypotheses))
		}
		var sawSteer, sawHealthCheck bool
		for _, ev := range events {
			if ev.Type == "harness_guard" && strings.Contains(string(ev.Payload), `"doom-loop-guard"`) {
				sawSteer = true
			}
			if ev.Type == "tool_call" && strings.Contains(string(ev.Payload), `"check_service_health"`) {
				sawHealthCheck = true
			}
		}
		if !sawSteer || !sawHealthCheck {
			t.Fatalf("expected doom-loop steer and recovery tool call (sawSteer=%v sawHealthCheck=%v)", sawSteer, sawHealthCheck)
		}
	}

	// Hard threshold circuit-break.
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var events []EventPayload
		_, err := mgr.Run(ctx, RunParams{
			IncidentID:     "inc-t02-dl-break",
			AlertName:      "DoomLoopBreak",
			Service:        "gateway",
			Branch:         "main",
			Phase:          "triage",
			Stage:          "triage",
			ScriptScenario: "doom-loop-break",
		}, func(ev EventPayload) {
			events = append(events, ev)
		})
		if err != nil {
			t.Fatalf("unexpected error on circuit-break: %v", err)
		}
		var sawBreak bool
		for _, ev := range events {
			if ev.Type == "doom_loop_triggered" && strings.Contains(string(ev.Payload), `"circuit_break"`) {
				sawBreak = true
			}
		}
		if !sawBreak {
			t.Fatalf("expected doom_loop_triggered circuit_break event, got events=%+v", events)
		}
	}
}
