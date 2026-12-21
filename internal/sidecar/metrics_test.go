package sidecar

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/gateway"
)

func TestSidecarEmitsStageMetricsInMockAndPiScripted(t *testing.T) {
	script := filepath.Join("..", "..", "sidecar-pi", "src", "rpc-bridge.mjs")
	gw := gateway.New("http://127.0.0.1:18999", 4)

	t.Run("mock mode emits duration and tool_calls", func(t *testing.T) {
		mgr := NewManager("node", script, gw).WithMode("mock")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var stageEv *StageMetrics
		raw, err := mgr.Run(ctx, RunParams{
			IncidentID: "inc-m-mock",
			AlertName:  "MockMetrics",
			Service:    "gateway",
			Branch:     "main",
			Phase:      "triage",
			Stage:      "triage",
		}, func(ev EventPayload) {
			if ev.Type == "stage_metrics" {
				var sm StageMetrics
				if json.Unmarshal(ev.Payload, &sm) == nil {
					stageEv = &sm
				}
			}
		})
		if err != nil {
			t.Fatalf("mock triage failed: %v", err)
		}
		var tr TriageResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			t.Fatalf("unmarshal triage: %v", err)
		}
		if stageEv == nil || tr.Metrics == nil {
			t.Fatalf("expected stage_metrics event and result.metrics (ev=%v res=%v)", stageEv, tr.Metrics)
		}
		if stageEv.ToolCalls != 2 || stageEv.Status != "completed" {
			t.Fatalf("unexpected mock stage metrics: %+v", stageEv)
		}
	})

	t.Run("pi-scripted emits tokens, turns, tools, and harness stats", func(t *testing.T) {
		mgr := NewManager("node", script, gw).WithMode("pi-scripted")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var stageEv *StageMetrics
		raw, err := mgr.Run(ctx, RunParams{
			IncidentID:     "inc-m-pi",
			AlertName:      "PiMetrics",
			Service:        "gateway",
			Branch:         "main",
			Phase:          "triage",
			Stage:          "triage",
			ScriptScenario: "out-of-phase",
		}, func(ev EventPayload) {
			if ev.Type == "stage_metrics" {
				var sm StageMetrics
				if json.Unmarshal(ev.Payload, &sm) == nil {
					stageEv = &sm
				}
			}
		})
		if err != nil {
			t.Fatalf("pi-scripted triage failed: %v", err)
		}
		var tr TriageResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			t.Fatalf("unmarshal triage: %v", err)
		}
		if stageEv == nil || tr.Metrics == nil {
			t.Fatalf("expected stage_metrics event and result.metrics (ev=%v res=%v)", stageEv, tr.Metrics)
		}
		if stageEv.TotalTokens <= 0 || stageEv.LLMTurns < 3 || stageEv.ToolCalls < 3 {
			t.Fatalf("unexpected pi-scripted metrics: %+v", stageEv)
		}
		if stageEv.PhaseGateBlocks != 1 || stageEv.HarnessGuardCount < 1 {
			t.Fatalf("expected phase_gate_blocks=1, got %+v", stageEv)
		}
	})
}
