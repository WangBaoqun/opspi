package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMemoryStoreUpdateIncidentMetricsAndCompatibility(t *testing.T) {
	st := NewMemoryStore()
	ctx := context.Background()

	inc, _, err := st.CreateOrReuseActiveIncident(ctx, Incident{
		TenantID:         "team-a",
		AlertFingerprint: "order:metrics_test",
		AlertName:        "MetricsAlert",
		Service:          "order",
		Severity:         "P1",
	})
	if err != nil {
		t.Fatalf("create incident: %v", err)
	}

	// Newly created / historical incident has zero tokens and nil metrics (no error).
	if inc.TotalTokens != 0 || inc.MetricsJSON != nil {
		t.Fatalf("expected empty initial metrics, got tokens=%d raw=%s", inc.TotalTokens, string(inc.MetricsJSON))
	}
	if ParseMetrics(inc.MetricsJSON) != nil {
		t.Fatalf("expected ParseMetrics(nil) == nil")
	}
	if ParseMetrics(json.RawMessage(`{}`)) != nil || ParseMetrics(json.RawMessage(`null`)) != nil || ParseMetrics(json.RawMessage(`{bad`)) != nil {
		t.Fatalf("expected ParseMetrics to tolerate empty/null/invalid JSON")
	}

	// Unknown incident returns ErrNotFound.
	if err := st.UpdateIncidentMetrics(ctx, "missing-id", 10, json.RawMessage(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	m := IncidentMetrics{
		InputTokens:           100,
		OutputTokens:          40,
		CacheReadTokens:       30,
		CacheWriteTokens:      20,
		CacheTokens:           50,
		TotalTokens:           190,
		LLMTurns:              4,
		ToolCalls:             6,
		TotalDurationMS:       320,
		TriageDurationMS:      80,
		InvestigateDurationMS: 140,
		MergeDurationMS:       100,
		HarnessGuardCount:     2,
		PhaseGateBlocks:       1,
		EvidenceRejections:    1,
		Stages: []StageMetrics{
			{Stage: "triage", Branch: "main", Status: "completed", TotalTokens: 60, LLMTurns: 2, ToolCalls: 2, DurationMS: 80},
		},
	}
	if err := st.UpdateIncidentMetrics(ctx, inc.ID, m.TotalTokens, MarshalMetrics(m)); err != nil {
		t.Fatalf("update metrics: %v", err)
	}

	got, err := st.GetIncident(ctx, "team-a", inc.ID)
	if err != nil {
		t.Fatalf("get incident: %v", err)
	}
	if got.TotalTokens != 190 {
		t.Fatalf("expected TotalTokens=190, got %d", got.TotalTokens)
	}
	parsed := ParseMetrics(got.MetricsJSON)
	if parsed == nil || parsed.TotalTokens != 190 || parsed.CacheTokens != 50 || parsed.HarnessGuardCount != 2 || len(parsed.Stages) != 1 {
		t.Fatalf("unexpected parsed metrics: %+v", parsed)
	}

	// ListIncidents returns identical metrics.
	list, err := st.ListIncidents(ctx, "team-a", 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("list incidents: err=%v len=%d", err, len(list))
	}
	if list[0].TotalTokens != 190 || ParseMetrics(list[0].MetricsJSON) == nil {
		t.Fatalf("list incident missing metrics: %+v", list[0])
	}

	// Negative tokens clamped to 0.
	if err := st.UpdateIncidentMetrics(ctx, inc.ID, -5, nil); err != nil {
		t.Fatalf("update negative tokens: %v", err)
	}
	got2, _ := st.GetIncident(ctx, "team-a", inc.ID)
	if got2.TotalTokens != 0 {
		t.Fatalf("expected negative tokens clamped to 0, got %d", got2.TotalTokens)
	}
}

func TestMigrationsDefineMetricsJSONColumn(t *testing.T) {
	for _, rel := range []string{"001_init.sql", "002_usage_metrics.sql"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "migrations", rel))
		if err != nil {
			t.Fatalf("read migration %s: %v", rel, err)
		}
		if !strings.Contains(string(data), "metrics_json") {
			t.Fatalf("migration %s must define metrics_json column to match PGStore", rel)
		}
	}
}
