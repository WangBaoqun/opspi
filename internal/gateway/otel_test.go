package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func attrMap(attrs []attribute.KeyValue) map[string]attribute.Value {
	m := make(map[string]attribute.Value, len(attrs))
	for _, kv := range attrs {
		m[string(kv.Key)] = kv.Value
	}
	return m
}

func hasEvent(sp tracetest.SpanStub, name string) bool {
	for _, ev := range sp.Events {
		if ev.Name == name {
			return true
		}
	}
	return false
}

func waitPendingApprovalID(t *testing.T, st store.Store, tenantID, incidentID string) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		list, _ := st.ListApprovalsByIncident(context.Background(), tenantID, incidentID)
		for _, a := range list {
			if a.Status == store.ApprovalPending {
				return a.ID
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pending approval")
	return ""
}

func TestGatewayReadOnlyAndOffloadTracing(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, err := telemetry.Init(context.Background(), telemetry.Config{
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("init telemetry: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service": "gateway",
			"logs":    []string{strings.Repeat("WARN SLOW_SQL duration=1500ms ", 20)},
		})
	}))
	defer fakeLab.Close()

	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	defer st.Close()
	defer bus.Close()

	inc, _, err := st.CreateOrReuseActiveIncident(context.Background(), store.Incident{
		TenantID:         "team-otel",
		AlertFingerprint: "gw:offload_trace",
		AlertName:        "SlowLogAlert",
		Service:          "gateway",
	})
	if err != nil {
		t.Fatalf("create incident: %v", err)
	}

	gw := New(fakeLab.URL, 4, WithApprovalBackend(st, bus, 2*time.Second), WithMaxInlineBytes(120))
	res, err := gw.Execute(context.Background(), inc.ID, "tc-1", "query_logs", "read_only", json.RawMessage(`{"service":"gateway"}`))
	if err != nil {
		t.Fatalf("query_logs failed: %v", err)
	}
	m := res.(map[string]any)
	artifactID, _ := m["artifact_id"].(string)
	if artifactID == "" {
		t.Fatalf("expected offloaded artifact_id, got %+v", res)
	}

	if _, err := gw.Execute(context.Background(), inc.ID, "tc-2", "read_artifact", "read_only", json.RawMessage(`{"artifact_id":"`+artifactID+`","offset":0,"limit":64}`)); err != nil {
		t.Fatalf("read_artifact failed: %v", err)
	}

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 gateway spans, got %d", len(spans))
	}

	logAttrs := attrMap(spans[0].Attributes)
	if spans[0].Name != "gateway.tool_call" {
		t.Fatalf("expected gateway.tool_call, got %q", spans[0].Name)
	}
	if logAttrs["opspi.risk_level"].AsString() != "read_only" {
		t.Fatalf("expected read_only risk, got %v", logAttrs["opspi.risk_level"])
	}
	if !logAttrs["opspi.offloaded"].AsBool() {
		t.Fatalf("expected opspi.offloaded=true")
	}
	if logAttrs["opspi.artifact_id"].AsString() != artifactID {
		t.Fatalf("expected artifact_id %q, got %q", artifactID, logAttrs["opspi.artifact_id"].AsString())
	}
	if !hasEvent(spans[0], "artifact.offloaded") {
		t.Fatalf("expected artifact.offloaded event on span")
	}

	readAttrs := attrMap(spans[1].Attributes)
	if readAttrs["opspi.tool_name"].AsString() != "read_artifact" || readAttrs["opspi.artifact_id"].AsString() != artifactID {
		t.Fatalf("unexpected read_artifact span attrs: %+v", readAttrs)
	}
}

func TestGatewayHITLApprovalLifecycleSpans(t *testing.T) {
	cases := []struct {
		name           string
		timeout        time.Duration
		action         func(t *testing.T, st store.Store, bus eventbus.EventBus, cancel context.CancelFunc, approvalID string)
		wantErr        error
		wantStatus     string
		wantEvent      string
		wantCodeError  bool
	}{
		{
			name:    "approved",
			timeout: 2 * time.Second,
			action: func(t *testing.T, st store.Store, bus eventbus.EventBus, _ context.CancelFunc, approvalID string) {
				dec, err := st.DecideApproval(context.Background(), "team-a", approvalID, store.ApprovalApproved, "sre-a", "safe reset")
				if err != nil {
					t.Fatalf("decide: %v", err)
				}
				_ = bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
					ApprovalID: dec.ID, IncidentID: dec.IncidentID, Status: dec.Status, Reviewer: dec.Reviewer, Reason: dec.DecisionReason,
				})
			},
			wantStatus: store.ApprovalApproved,
			wantEvent:  "approval.approved",
		},
		{
			name:    "rejected",
			timeout: 2 * time.Second,
			action: func(t *testing.T, st store.Store, bus eventbus.EventBus, _ context.CancelFunc, approvalID string) {
				dec, err := st.DecideApproval(context.Background(), "team-a", approvalID, store.ApprovalRejected, "sre-b", "peak window")
				if err != nil {
					t.Fatalf("decide: %v", err)
				}
				_ = bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
					ApprovalID: dec.ID, IncidentID: dec.IncidentID, Status: dec.Status, Reviewer: dec.Reviewer, Reason: dec.DecisionReason,
				})
			},
			wantStatus: store.ApprovalRejected,
			wantEvent:  "approval.rejected",
		},
		{
			name:    "expired",
			timeout: 80 * time.Millisecond,
			action: func(_ *testing.T, _ store.Store, _ eventbus.EventBus, _ context.CancelFunc, _ string) {
				// Let approval timeout naturally.
			},
			wantErr:       ErrApprovalExpired,
			wantStatus:    store.ApprovalExpired,
			wantEvent:     "approval.expired",
			wantCodeError: true,
		},
		{
			name:    "cancelled",
			timeout: 2 * time.Second,
			action: func(_ *testing.T, _ store.Store, _ eventbus.EventBus, cancel context.CancelFunc, _ string) {
				cancel()
			},
			wantErr:       context.Canceled,
			wantStatus:    store.ApprovalCancelled,
			wantEvent:     "approval.cancelled",
			wantCodeError: true,
		},
	}

	fakeLab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer fakeLab.Close()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			p, err := telemetry.Init(context.Background(), telemetry.Config{
				SpanExporter: exp,
				SyncExport:   true,
			})
			if err != nil {
				t.Fatalf("init telemetry: %v", err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()

			st := store.NewMemoryStore()
			bus := eventbus.NewMemoryBus()
			defer st.Close()
			defer bus.Close()

			inc, _, err := st.CreateOrReuseActiveIncident(context.Background(), store.Incident{
				TenantID:         "team-a",
				AlertFingerprint: "gw:" + tc.name,
				AlertName:        "TestAlert",
				Service:          "gateway",
			})
			if err != nil {
				t.Fatalf("create incident: %v", err)
			}

			gw := New(fakeLab.URL, 4, WithApprovalBackend(st, bus, tc.timeout))
			execCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			errCh := make(chan error, 1)
			go func() {
				_, e := gw.Execute(execCtx, inc.ID, "tc-"+tc.name, "k8s_rollback", "write_high_risk", json.RawMessage(`{"deployment":"gateway","revision":17}`))
				errCh <- e
			}()

			approvalID := waitPendingApprovalID(t, st, "team-a", inc.ID)
			tc.action(t, st, bus, cancel, approvalID)

			gotErr := <-errCh
			if tc.wantErr != nil && !errors.Is(gotErr, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, gotErr)
			}
			if tc.wantErr == nil && gotErr != nil {
				t.Fatalf("unexpected error: %v", gotErr)
			}

			spans := exp.GetSpans()
			var toolSpan, waitSpan *tracetest.SpanStub
			for i := range spans {
				switch spans[i].Name {
				case "gateway.tool_call":
					toolSpan = &spans[i]
				case "hitl.approval_wait":
					waitSpan = &spans[i]
				}
			}
			if toolSpan == nil || waitSpan == nil {
				t.Fatalf("expected both gateway.tool_call and hitl.approval_wait spans, got %d spans", len(spans))
			}
			if waitSpan.Parent.SpanID() != toolSpan.SpanContext.SpanID() {
				t.Fatalf("expected hitl.approval_wait parent to be gateway.tool_call")
			}
			if attrMap(toolSpan.Attributes)["opspi.risk_level"].AsString() != "write_high_risk" {
				t.Fatalf("expected write_high_risk on tool span")
			}
			wAttrs := attrMap(waitSpan.Attributes)
			if wAttrs["opspi.approval_status"].AsString() != tc.wantStatus {
				t.Fatalf("expected approval_status=%q, got %q", tc.wantStatus, wAttrs["opspi.approval_status"].AsString())
			}
			if !hasEvent(*waitSpan, "approval.requested") || !hasEvent(*waitSpan, tc.wantEvent) {
				t.Fatalf("expected approval.requested and %s events, got %+v", tc.wantEvent, waitSpan.Events)
			}
			if tc.wantCodeError && waitSpan.Status.Code != codes.Error {
				t.Fatalf("expected Error status on %s approval span, got %v", tc.name, waitSpan.Status.Code)
			}
		})
	}
}
