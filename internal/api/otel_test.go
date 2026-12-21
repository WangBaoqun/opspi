package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func spanAttrs(sp tracetest.SpanStub) map[string]attribute.Value {
	m := make(map[string]attribute.Value, len(sp.Attributes))
	for _, kv := range sp.Attributes {
		m[string(kv.Key)] = kv.Value
	}
	return m
}

func spanHasEvent(sp tracetest.SpanStub, name string) bool {
	for _, ev := range sp.Events {
		if ev.Name == name {
			return true
		}
	}
	return false
}

func doJSONWithTrace(t *testing.T, method, url, tenant, traceparent string, body any) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req, err := http.NewRequest(method, url, &buf)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if tenant != "" {
		req.Header.Set("X-Tenant-ID", tenant)
	}
	if traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	return resp
}

func TestEndToEndForkJoinAndHITLTraceTree(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	provider, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName:  "opspi-e2e-otel",
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("init telemetry: %v", err)
	}
	defer func() { _ = provider.Shutdown(context.Background()) }()

	srv, _ := newTestServer(t, api.Config{})

	const (
		incomingTraceID = "0af7651916cd43dd8448eb211c80319c"
		incomingSpanID  = "b7ad6b7169203331"
		traceparent     = "00-" + incomingTraceID + "-" + incomingSpanID + "-01"
	)

	// 1. Trigger 202 async incident with incoming W3C traceparent.
	resp := doJSONWithTrace(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-otel", traceparent, map[string]string{
		"alert_fingerprint": "otel:fork_join_tree",
		"alert_name":        "CheckoutHighLatency",
		"service":           "gateway",
		"severity":          "P1",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}
	var createRes struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	resp.Body.Close()

	// 2. Approve the high-risk remediation action.
	approvalID := waitForPendingApproval(t, srv.URL, "team-otel", createRes.IncidentID)
	decResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/approvals/"+approvalID+"/decision", "team-otel", map[string]string{
		"decision": "approve",
		"reviewer": "sre-otel",
		"reason":   "verified in otel test",
	})
	if decResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on approval decision, got %d", decResp.StatusCode)
	}
	decResp.Body.Close()

	// 3. Wait for completion.
	inc := waitForTerminalIncident(t, srv.URL, "team-otel", createRes.IncidentID)
	if inc.Status != store.StatusCompleted {
		t.Fatalf("expected completed, got %s (err=%s)", inc.Status, inc.ErrorMessage)
	}

	// 4. Inspect full exported Span tree.
	spans := exp.GetSpans()
	byID := make(map[string]tracetest.SpanStub, len(spans))
	var (
		httpCreateSpan *tracetest.SpanStub
		incRunSpan     *tracetest.SpanStub
		triageSpan     *tracetest.SpanStub
		invSpan        *tracetest.SpanStub
		mergeSpan      *tracetest.SpanStub
		branchSpans    []tracetest.SpanStub
		toolSpans      []tracetest.SpanStub
		approvalSpans  []tracetest.SpanStub
	)
	for i := range spans {
		sp := spans[i]
		byID[sp.SpanContext.SpanID().String()] = sp
		switch sp.Name {
		case "POST /api/v1/incidents":
			cp := sp
			httpCreateSpan = &cp
		case "incident.run":
			cp := sp
			incRunSpan = &cp
		case "incident.triage":
			cp := sp
			triageSpan = &cp
		case "incident.investigate":
			cp := sp
			invSpan = &cp
		case "investigate.branch":
			branchSpans = append(branchSpans, sp)
		case "incident.merge":
			cp := sp
			mergeSpan = &cp
		case "gateway.tool_call":
			toolSpans = append(toolSpans, sp)
		case "hitl.approval_wait":
			approvalSpans = append(approvalSpans, sp)
		}
	}

	if httpCreateSpan == nil || incRunSpan == nil || triageSpan == nil || invSpan == nil || mergeSpan == nil {
		t.Fatalf("missing core pipeline spans: http=%v run=%v triage=%v inv=%v merge=%v",
			httpCreateSpan != nil, incRunSpan != nil, triageSpan != nil, invSpan != nil, mergeSpan != nil)
	}

	// Trace propagation across HTTP -> 202 async boundary.
	if httpCreateSpan.SpanContext.TraceID().String() != incomingTraceID {
		t.Fatalf("expected HTTP root trace ID %s, got %s", incomingTraceID, httpCreateSpan.SpanContext.TraceID())
	}
	if httpCreateSpan.Parent.SpanID().String() != incomingSpanID {
		t.Fatalf("expected HTTP root parent %s, got %s", incomingSpanID, httpCreateSpan.Parent.SpanID())
	}
	if incRunSpan.SpanContext.TraceID().String() != incomingTraceID {
		t.Fatalf("expected incident.run trace ID %s, got %s", incomingTraceID, incRunSpan.SpanContext.TraceID())
	}
	if incRunSpan.Parent.SpanID() != httpCreateSpan.SpanContext.SpanID() {
		t.Fatalf("expected incident.run parent == HTTP create span")
	}

	// Core parent-child hierarchy.
	if triageSpan.Parent.SpanID() != incRunSpan.SpanContext.SpanID() {
		t.Fatalf("expected incident.triage parent == incident.run")
	}
	if invSpan.Parent.SpanID() != incRunSpan.SpanContext.SpanID() {
		t.Fatalf("expected incident.investigate parent == incident.run")
	}
	if mergeSpan.Parent.SpanID() != incRunSpan.SpanContext.SpanID() {
		t.Fatalf("expected incident.merge parent == incident.run")
	}

	// Core incident.run attributes.
	runAttrs := spanAttrs(*incRunSpan)
	if runAttrs["opspi.incident_id"].AsString() != createRes.IncidentID {
		t.Fatalf("unexpected opspi.incident_id: %v", runAttrs["opspi.incident_id"])
	}
	if runAttrs["opspi.tenant_id"].AsString() != "team-otel" {
		t.Fatalf("unexpected opspi.tenant_id: %v", runAttrs["opspi.tenant_id"])
	}
	if runAttrs["opspi.status"].AsString() != store.StatusCompleted {
		t.Fatalf("unexpected opspi.status: %v", runAttrs["opspi.status"])
	}
	if _, ok := runAttrs["opspi.total_tokens"]; !ok {
		t.Fatalf("expected opspi.total_tokens attribute on incident.run")
	}

	// Concurrent investigate branches: distinct SpanIDs, child of incident.investigate, merged/pruned statuses.
	if len(branchSpans) < 2 {
		t.Fatalf("expected >= 2 investigate.branch spans, got %d", len(branchSpans))
	}
	seenBranchSpanIDs := make(map[string]bool)
	branchStatuses := make(map[string]string)
	for _, b := range branchSpans {
		if b.SpanContext.TraceID().String() != incomingTraceID {
			t.Fatalf("branch %s did not share trace ID", b.Name)
		}
		if b.Parent.SpanID() != invSpan.SpanContext.SpanID() {
			t.Fatalf("branch span parent must be incident.investigate")
		}
		sid := b.SpanContext.SpanID().String()
		if seenBranchSpanIDs[sid] {
			t.Fatalf("duplicate branch span ID %s", sid)
		}
		seenBranchSpanIDs[sid] = true

		bAttrs := spanAttrs(b)
		if bAttrs["opspi.incident_id"].AsString() != createRes.IncidentID {
			t.Fatalf("unexpected branch incident_id: %v", bAttrs["opspi.incident_id"])
		}
		branchStatuses[bAttrs["opspi.branch"].AsString()] = bAttrs["opspi.branch_status"].AsString()
	}
	if branchStatuses["hyp-order-db"] != "merged" || branchStatuses["hyp-inventory-redis"] != "pruned" {
		t.Fatalf("unexpected branch statuses on spans: %+v", branchStatuses)
	}

	// Gateway tool calls and HITL approval wait spans attached under the pipeline.
	if len(toolSpans) == 0 {
		t.Fatalf("expected gateway.tool_call spans")
	}
	var sawHighRisk bool
	for _, ts := range toolSpans {
		if ts.SpanContext.TraceID().String() != incomingTraceID {
			t.Fatalf("tool span did not inherit trace ID")
		}
		parent, ok := byID[ts.Parent.SpanID().String()]
		if !ok || (parent.Name != "incident.triage" && parent.Name != "investigate.branch" && parent.Name != "incident.merge") {
			t.Fatalf("unexpected tool span parent: %q (found=%v)", parent.Name, ok)
		}
		if spanAttrs(ts)["opspi.risk_level"].AsString() == "write_high_risk" {
			sawHighRisk = true
		}
	}
	if !sawHighRisk {
		t.Fatalf("expected at least one write_high_risk gateway.tool_call span")
	}

	if len(approvalSpans) != 1 {
		t.Fatalf("expected 1 hitl.approval_wait span, got %d", len(approvalSpans))
	}
	ap := approvalSpans[0]
	if ap.SpanContext.TraceID().String() != incomingTraceID {
		t.Fatalf("approval span did not inherit trace ID")
	}
	apParent, ok := byID[ap.Parent.SpanID().String()]
	if !ok || apParent.Name != "gateway.tool_call" {
		t.Fatalf("expected hitl.approval_wait parent == gateway.tool_call, got %q", apParent.Name)
	}
	apAttrs := spanAttrs(ap)
	if apAttrs["opspi.approval_status"].AsString() != store.ApprovalApproved {
		t.Fatalf("expected approval_status=approved, got %v", apAttrs["opspi.approval_status"])
	}
	if !spanHasEvent(ap, "approval.requested") || !spanHasEvent(ap, "approval.approved") {
		t.Fatalf("expected approval.requested and approval.approved events, got %+v", ap.Events)
	}
}

func TestCancelIncidentRecordsCancelledSpans(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	provider, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName:  "opspi-cancel-otel",
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("init telemetry: %v", err)
	}
	defer func() { _ = provider.Shutdown(context.Background()) }()

	srv, _ := newTestServer(t, api.Config{})

	resp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents", "team-cancel", map[string]string{
		"alert_fingerprint": "otel:cancel_case",
		"alert_name":        "FalsePositive",
		"service":           "gateway",
	})
	var createRes struct {
		IncidentID string `json:"incident_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	resp.Body.Close()

	_ = waitForPendingApproval(t, srv.URL, "team-cancel", createRes.IncidentID)
	cResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/incidents/"+createRes.IncidentID+"/cancel", "team-cancel", map[string]string{
		"reason": "false positive",
	})
	cResp.Body.Close()

	inc := waitForTerminalIncident(t, srv.URL, "team-cancel", createRes.IncidentID)
	if inc.Status != store.StatusCancelled {
		t.Fatalf("expected cancelled, got %s", inc.Status)
	}

	var incRun, approval *tracetest.SpanStub
	spans := exp.GetSpans()
	for i := range spans {
		switch spans[i].Name {
		case "incident.run":
			cp := spans[i]
			incRun = &cp
		case "hitl.approval_wait":
			cp := spans[i]
			approval = &cp
		}
	}
	if incRun == nil || approval == nil {
		t.Fatalf("expected incident.run and hitl.approval_wait spans")
	}
	if !spanAttrs(*incRun)["opspi.cancelled"].AsBool() || incRun.Status.Code != codes.Error {
		t.Fatalf("expected cancelled=true and Error status on incident.run, got attrs=%+v status=%v", incRun.Attributes, incRun.Status)
	}
	if spanAttrs(*approval)["opspi.approval_status"].AsString() != store.ApprovalCancelled || !spanHasEvent(*approval, "approval.cancelled") {
		t.Fatalf("expected cancelled approval span and event, got attrs=%+v events=%+v", approval.Attributes, approval.Events)
	}
}
