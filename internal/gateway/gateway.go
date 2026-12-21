package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var (
	ErrApprovalRequired = errors.New("high-risk write tool requires human approval")
	ErrApprovalExpired  = errors.New("human approval timed out")
	ErrBackpressure     = errors.New("tool concurrency limit reached; use smaller batches")

	secretPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)(bearer\s+)[a-z0-9\-._~+/]+=*`),
		regexp.MustCompile(`(?i)(api[_-]?key|password|passwd|secret|token)\s*[:=]\s*["']?[^\s"',}]+["']?`),
	}
)

// ToolExecutor executes controlled domain tools on behalf of the untrusted Pi Sidecar.
type ToolExecutor interface {
	Execute(ctx context.Context, incidentID, toolCallID, toolName, risk string, args json.RawMessage) (any, error)
}

// Gateway enforces credential isolation, concurrency backpressure, risk policy,
// human-in-the-loop approval suspension, automatic artifact offloading, and PII/secret redaction.
type Gateway struct {
	labBaseURL      string
	labOrderURL     string
	labInventoryURL string
	httpClient      *http.Client
	sem             chan struct{}
	store           store.Store
	bus             eventbus.EventBus
	approvalTimeout time.Duration
	maxInlineBytes  int
}

type Option func(*Gateway)

func WithApprovalBackend(st store.Store, bus eventbus.EventBus, timeout time.Duration) Option {
	return func(g *Gateway) {
		g.store = st
		g.bus = bus
		if timeout > 0 {
			g.approvalTimeout = timeout
		}
	}
}

func WithMaxInlineBytes(n int) Option {
	return func(g *Gateway) {
		if n > 0 {
			g.maxInlineBytes = n
		}
	}
}

func WithServiceURLs(orderURL, inventoryURL string) Option {
	return func(g *Gateway) {
		if u := strings.TrimRight(strings.TrimSpace(orderURL), "/"); u != "" {
			g.labOrderURL = u
		}
		if u := strings.TrimRight(strings.TrimSpace(inventoryURL), "/"); u != "" {
			g.labInventoryURL = u
		}
	}
}

func New(labBaseURL string, maxConcurrent int, opts ...Option) *Gateway {
	if maxConcurrent <= 0 {
		maxConcurrent = 4
	}
	g := &Gateway{
		labBaseURL:      strings.TrimRight(labBaseURL, "/"),
		httpClient:      &http.Client{Timeout: 5 * time.Second},
		sem:             make(chan struct{}, maxConcurrent),
		approvalTimeout: 5 * time.Minute,
		maxInlineBytes:  2048,
	}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

func RedactSecrets(input string) string {
	out := input
	for _, re := range secretPatterns {
		out = re.ReplaceAllString(out, "[REDACTED]")
	}
	return out
}

func (g *Gateway) Execute(ctx context.Context, incidentID, toolCallID, toolName, risk string, args json.RawMessage) (any, error) {
	effectiveRisk := risk
	if effectiveRisk == "write_high_risk" || isWriteTool(toolName) {
		effectiveRisk = "write_high_risk"
	} else if effectiveRisk == "" {
		effectiveRisk = "read_only"
	}

	ctx, span := telemetry.Tracer().Start(ctx, "gateway.tool_call",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", incidentID),
			attribute.String("opspi.tool_call_id", toolCallID),
			attribute.String("opspi.tool_name", toolName),
			attribute.String("opspi.risk_level", effectiveRisk),
			attribute.Bool("opspi.offloaded", false),
		),
	)
	defer span.End()

	// 1. Risk gate & human-in-the-loop approval state machine.
	if effectiveRisk == "write_high_risk" {
		res, err := g.handleHighRiskTool(ctx, incidentID, toolCallID, toolName, args)
		telemetry.RecordError(span, err)
		return res, err
	}

	// 2. Concurrency backpressure (similar to Lexora's maxPendingToolCalls).
	select {
	case g.sem <- struct{}{}:
		defer func() { <-g.sem }()
	default:
		span.SetAttributes(attribute.Bool("opspi.backpressured", true))
		telemetry.RecordError(span, ErrBackpressure)
		return nil, ErrBackpressure
	}

	// 3. Dispatch read-only AIOps tools.
	var (
		res any
		err error
	)
	switch toolName {
	case "query_metrics":
		res, err = g.fetchLabEndpoint(ctx, "/debug/metrics", args)
	case "query_logs":
		res, err = g.fetchLabEndpoint(ctx, "/debug/logs", args)
	case "check_service_health":
		res, err = g.fetchLabEndpoint(ctx, "/healthz", args)
	case "git_recent_commits":
		res, err = g.gitRecentCommits(ctx, args)
	case "read_artifact":
		res, err = g.readArtifact(ctx, incidentID, args)
		telemetry.RecordError(span, err)
		return res, err
	default:
		err = fmt.Errorf("unknown tool: %s", toolName)
		telemetry.RecordError(span, err)
		return nil, err
	}
	if err != nil {
		telemetry.RecordError(span, err)
		return nil, err
	}

	// 4. Redact secrets before returning tool output to LLM context.
	raw, _ := json.Marshal(res)
	redacted := RedactSecrets(string(raw))

	// 5. Automatic artifact offloading when payload exceeds maxInlineBytes.
	if g.store != nil && g.maxInlineBytes > 0 && len(redacted) > g.maxInlineBytes {
		return g.offloadPayload(ctx, incidentID, toolCallID, toolName, redacted)
	}

	var clean any
	if err := json.Unmarshal([]byte(redacted), &clean); err != nil {
		return redacted, nil
	}
	return clean, nil
}

func (g *Gateway) offloadPayload(ctx context.Context, incidentID, toolCallID, toolName, redacted string) (any, error) {
	highlights := extractAnomalyHighlights(redacted, 6)
	previewLen := 400
	if len(redacted) < previewLen {
		previewLen = len(redacted)
	}
	summary := fmt.Sprintf("tool=%s bytes=%d anomalies=%d preview=%s", toolName, len(redacted), len(highlights), redacted[:previewLen])

	saved, err := g.store.SaveArtifact(ctx, store.ToolArtifact{
		IncidentID:  incidentID,
		ToolCallID:  toolCallID,
		SummaryText: summary,
	}, redacted)
	if err != nil {
		// Fall back to returning truncated inline content if artifact persistence fails.
		return map[string]any{"truncated": true, "preview": redacted[:previewLen]}, nil
	}

	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attribute.Bool("opspi.offloaded", true),
		attribute.String("opspi.artifact_id", saved.ID),
		attribute.Int("opspi.artifact_bytes", saved.ByteSize),
	)
	span.AddEvent("artifact.offloaded", trace.WithAttributes(
		attribute.String("opspi.artifact_id", saved.ID),
		attribute.Int("opspi.artifact_bytes", saved.ByteSize),
	))

	return map[string]any{
		"offloaded":          true,
		"artifact_id":        saved.ID,
		"tool":               toolName,
		"original_bytes":     saved.ByteSize,
		"anomaly_highlights": highlights,
		"preview":            redacted[:previewLen],
		"hint":               fmt.Sprintf("Output exceeded %d bytes and was offloaded. Call read_artifact(artifact_id=%q, offset, limit) to inspect details.", g.maxInlineBytes, saved.ID),
	}, nil
}

func (g *Gateway) readArtifact(ctx context.Context, incidentID string, args json.RawMessage) (any, error) {
	if g.store == nil {
		return nil, errors.New("artifact store not configured")
	}
	var p struct {
		ArtifactID string `json:"artifact_id"`
		Offset     int    `json:"offset"`
		Limit      int    `json:"limit"`
	}
	if err := json.Unmarshal(args, &p); err != nil || p.ArtifactID == "" {
		return nil, errors.New("artifact_id is required")
	}
	if p.Offset < 0 {
		p.Offset = 0
	}
	if p.Limit <= 0 || p.Limit > 4096 {
		p.Limit = 1024
	}

	a, err := g.store.GetArtifact(ctx, "", incidentID, p.ArtifactID)
	if err != nil {
		return nil, err
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("opspi.artifact_id", a.ID))
	total := len(a.RawContent)
	if p.Offset > total {
		p.Offset = total
	}
	end := p.Offset + p.Limit
	if end > total {
		end = total
	}
	return map[string]any{
		"artifact_id": a.ID,
		"offset":      p.Offset,
		"limit":       p.Limit,
		"total_bytes": total,
		"has_more":    end < total,
		"chunk":       a.RawContent[p.Offset:end],
	}, nil
}

func extractAnomalyHighlights(raw string, maxLines int) []string {
	var out []string
	// Split across common JSON string boundaries or newlines to surface anomaly snippets.
	segments := strings.FieldsFunc(raw, func(r rune) bool { return r == '\n' || r == '"' })
	for _, seg := range segments {
		s := strings.TrimSpace(seg)
		if len(s) < 12 {
			continue
		}
		upper := strings.ToUpper(s)
		if strings.Contains(upper, "ERROR") ||
			strings.Contains(upper, "WARN") ||
			strings.Contains(upper, "SLOW_SQL") ||
			strings.Contains(upper, "PANIC") ||
			strings.Contains(upper, "TIMEOUT") ||
			strings.Contains(upper, "EXHAUSTED") {
			if len(s) > 220 {
				s = s[:220] + "..."
			}
			out = append(out, s)
			if len(out) >= maxLines {
				break
			}
		}
	}
	return out
}

func (g *Gateway) handleHighRiskTool(ctx context.Context, incidentID, toolCallID, toolName string, args json.RawMessage) (any, error) {
	toolSpan := trace.SpanFromContext(ctx)
	// If no approval backend is configured (e.g. Week 1 lightweight unit test), block immediately.
	if g.store == nil || g.bus == nil {
		toolSpan.AddEvent("approval.blocked_no_backend")
		return map[string]any{
			"status":  "waiting_approval",
			"message": fmt.Sprintf("Tool %q is marked write_high_risk and blocked pending human approval.", toolName),
		}, ErrApprovalRequired
	}

	inc, err := g.store.GetIncident(ctx, "", incidentID)
	if err != nil {
		return nil, fmt.Errorf("load incident for approval: %w", err)
	}
	toolSpan.SetAttributes(attribute.String("opspi.tenant_id", inc.TenantID))

	approval, err := g.store.CreateApproval(ctx, store.ToolApproval{
		IncidentID: incidentID,
		TenantID:   inc.TenantID,
		ToolCallID: toolCallID,
		ToolName:   toolName,
		ArgsJSON:   args,
		RiskLevel:  "write_high_risk",
		Status:     store.ApprovalPending,
	})
	if err != nil {
		return nil, fmt.Errorf("create approval: %w", err)
	}

	_ = g.store.UpdateIncidentState(ctx, incidentID, store.StatusWaitingApproval, "remediate", nil, nil, "")
	payload, _ := json.Marshal(approval)
	_, _ = g.bus.Publish(ctx, incidentID, eventbus.StreamEvent{
		Type:    "approval_required",
		Phase:   "remediate",
		Delta:   fmt.Sprintf("高危写操作 %s 需要人工审批 (approval_id=%s)", toolName, approval.ID),
		Payload: payload,
	})

	_, approvalSpan := telemetry.Tracer().Start(ctx, "hitl.approval_wait",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", incidentID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.approval_id", approval.ID),
			attribute.String("opspi.tool_call_id", toolCallID),
			attribute.String("opspi.tool_name", toolName),
			attribute.String("opspi.risk_level", "write_high_risk"),
		),
	)
	approvalSpan.AddEvent("approval.requested", trace.WithAttributes(
		attribute.String("opspi.approval_id", approval.ID),
		attribute.String("opspi.tool_name", toolName),
	))

	waitCtx, cancel := context.WithTimeout(ctx, g.approvalTimeout)
	defer cancel()

	decision, err := g.bus.WaitDecision(waitCtx, approval.ID)
	if err != nil {
		if ctx.Err() != nil {
			approvalSpan.SetAttributes(attribute.String("opspi.approval_status", store.ApprovalCancelled))
			approvalSpan.AddEvent("approval.cancelled", trace.WithAttributes(
				attribute.String("opspi.reason", "incident cancelled"),
			))
			telemetry.RecordError(approvalSpan, ctx.Err())
			approvalSpan.End()
			_, _ = g.store.DecideApproval(context.Background(), "", approval.ID, store.ApprovalCancelled, "system", "incident cancelled")
			return nil, ctx.Err()
		}
		approvalSpan.SetAttributes(attribute.String("opspi.approval_status", store.ApprovalExpired))
		approvalSpan.AddEvent("approval.expired", trace.WithAttributes(
			attribute.String("opspi.reason", "approval timeout"),
		))
		telemetry.RecordError(approvalSpan, ErrApprovalExpired)
		approvalSpan.End()
		_, _ = g.store.DecideApproval(context.Background(), "", approval.ID, store.ApprovalExpired, "system", "approval timeout")
		_ = g.store.UpdateIncidentState(context.Background(), incidentID, store.StatusRunning, "", nil, nil, "")
		return map[string]any{
			"status":      "approval_expired",
			"approval_id": approval.ID,
			"message":     "Approval timed out; do not execute remediation without confirmation.",
		}, ErrApprovalExpired
	}

	switch decision.Status {
	case store.ApprovalCancelled:
		approvalSpan.SetAttributes(attribute.String("opspi.approval_status", store.ApprovalCancelled))
		approvalSpan.AddEvent("approval.cancelled", trace.WithAttributes(
			attribute.String("opspi.reason", decision.Reason),
		))
		telemetry.RecordError(approvalSpan, context.Canceled)
		approvalSpan.End()
		return nil, context.Canceled

	case store.ApprovalRejected:
		approvalSpan.SetAttributes(attribute.String("opspi.approval_status", store.ApprovalRejected))
		approvalSpan.AddEvent("approval.rejected", trace.WithAttributes(
			attribute.String("opspi.reviewer", decision.Reviewer),
			attribute.String("opspi.reason", decision.Reason),
		))
		approvalSpan.End()
		_ = g.store.UpdateIncidentState(ctx, incidentID, store.StatusRunning, "", nil, nil, "")
		return map[string]any{
			"status":      "rejected_by_human",
			"approval_id": approval.ID,
			"reviewer":    decision.Reviewer,
			"reason":      decision.Reason,
			"instruction": "Human rejected this write action. Propose a safer or alternative remediation plan.",
		}, nil

	case store.ApprovalApproved:
		approvalSpan.SetAttributes(attribute.String("opspi.approval_status", store.ApprovalApproved))
		approvalSpan.AddEvent("approval.approved", trace.WithAttributes(
			attribute.String("opspi.reviewer", decision.Reviewer),
			attribute.String("opspi.reason", decision.Reason),
		))
		approvalSpan.End()
		_ = g.store.UpdateIncidentState(ctx, incidentID, store.StatusRunning, "", nil, nil, "")
		return g.executeApprovedWriteTool(ctx, approval.ID, toolName, args)

	default:
		unexpectedErr := fmt.Errorf("unexpected approval status: %s", decision.Status)
		telemetry.RecordError(approvalSpan, unexpectedErr)
		approvalSpan.End()
		return nil, unexpectedErr
	}
}

func (g *Gateway) executeApprovedWriteTool(ctx context.Context, approvalID, toolName string, args json.RawMessage) (any, error) {
	// For k8s_rollback / k8s_restart, trigger real fault reset on the local microservice lab!
	var parsed struct {
		Deployment string `json:"deployment"`
		Service    string `json:"service"`
		Revision   int    `json:"revision"`
	}
	_ = json.Unmarshal(args, &parsed)
	targetSvc := parsed.Deployment
	if targetSvc == "" {
		targetSvc = parsed.Service
	}

	targetURL := g.serviceBaseURL(targetSvc) + "/debug/fault"
	body, _ := json.Marshal(map[string]string{"fault": "reset"})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := g.httpClient.Do(req)
	labHealed := false
	labResp := ""
	if err == nil {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		labResp = string(b)
		labHealed = resp.StatusCode < 300
	} else {
		labResp = err.Error()
	}

	return map[string]any{
		"status":      "executed",
		"approval_id": approvalID,
		"tool":        toolName,
		"target":      targetSvc,
		"revision":    parsed.Revision,
		"lab_healed":  labHealed,
		"lab_detail":  labResp,
	}, nil
}

func isWriteTool(name string) bool {
	return strings.HasPrefix(name, "k8s_rollback") ||
		strings.HasPrefix(name, "k8s_restart") ||
		strings.HasPrefix(name, "db_exec")
}

func (g *Gateway) serviceBaseURL(service string) string {
	switch service {
	case "order":
		if g.labOrderURL != "" {
			return g.labOrderURL
		}
		return "http://127.0.0.1:8082"
	case "inventory":
		if g.labInventoryURL != "" {
			return g.labInventoryURL
		}
		return "http://127.0.0.1:8083"
	default:
		if g.labBaseURL != "" {
			return g.labBaseURL
		}
		return "http://127.0.0.1:8081"
	}
}

func (g *Gateway) fetchLabEndpoint(ctx context.Context, path string, args json.RawMessage) (any, error) {
	var parsed struct {
		Service string `json:"service"`
	}
	_ = json.Unmarshal(args, &parsed)

	base := g.serviceBaseURL(parsed.Service)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return map[string]any{
			"service":   parsed.Service,
			"endpoint":  base + path,
			"reachable": false,
			"error":     err.Error(),
		}, nil
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	var decoded any
	if err := json.Unmarshal(body, &decoded); err != nil {
		return map[string]any{
			"service":     parsed.Service,
			"status_code": resp.StatusCode,
			"raw":         string(body),
		}, nil
	}
	return map[string]any{
		"service":     parsed.Service,
		"status_code": resp.StatusCode,
		"data":        decoded,
	}, nil
}

type DeployEntry struct {
	Commit     string `json:"commit"`
	Service    string `json:"service"`
	Revision   int    `json:"revision"`
	Author     string `json:"author"`
	DeployedAt string `json:"deployed_at"`
	Message    string `json:"message"`
}

func (g *Gateway) gitRecentCommits(_ context.Context, args json.RawMessage) (any, error) {
	var parsed struct {
		Service string `json:"service"`
	}
	if len(args) > 0 {
		_ = json.Unmarshal(args, &parsed)
	}
	svcFilter := strings.TrimSpace(strings.ToLower(parsed.Service))

	now := time.Now().UTC()
	coreDeploys := []DeployEntry{
		{
			Commit:     "f8c2a19",
			Service:    "gateway",
			Revision:   18,
			Author:     "eng-mchen",
			DeployedAt: now.Add(-12 * time.Minute).Format(time.RFC3339),
			Message:    "chore(gateway): bump structured access-log sampling rate from 10% to 20%",
		},
		{
			Commit:     "a1b2c3d",
			Service:    "order",
			Revision:   13,
			Author:     "eng-ylin",
			DeployedAt: now.Add(-18 * time.Minute).Format(time.RFC3339),
			Message:    "refactor(order): drop legacy composite index idx_user_status during schema cleanup",
		},
		{
			Commit:     "9d4e710",
			Service:    "inventory",
			Revision:   9,
			Author:     "eng-srao",
			DeployedAt: now.Add(-25 * time.Minute).Format(time.RFC3339),
			Message:    "feat(inventory): add prometheus latency buckets for stock cache client",
		},
		{
			Commit:     "4c1b8e2",
			Service:    "gateway",
			Revision:   17,
			Author:     "eng-jwang",
			DeployedAt: now.Add(-42 * time.Minute).Format(time.RFC3339),
			Message:    "config(gateway): tighten upstream HTTP client timeout and retry backoff defaults",
		},
		{
			Commit:     "7e3a5f6",
			Service:    "order",
			Revision:   12,
			Author:     "eng-ylin",
			DeployedAt: now.Add(-70 * time.Minute).Format(time.RFC3339),
			Message:    "fix(order): handle empty promo discount payload during checkout serialization",
		},
		{
			Commit:     "b29c0d4",
			Service:    "inventory",
			Revision:   8,
			Author:     "eng-kpatel",
			DeployedAt: now.Add(-95 * time.Minute).Format(time.RFC3339),
			Message:    "chore(inventory): adjust redis client idle eviction and socket read timeout",
		},
		{
			Commit:     "3a7f6c1",
			Service:    "order",
			Revision:   11,
			Author:     "eng-mchen",
			DeployedAt: now.Add(-140 * time.Minute).Format(time.RFC3339),
			Message:    "chore(order): resize postgres pool limits and refresh connection wait metrics",
		},
		{
			Commit:     "6d0e2b8",
			Service:    "gateway",
			Revision:   16,
			Author:     "eng-jwang",
			DeployedAt: now.Add(-4 * time.Hour).Format(time.RFC3339),
			Message:    "docs(gateway): clarify OpenAPI error schema for checkout endpoint",
		},
	}

	if svcFilter == "" {
		return map[string]any{
			"available":      true,
			"source":         "lab_deploy_history",
			"recent_deploys": coreDeploys,
		}, nil
	}

	extraByService := map[string][]DeployEntry{
		"gateway": {
			{
				Commit:     "c5e81d3",
				Service:    "gateway",
				Revision:   15,
				Author:     "eng-jwang",
				DeployedAt: now.Add(-3 * time.Hour).Format(time.RFC3339),
				Message:    "feat(gateway): add consul dynamic route override watcher for checkout",
			},
			{
				Commit:     "8b2f4a1",
				Service:    "gateway",
				Revision:   14,
				Author:     "eng-mchen",
				DeployedAt: now.Add(-5 * time.Hour).Format(time.RFC3339),
				Message:    "perf(gateway): enable gzip level 9 compression on checkout responses",
			},
			{
				Commit:     "2e9a7c6",
				Service:    "gateway",
				Revision:   13,
				Author:     "eng-srao",
				DeployedAt: now.Add(-9 * time.Hour).Format(time.RFC3339),
				Message:    "chore(gateway): update coredns resolver ndots and retry settings",
			},
		},
		"order": {
			{
				Commit:     "d4f19b0",
				Service:    "order",
				Revision:   10,
				Author:     "eng-ylin",
				DeployedAt: now.Add(-3 * time.Hour).Format(time.RFC3339),
				Message:    "feat(order): add invoice pdf exporter batch hook on checkout completion",
			},
			{
				Commit:     "5a6c8e2",
				Service:    "order",
				Revision:   9,
				Author:     "eng-kpatel",
				DeployedAt: now.Add(-6 * time.Hour).Format(time.RFC3339),
				Message:    "chore(order): enable 3x synchronous retry loop for inventory RPC",
			},
			{
				Commit:     "1f7d3a9",
				Service:    "order",
				Revision:   8,
				Author:     "eng-ylin",
				DeployedAt: now.Add(-10 * time.Hour).Format(time.RFC3339),
				Message:    "feat(order): wrap pricing discount_ratio calculation in float64 helper",
			},
		},
		"inventory": {
			{
				Commit:     "e7c42f1",
				Service:    "inventory",
				Revision:   7,
				Author:     "eng-kpatel",
				DeployedAt: now.Add(-3 * time.Hour).Format(time.RFC3339),
				Message:    "refactor(inventory): reorder reserve_batch transaction lock acquisition",
			},
			{
				Commit:     "0a8b5d3",
				Service:    "inventory",
				Revision:   6,
				Author:     "eng-srao",
				DeployedAt: now.Add(-5 * time.Hour).Format(time.RFC3339),
				Message:    "chore(inventory): migrate stock cache to redis sentinel read replica topology",
			},
			{
				Commit:     "6c3e9a4",
				Service:    "inventory",
				Revision:   5,
				Author:     "eng-mchen",
				DeployedAt: now.Add(-8 * time.Hour).Format(time.RFC3339),
				Message:    "perf(inventory): switch stock_ledger reserve check to full batch scan",
			},
			{
				Commit:     "4d2a1b7",
				Service:    "inventory",
				Revision:   4,
				Author:     "eng-kpatel",
				DeployedAt: now.Add(-12 * time.Hour).Format(time.RFC3339),
				Message:    "feat(inventory): enable audit sink synchronous flush before stock ack",
			},
		},
	}

	var filtered []DeployEntry
	for _, d := range coreDeploys {
		if d.Service == svcFilter {
			filtered = append(filtered, d)
		}
	}
	filtered = append(filtered, extraByService[svcFilter]...)
	if filtered == nil {
		filtered = []DeployEntry{}
	}

	return map[string]any{
		"available":      true,
		"source":         "lab_deploy_history",
		"service":        svcFilter,
		"recent_deploys": filtered,
	}, nil
}
