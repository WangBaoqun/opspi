package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/middleware"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"github.com/opspi/opspi/lab/scenarios"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultLabBaseURL      = "http://127.0.0.1:8081"
	defaultLabOrderURL     = "http://127.0.0.1:8082"
	defaultLabInventoryURL = "http://127.0.0.1:8083"
	labProbeTimeout        = 1500 * time.Millisecond
	labCheckoutTimeout     = 4 * time.Second
	maxCheckoutBodyBytes   = 512
)

type Server struct {
	handler         http.Handler
	store           store.Store
	bus             eventbus.EventBus
	scheduler       *scheduler.Scheduler
	labBaseURL      string
	labOrderURL     string
	labInventoryURL string
}

type Config struct {
	APIKeys         map[string]string
	RateRPS         float64
	RateBurst       int
	LabBaseURL      string
	LabOrderURL     string
	LabInventoryURL string
	UIHandler       http.Handler
}

func NewServer(st store.Store, bus eventbus.EventBus, sched *scheduler.Scheduler, cfg Config) *Server {
	labBase := strings.TrimRight(strings.TrimSpace(cfg.LabBaseURL), "/")
	if labBase == "" {
		labBase = defaultLabBaseURL
	}
	labOrder := strings.TrimRight(strings.TrimSpace(cfg.LabOrderURL), "/")
	if labOrder == "" {
		labOrder = defaultLabOrderURL
	}
	labInventory := strings.TrimRight(strings.TrimSpace(cfg.LabInventoryURL), "/")
	if labInventory == "" {
		labInventory = defaultLabInventoryURL
	}

	s := &Server{
		store:           st,
		bus:             bus,
		scheduler:       sched,
		labBaseURL:      labBase,
		labOrderURL:     labOrder,
		labInventoryURL: labInventory,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /api/v1/incidents", s.handleListIncidents)
	mux.HandleFunc("POST /api/v1/incidents", s.handleCreateIncident)
	mux.HandleFunc("GET /api/v1/incidents/{id}", s.handleGetIncident)
	mux.HandleFunc("GET /api/v1/incidents/{id}/events", s.handleIncidentEventsSSE)
	mux.HandleFunc("GET /api/v1/incidents/{id}/tree", s.handleIncidentTree)
	mux.HandleFunc("GET /api/v1/incidents/{id}/artifacts/{artifact_id}", s.handleGetArtifact)
	mux.HandleFunc("POST /api/v1/incidents/{id}/cancel", s.handleCancelIncident)
	mux.HandleFunc("POST /api/v1/approvals/{id}/decision", s.handleApprovalDecision)
	mux.HandleFunc("GET /api/v1/lab/status", s.handleLabStatus)
	mux.HandleFunc("GET /api/v1/lab/scenarios", s.handleLabScenarios)
	mux.HandleFunc("POST /api/v1/lab/fault", s.handleLabFault)

	if cfg.UIHandler != nil {
		mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/api/") {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
				return
			}
			cfg.UIHandler.ServeHTTP(w, r)
		})
	} else {
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "console ui not mounted"})
		})
	}

	rl := middleware.NewTenantRateLimiter(cfg.RateRPS, cfg.RateBurst)
	s.handler = telemetry.HTTPMiddleware(middleware.TenantAuth(cfg.APIKeys)(rl.Middleware(mux)))
	return s
}

func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":    "ok",
		"component": "opspi-control-plane",
	})
}

type createIncidentReq struct {
	AlertFingerprint string `json:"alert_fingerprint"`
	AlertName        string `json:"alert_name"`
	Service          string `json:"service"`
	Severity         string `json:"severity"`
	Summary          string `json:"summary"`
	ForkJoin         *bool  `json:"fork_join,omitempty"`
	HarnessEnabled   *bool  `json:"harness_enabled,omitempty"`
}

func (s *Server) handleCreateIncident(w http.ResponseWriter, r *http.Request) {
	var req createIncidentReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload: " + err.Error()})
		return
	}

	tenantID := middleware.TenantFromContext(r.Context())
	span := trace.SpanFromContext(r.Context())
	span.SetAttributes(
		attribute.String("opspi.tenant_id", tenantID),
		attribute.String("opspi.service", req.Service),
		attribute.String("opspi.alert_name", req.AlertName),
	)
	if req.ForkJoin != nil {
		span.SetAttributes(attribute.Bool("opspi.fork_join_override", *req.ForkJoin))
	}
	if req.HarnessEnabled != nil {
		span.SetAttributes(attribute.Bool("opspi.harness_enabled_override", *req.HarnessEnabled))
	}
	inc, reused, err := s.scheduler.Submit(r.Context(), scheduler.SubmitRequest{
		TenantID:         tenantID,
		AlertFingerprint: req.AlertFingerprint,
		AlertName:        req.AlertName,
		Service:          req.Service,
		Severity:         req.Severity,
		Summary:          req.Summary,
		ForkJoin:         req.ForkJoin,
		HarnessEnabled:   req.HarnessEnabled,
	})
	if err != nil {
		telemetry.RecordError(span, err)
		if errors.Is(err, scheduler.ErrCapacityExceeded) {
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	span.SetAttributes(
		attribute.String("opspi.incident_id", inc.ID),
		attribute.Bool("opspi.deduplicated", reused),
	)

	writeJSON(w, http.StatusAccepted, map[string]any{
		"incident_id":  inc.ID,
		"status":       inc.Status,
		"phase":        inc.Phase,
		"deduplicated": reused,
		"events_url":   fmt.Sprintf("/api/v1/incidents/%s/events", inc.ID),
		"tree_url":     fmt.Sprintf("/api/v1/incidents/%s/tree", inc.ID),
	})
}

func (s *Server) handleGetIncident(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	id := r.PathValue("id")

	inc, err := s.store.GetIncident(r.Context(), tenantID, id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	approvals, err := s.store.ListApprovalsByIncident(r.Context(), tenantID, id)
	if err != nil {
		writeStoreError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"incident":  inc,
		"approvals": approvals,
	})
}

func (s *Server) handleIncidentEventsSSE(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	id := r.PathValue("id")

	if _, err := s.store.GetIncident(r.Context(), tenantID, id); err != nil {
		writeStoreError(w, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}

	lastEventID := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if lastEventID == "" {
		lastEventID = strings.TrimSpace(r.URL.Query().Get("last_event_id"))
	}

	ch, err := s.bus.Subscribe(r.Context(), id, lastEventID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher.Flush()

	for ev := range ch {
		b, _ := json.Marshal(ev)
		fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, b)
		flusher.Flush()
	}
}

func (s *Server) handleIncidentTree(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	id := r.PathValue("id")

	nodes, err := s.store.ListSessionNodes(r.Context(), tenantID, id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"incident_id": id,
		"count":       len(nodes),
		"nodes":       nodes,
	})
}

func (s *Server) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	incidentID := r.PathValue("id")
	artifactID := r.PathValue("artifact_id")

	artifact, err := s.store.GetArtifact(r.Context(), tenantID, incidentID, artifactID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"artifact": artifact,
	})
}

func (s *Server) handleCancelIncident(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	id := r.PathValue("id")
	trace.SpanFromContext(r.Context()).SetAttributes(
		attribute.String("opspi.tenant_id", tenantID),
		attribute.String("opspi.incident_id", id),
	)

	var body struct {
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	if err := s.scheduler.Cancel(r.Context(), tenantID, id, body.Reason); err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"incident_id": id,
		"status":      "cancelling",
	})
}

func (s *Server) handleApprovalDecision(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	approvalID := r.PathValue("id")

	var body struct {
		Decision string `json:"decision"` // approve | reject
		Reviewer string `json:"reviewer"`
		Reason   string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload: " + err.Error()})
		return
	}

	var targetStatus string
	switch strings.ToLower(strings.TrimSpace(body.Decision)) {
	case "approve", "approved":
		targetStatus = store.ApprovalApproved
	case "reject", "rejected":
		targetStatus = store.ApprovalRejected
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "decision must be 'approve' or 'reject'"})
		return
	}
	if body.Reviewer == "" {
		body.Reviewer = "oncall"
	}

	span := trace.SpanFromContext(r.Context())
	span.SetAttributes(
		attribute.String("opspi.tenant_id", tenantID),
		attribute.String("opspi.approval_id", approvalID),
		attribute.String("opspi.approval_decision", targetStatus),
	)

	updated, err := s.store.DecideApproval(r.Context(), tenantID, approvalID, targetStatus, body.Reviewer, body.Reason)
	if err != nil {
		telemetry.RecordError(span, err)
		writeStoreError(w, err)
		return
	}
	span.SetAttributes(attribute.String("opspi.incident_id", updated.IncidentID))

	if err := s.bus.PublishDecision(r.Context(), eventbus.ApprovalDecision{
		ApprovalID: updated.ID,
		IncidentID: updated.IncidentID,
		Status:     updated.Status,
		Reviewer:   updated.Reviewer,
		Reason:     updated.DecisionReason,
	}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "publish decision: " + err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"approval": updated,
	})
}

func (s *Server) handleListIncidents(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantFromContext(r.Context())
	limit := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit parameter"})
			return
		}
		limit = n
	}

	list, err := s.store.ListIncidents(r.Context(), tenantID, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if list == nil {
		list = []store.Incident{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":     len(list),
		"incidents": list,
	})
}

type labServiceTarget struct {
	name string
	url  string
}

func (s *Server) labServiceTargets() []labServiceTarget {
	return []labServiceTarget{
		{name: "gateway", url: s.labBaseURL},
		{name: "order", url: s.labOrderURL},
		{name: "inventory", url: s.labInventoryURL},
	}
}

func (s *Server) labServiceURL(service string) string {
	switch service {
	case "order":
		return s.labOrderURL
	case "inventory":
		return s.labInventoryURL
	default:
		return s.labBaseURL
	}
}

type labServiceStatus struct {
	Service      string  `json:"service"`
	Reachable    bool    `json:"reachable"`
	Status       string  `json:"status"`
	RequestCount int64   `json:"request_count"`
	ErrorCount   int64   `json:"error_count"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
	Error        string  `json:"error"`
}

func (s *Server) handleLabStatus(w http.ResponseWriter, r *http.Request) {
	targets := s.labServiceTargets()
	results := make([]labServiceStatus, len(targets))
	client := &http.Client{Timeout: labProbeTimeout}

	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t labServiceTarget) {
			defer wg.Done()
			results[idx] = probeLabService(r.Context(), client, t)
		}(i, tgt)
	}
	wg.Wait()

	labReachable := false
	for _, svc := range results {
		if svc.Reachable {
			labReachable = true
			break
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"lab_reachable": labReachable,
		"services":      results,
	})
}

func probeLabService(parentCtx context.Context, client *http.Client, target labServiceTarget) labServiceStatus {
	st := labServiceStatus{
		Service: target.name,
		Status:  "unreachable",
	}

	hCtx, hCancel := context.WithTimeout(parentCtx, labProbeTimeout)
	defer hCancel()
	hReq, err := http.NewRequestWithContext(hCtx, http.MethodGet, target.url+"/healthz", nil)
	if err != nil {
		st.Error = err.Error()
		return st
	}
	hResp, err := client.Do(hReq)
	if err != nil {
		st.Error = err.Error()
		return st
	}
	hBody, _ := io.ReadAll(io.LimitReader(hResp.Body, 4096))
	hResp.Body.Close()

	st.Reachable = true
	if hResp.StatusCode >= 400 {
		st.Status = fmt.Sprintf("http_%d", hResp.StatusCode)
		st.Error = strings.TrimSpace(string(hBody))
	} else {
		var hData struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal(hBody, &hData); err == nil && hData.Status != "" {
			st.Status = hData.Status
		} else {
			st.Status = "ok"
		}
	}

	mCtx, mCancel := context.WithTimeout(parentCtx, labProbeTimeout)
	defer mCancel()
	mReq, err := http.NewRequestWithContext(mCtx, http.MethodGet, target.url+"/debug/metrics", nil)
	if err != nil {
		if st.Error == "" {
			st.Error = err.Error()
		}
		return st
	}
	mResp, err := client.Do(mReq)
	if err != nil {
		if st.Error == "" {
			st.Error = err.Error()
		}
		return st
	}
	mBody, _ := io.ReadAll(io.LimitReader(mResp.Body, 16*1024))
	mResp.Body.Close()

	if mResp.StatusCode >= 400 {
		if st.Error == "" {
			st.Error = fmt.Sprintf("metrics returned %d: %s", mResp.StatusCode, strings.TrimSpace(string(mBody)))
		}
		return st
	}

	var mData struct {
		RequestCount int64   `json:"request_count"`
		ErrorCount   int64   `json:"error_count"`
		AvgLatencyMs float64 `json:"avg_latency_ms"`
	}
	if err := json.Unmarshal(mBody, &mData); err != nil {
		if st.Error == "" {
			st.Error = "invalid metrics json: " + err.Error()
		}
		return st
	}
	st.RequestCount = mData.RequestCount
	st.ErrorCount = mData.ErrorCount
	st.AvgLatencyMs = mData.AvgLatencyMs
	return st
}

type labFaultRequest struct {
	Fault           string `json:"fault"`
	TriggerCheckout bool   `json:"trigger_checkout"`
}

type labFaultResponse struct {
	OK                bool     `json:"ok"`
	LabReachable      bool     `json:"lab_reachable"`
	Fault             string   `json:"fault"`
	TargetService     string   `json:"target_service"`
	TargetServices    []string `json:"target_services,omitempty"`
	CheckoutTriggered bool     `json:"checkout_triggered"`
	CheckoutStatus    int      `json:"checkout_status"`
	CheckoutLatencyMs int64    `json:"checkout_latency_ms"`
	CheckoutBody      string   `json:"checkout_body"`
	Error             string   `json:"error"`
}

func (s *Server) handleLabScenarios(w http.ResponseWriter, _ *http.Request) {
	all := scenarios.List()
	writeJSON(w, http.StatusOK, map[string]any{
		"count":      len(all),
		"categories": scenarios.Categories(),
		"scenarios":  all,
	})
}

func resolveFaultTargets(fault string) (string, []string, bool) {
	if fault == "reset" {
		return "all", append([]string(nil), scenarios.AllServices...), true
	}
	sc, ok := scenarios.Lookup(fault)
	if !ok {
		return "", nil, false
	}
	return sc.TargetString(), sc.Targets, true
}

func (s *Server) postServiceFault(parentCtx context.Context, client *http.Client, tgt labServiceTarget, fault string) (reachable bool, err error) {
	payload, _ := json.Marshal(map[string]string{"fault": fault})
	fCtx, fCancel := context.WithTimeout(parentCtx, labProbeTimeout)
	defer fCancel()

	fReq, err := http.NewRequestWithContext(fCtx, http.MethodPost, tgt.url+"/debug/fault", bytes.NewReader(payload))
	if err != nil {
		return false, fmt.Errorf("%s: %w", tgt.name, err)
	}
	fReq.Header.Set("Content-Type", "application/json")
	fResp, err := client.Do(fReq)
	if err != nil {
		return false, fmt.Errorf("%s: %w", tgt.name, err)
	}
	b, _ := io.ReadAll(io.LimitReader(fResp.Body, 4096))
	fResp.Body.Close()

	if fResp.StatusCode >= 400 {
		return true, fmt.Errorf("%s: http %d: %s", tgt.name, fResp.StatusCode, strings.TrimSpace(string(b)))
	}
	return true, nil
}

func (s *Server) handleLabFault(w http.ResponseWriter, r *http.Request) {
	var req labFaultRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload: " + err.Error()})
		return
	}

	fault := strings.TrimSpace(strings.ToLower(req.Fault))
	targetLabel, targetNames, valid := resolveFaultTargets(fault)
	if !valid {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "unknown fault; must be one of " + strings.Join(scenarios.Names(), ", ") + ", reset",
		})
		return
	}

	allTargets := s.labServiceTargets()
	faultClient := &http.Client{Timeout: labProbeTimeout}

	respBody := labFaultResponse{
		OK:             true,
		Fault:          fault,
		TargetService:  targetLabel,
		TargetServices: targetNames,
	}

	var errs []string
	// Always reset all 3 services first so switching scenarios never leaves stale fault state.
	for _, tgt := range allTargets {
		reachable, err := s.postServiceFault(r.Context(), faultClient, tgt, "reset")
		if reachable {
			respBody.LabReachable = true
		}
		if err != nil {
			respBody.OK = false
			errs = append(errs, err.Error())
		}
	}

	if fault != "reset" {
		for _, svc := range targetNames {
			tgt := labServiceTarget{name: svc, url: s.labServiceURL(svc)}
			reachable, err := s.postServiceFault(r.Context(), faultClient, tgt, fault)
			if reachable {
				respBody.LabReachable = true
			}
			if err != nil {
				respBody.OK = false
				errs = append(errs, err.Error())
			}
		}
	}

	if req.TriggerCheckout {
		respBody.CheckoutTriggered = true
		cClient := &http.Client{Timeout: labCheckoutTimeout}
		cCtx, cCancel := context.WithTimeout(r.Context(), labCheckoutTimeout)
		cReq, err := http.NewRequestWithContext(cCtx, http.MethodGet, s.labBaseURL+"/api/checkout", nil)
		start := time.Now()
		if err != nil {
			respBody.OK = false
			errs = append(errs, "checkout: "+err.Error())
		} else {
			cResp, err := cClient.Do(cReq)
			respBody.CheckoutLatencyMs = time.Since(start).Milliseconds()
			if err != nil {
				respBody.OK = false
				errs = append(errs, "checkout: "+err.Error())
			} else {
				raw, _ := io.ReadAll(io.LimitReader(cResp.Body, 4096))
				cResp.Body.Close()
				respBody.LabReachable = true
				respBody.CheckoutStatus = cResp.StatusCode
				redacted := gateway.RedactSecrets(strings.TrimSpace(string(raw)))
				if len(redacted) > maxCheckoutBodyBytes {
					redacted = redacted[:maxCheckoutBodyBytes] + "..."
				}
				respBody.CheckoutBody = redacted
			}
		}
		cCancel()
	}

	if len(errs) > 0 {
		respBody.Error = strings.Join(errs, "; ")
	}
	writeJSON(w, http.StatusOK, respBody)
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	case errors.Is(err, store.ErrForbidden):
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
	case errors.Is(err, store.ErrAlreadyDecided):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
