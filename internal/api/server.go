package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/middleware"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/store"
)

type Server struct {
	handler   http.Handler
	store     store.Store
	bus       eventbus.EventBus
	scheduler *scheduler.Scheduler
}

type Config struct {
	APIKeys   map[string]string
	RateRPS   float64
	RateBurst int
}

func NewServer(st store.Store, bus eventbus.EventBus, sched *scheduler.Scheduler, cfg Config) *Server {
	s := &Server{
		store:     st,
		bus:       bus,
		scheduler: sched,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /api/v1/incidents", s.handleCreateIncident)
	mux.HandleFunc("GET /api/v1/incidents/{id}", s.handleGetIncident)
	mux.HandleFunc("GET /api/v1/incidents/{id}/events", s.handleIncidentEventsSSE)
	mux.HandleFunc("GET /api/v1/incidents/{id}/tree", s.handleIncidentTree)
	mux.HandleFunc("GET /api/v1/incidents/{id}/artifacts/{artifact_id}", s.handleGetArtifact)
	mux.HandleFunc("POST /api/v1/incidents/{id}/cancel", s.handleCancelIncident)
	mux.HandleFunc("POST /api/v1/approvals/{id}/decision", s.handleApprovalDecision)

	rl := middleware.NewTenantRateLimiter(cfg.RateRPS, cfg.RateBurst)
	s.handler = middleware.TenantAuth(cfg.APIKeys)(rl.Middleware(mux))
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
}

func (s *Server) handleCreateIncident(w http.ResponseWriter, r *http.Request) {
	var req createIncidentReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload: " + err.Error()})
		return
	}

	tenantID := middleware.TenantFromContext(r.Context())
	inc, reused, err := s.scheduler.Submit(r.Context(), scheduler.SubmitRequest{
		TenantID:         tenantID,
		AlertFingerprint: req.AlertFingerprint,
		AlertName:        req.AlertName,
		Service:          req.Service,
		Severity:         req.Severity,
		Summary:          req.Summary,
	})
	if err != nil {
		if errors.Is(err, scheduler.ErrCapacityExceeded) {
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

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

	updated, err := s.store.DecideApproval(r.Context(), tenantID, approvalID, targetStatus, body.Reviewer, body.Reason)
	if err != nil {
		writeStoreError(w, err)
		return
	}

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
