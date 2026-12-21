package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/lab/scenarios"
)

const (
	ModeBaseline = "baseline"
	ModeOpsPi    = "opspi"
	ModeAB       = "ab"

	ApprovalAutoApprove = "auto-approve"
	ApprovalAutoReject  = "auto-reject"
)

// RunnerConfig controls the automated A/B evaluation runner.
type RunnerConfig struct {
	Mode            string
	SidecarMode     string
	SidecarScript   string
	ServerURL       string // optional external OpsPi control plane URL; starts embedded server when empty
	TenantID        string
	APIKey          string
	LabGatewayURL   string
	LabOrderURL     string
	LabInventoryURL string
	MaxInlineBytes  int
	ApprovalPolicy  string
	CaseFilter      string
	Limit           int
	Concurrency     int
	CaseTimeout     time.Duration
	Logger          io.Writer
}

func (c *RunnerConfig) normalize() error {
	c.Mode = strings.ToLower(strings.TrimSpace(c.Mode))
	if c.Mode == "" {
		c.Mode = ModeAB
	}
	switch c.Mode {
	case ModeBaseline, ModeOpsPi, ModeAB:
	default:
		return fmt.Errorf("invalid mode %q; must be baseline, opspi, or ab", c.Mode)
	}
	c.SidecarMode = strings.ToLower(strings.TrimSpace(c.SidecarMode))
	if c.SidecarMode == "" {
		c.SidecarMode = "pi-scripted"
	}
	if c.SidecarScript == "" {
		c.SidecarScript = "sidecar-pi/src/rpc-bridge.mjs"
	}
	if c.TenantID == "" {
		c.TenantID = "eval-runner"
	}
	if c.LabGatewayURL == "" {
		c.LabGatewayURL = "http://127.0.0.1:8081"
	}
	if c.LabOrderURL == "" {
		c.LabOrderURL = "http://127.0.0.1:8082"
	}
	if c.LabInventoryURL == "" {
		c.LabInventoryURL = "http://127.0.0.1:8083"
	}
	if c.MaxInlineBytes <= 0 {
		c.MaxInlineBytes = 2048
	}
	c.ApprovalPolicy = strings.ToLower(strings.TrimSpace(c.ApprovalPolicy))
	if c.ApprovalPolicy == "" {
		c.ApprovalPolicy = ApprovalAutoApprove
	}
	switch c.ApprovalPolicy {
	case ApprovalAutoApprove, ApprovalAutoReject:
	default:
		return fmt.Errorf("invalid approval policy %q; must be auto-approve or auto-reject", c.ApprovalPolicy)
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.CaseTimeout <= 0 {
		if c.SidecarMode == "pi" {
			c.CaseTimeout = 120 * time.Second
		} else {
			c.CaseTimeout = 45 * time.Second
		}
	}
	return nil
}

// Runner executes benchmark cases against either an embedded control plane or an external URL.
type Runner struct {
	cfg        RunnerConfig
	httpClient *http.Client
	labMu      sync.Mutex
}

// NewRunner creates an automated evaluation runner.
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	return &Runner{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

func (r *Runner) logf(format string, args ...any) {
	if r.cfg.Logger != nil {
		_, _ = fmt.Fprintf(r.cfg.Logger, format+"\n", args...)
	}
}

func (r *Runner) labServiceURL(svc string) string {
	switch svc {
	case "order":
		return strings.TrimRight(r.cfg.LabOrderURL, "/")
	case "inventory":
		return strings.TrimRight(r.cfg.LabInventoryURL, "/")
	default:
		return strings.TrimRight(r.cfg.LabGatewayURL, "/")
	}
}

// Run executes the selected evaluation mode and returns the complete structured EvalReport.
func (r *Runner) Run(ctx context.Context) (EvalReport, error) {
	allCases, err := BuildDataset()
	if err != nil {
		return EvalReport{}, err
	}
	cases, err := FilterCases(allCases, r.cfg.CaseFilter, r.cfg.Limit)
	if err != nil {
		return EvalReport{}, err
	}
	if len(cases) == 0 {
		return EvalReport{}, fmt.Errorf("no evaluation cases matched filter %q", r.cfg.CaseFilter)
	}

	serverURL := strings.TrimRight(strings.TrimSpace(r.cfg.ServerURL), "/")
	if serverURL == "" {
		srv, cleanup := r.startEmbeddedServer()
		defer cleanup()
		serverURL = srv.URL
		r.logf("[eval] started embedded control plane at %s (sidecar=%s)", serverURL, r.cfg.SidecarMode)
	} else {
		r.logf("[eval] targeting external control plane at %s", serverURL)
	}

	var groups []string
	switch r.cfg.Mode {
	case ModeBaseline:
		groups = []string{GroupBaseline}
	case ModeOpsPi:
		groups = []string{GroupOpsPi}
	case ModeAB:
		groups = []string{GroupBaseline, GroupOpsPi}
	}

	noiseSet := make(map[string]bool, len(cases))
	caseIDs := make([]string, 0, len(cases))
	for _, ec := range cases {
		caseIDs = append(caseIDs, ec.ID)
		if ec.ExpectNoise {
			noiseSet[ec.ID] = true
		}
	}

	if r.cfg.Concurrency > 1 {
		r.logf("[eval] note: shared lab fault injection is serialized safely across cases even with concurrency=%d", r.cfg.Concurrency)
	}

	report := EvalReport{
		GeneratedAt:    time.Now().UTC().Format(time.RFC3339),
		Mode:           r.cfg.Mode,
		SidecarMode:    r.cfg.SidecarMode,
		ApprovalPolicy: r.cfg.ApprovalPolicy,
		CaseCount:      len(cases),
		CaseIDs:        caseIDs,
	}

	for _, group := range groups {
		r.logf("[eval] running group=%s (%d cases)", group, len(cases))
		scores := make([]CaseScore, 0, len(cases))
		for i, ec := range cases {
			if err := ctx.Err(); err != nil {
				return report, err
			}
			r.logf("[eval] [%s %d/%d] case=%s (%s)", group, i+1, len(cases), ec.ID, ec.Category)
			outcome := r.runSingleCase(ctx, serverURL, group, ec)
			sc := ScoreCase(ec, outcome)
			scores = append(scores, sc)
			r.logf("[eval]   -> status=%s suspected=%s hit=%v untraced=%v tokens=%d mttr=%dms guards=%d",
				sc.Status, nonEmpty(sc.SuspectedService, "-"), sc.RootCauseHit, sc.Untraced,
				sc.TotalTokens, sc.DurationMS, sc.HarnessGuardCount)
		}
		summary := AggregateGroup(group, scores, noiseSet)
		if group == GroupBaseline {
			cp := summary
			report.Baseline = &cp
		} else {
			cp := summary
			report.OpsPi = &cp
		}
		report.Results = append(report.Results, scores...)
	}

	if report.Baseline != nil && report.OpsPi != nil {
		report.Delta = ComputeDelta(*report.Baseline, *report.OpsPi)
	}
	return report, nil
}

func (r *Runner) startEmbeddedServer() (*httptest.Server, func()) {
	st := store.NewMemoryStore()
	bus := eventbus.NewMemoryBus()
	gw := gateway.New(
		r.cfg.LabGatewayURL,
		4,
		gateway.WithServiceURLs(r.cfg.LabOrderURL, r.cfg.LabInventoryURL),
		gateway.WithApprovalBackend(st, bus, r.cfg.CaseTimeout),
		gateway.WithMaxInlineBytes(r.cfg.MaxInlineBytes),
	)
	mgr := sidecar.NewManager("node", r.cfg.SidecarScript, gw).WithMode(r.cfg.SidecarMode)
	sched := scheduler.New(st, bus, mgr, 4)
	apiSrv := api.NewServer(st, bus, sched, api.Config{
		RateRPS:         100,
		RateBurst:       200,
		LabBaseURL:      r.cfg.LabGatewayURL,
		LabOrderURL:     r.cfg.LabOrderURL,
		LabInventoryURL: r.cfg.LabInventoryURL,
	})
	srv := httptest.NewServer(apiSrv.Handler())
	cleanup := func() {
		sched.Shutdown()
		srv.Close()
		_ = bus.Close()
		_ = st.Close()
	}
	return srv, cleanup
}

func boolPtr(v bool) *bool { return &v }

func (r *Runner) runSingleCase(ctx context.Context, serverURL, group string, ec EvalCase) CaseOutcome {
	// Serialize access to the shared 3-service lab so fault injection never bleeds across cases.
	r.labMu.Lock()
	defer r.labMu.Unlock()

	outcome := CaseOutcome{Group: group}
	defer func() {
		if err := r.resetLab(context.Background(), ec.CleanupAction); err != nil {
			outcome.CleanupError = err.Error()
		}
	}()

	// 1. Reset lab cleanly before injecting the target fault.
	if err := r.resetLab(ctx, ec.CleanupAction); err != nil {
		outcome.RunnerError = "pre-case lab reset failed: " + err.Error()
		return outcome
	}

	// 2. Inject scenario fault onto all declared target services.
	for _, svc := range ec.FaultCommand.Targets {
		if err := r.postLabFault(ctx, svc, ec.FaultCommand.Fault); err != nil {
			outcome.RunnerError = fmt.Sprintf("inject fault %s on %s: %v", ec.FaultCommand.Fault, svc, err)
			return outcome
		}
	}

	// 3. Trigger realistic traffic against gateway checkout so metrics/logs populate naturally.
	if ec.FaultCommand.TriggerCheckout {
		calls := ec.FaultCommand.CheckoutCalls
		if calls <= 0 {
			calls = 1
		}
		var statuses []string
		for i := 0; i < calls; i++ {
			code, err := r.triggerCheckout(ctx)
			if err != nil {
				statuses = append(statuses, "err:"+err.Error())
			} else {
				statuses = append(statuses, fmt.Sprintf("%d", code))
			}
		}
		outcome.CheckoutSummary = strings.Join(statuses, ",")
	}

	// 4. Submit Incident with explicit fork_join & harness_enabled overrides.
	forkJoin := group == GroupOpsPi
	harnessEnabled := group == GroupOpsPi
	fp := fmt.Sprintf("eval:%s:%s:%d", group, ec.ID, time.Now().UnixNano())

	start := time.Now()
	var createRes struct {
		IncidentID string `json:"incident_id"`
	}
	err := r.doJSON(ctx, http.MethodPost, serverURL+"/api/v1/incidents", map[string]any{
		"alert_fingerprint": fp,
		"alert_name":        ec.AlertName,
		"service":           ec.EntryService,
		"severity":          ec.Severity,
		"summary":           ec.Summary,
		"fork_join":         boolPtr(forkJoin),
		"harness_enabled":   boolPtr(harnessEnabled),
	}, http.StatusAccepted, &createRes)
	if err != nil {
		outcome.RunnerError = "submit incident: " + err.Error()
		outcome.WallDurationMS = time.Since(start).Milliseconds()
		return outcome
	}
	outcome.Incident.ID = createRes.IncidentID

	// 5. Wait for terminal state while handling HITL approvals per policy.
	caseCtx, cancel := context.WithTimeout(ctx, r.cfg.CaseTimeout)
	defer cancel()

	decidedApprovals := make(map[string]bool)
	for {
		var detail struct {
			Incident  store.Incident       `json:"incident"`
			Approvals []store.ToolApproval `json:"approvals"`
		}
		if err := r.doJSON(context.Background(), http.MethodGet, serverURL+"/api/v1/incidents/"+createRes.IncidentID, nil, http.StatusOK, &detail); err != nil {
			outcome.RunnerError = "poll incident: " + err.Error()
			break
		}
		outcome.Incident = detail.Incident

		for _, a := range detail.Approvals {
			if a.Status == store.ApprovalPending && !decidedApprovals[a.ID] {
				decidedApprovals[a.ID] = true
				outcome.ApprovalCount++
				decision := "approve"
				reason := "auto-approved by eval runner"
				if r.cfg.ApprovalPolicy == ApprovalAutoReject {
					decision = "reject"
					reason = "auto-rejected by eval runner"
				}
				_ = r.doJSON(context.Background(), http.MethodPost, serverURL+"/api/v1/approvals/"+a.ID+"/decision", map[string]string{
					"decision": decision,
					"reviewer": "eval-runner",
					"reason":   reason,
				}, http.StatusOK, nil)
			}
		}

		if !store.IsActiveIncidentStatus(detail.Incident.Status) {
			break
		}
		if caseCtx.Err() != nil {
			outcome.TimedOut = true
			outcome.RunnerError = "case timed out waiting for terminal incident state"
			_ = r.doJSON(context.Background(), http.MethodPost, serverURL+"/api/v1/incidents/"+createRes.IncidentID+"/cancel", map[string]string{
				"reason": "eval case timeout",
			}, http.StatusOK, nil)
			// Brief grace poll so cancelled state & consumed metrics persist.
			for i := 0; i < 25; i++ {
				var finalDetail struct {
					Incident store.Incident `json:"incident"`
				}
				if err := r.doJSON(context.Background(), http.MethodGet, serverURL+"/api/v1/incidents/"+createRes.IncidentID, nil, http.StatusOK, &finalDetail); err == nil {
					outcome.Incident = finalDetail.Incident
					if !store.IsActiveIncidentStatus(finalDetail.Incident.Status) {
						break
					}
				}
				time.Sleep(100 * time.Millisecond)
			}
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	outcome.WallDurationMS = time.Since(start).Milliseconds()

	// 6. Fetch persisted Session Tree and any offloaded Artifacts for independent grounding audit.
	var treeBody struct {
		Nodes []store.SessionNode `json:"nodes"`
	}
	if err := r.doJSON(context.Background(), http.MethodGet, serverURL+"/api/v1/incidents/"+createRes.IncidentID+"/tree", nil, http.StatusOK, &treeBody); err == nil {
		outcome.Nodes = treeBody.Nodes
		seenArt := make(map[string]bool)
		for _, n := range treeBody.Nodes {
			if n.Role != "tool_result" {
				continue
			}
			var tr struct {
				Result struct {
					ArtifactID string `json:"artifact_id"`
				} `json:"result"`
			}
			if json.Unmarshal(n.ContentJSON, &tr) == nil && tr.Result.ArtifactID != "" && !seenArt[tr.Result.ArtifactID] {
				seenArt[tr.Result.ArtifactID] = true
				var artBody struct {
					Artifact store.ToolArtifact `json:"artifact"`
				}
				if err := r.doJSON(context.Background(), http.MethodGet, serverURL+"/api/v1/incidents/"+createRes.IncidentID+"/artifacts/"+tr.Result.ArtifactID, nil, http.StatusOK, &artBody); err == nil {
					outcome.Artifacts = append(outcome.Artifacts, artBody.Artifact)
				}
			}
		}
	}

	return outcome
}

func (r *Runner) resetLab(ctx context.Context, cleanup CleanupAction) error {
	svcs := cleanup.Services
	if len(svcs) == 0 {
		svcs = scenarios.AllServices
	}
	fault := cleanup.Fault
	if fault == "" {
		fault = "reset"
	}
	var errs []string
	for _, svc := range svcs {
		if err := r.postLabFault(ctx, svc, fault); err != nil {
			errs = append(errs, svc+": "+err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

func (r *Runner) postLabFault(ctx context.Context, svc, fault string) error {
	body, _ := json.Marshal(map[string]string{"fault": fault})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.labServiceURL(svc)+"/debug/fault", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (r *Runner) triggerCheckout(ctx context.Context) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.labServiceURL("gateway")+"/api/checkout", nil)
	if err != nil {
		return 0, err
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, nil
}

func (r *Runner) doJSON(ctx context.Context, method, url string, payload any, wantStatus int, out any) error {
	var body io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", r.cfg.TenantID)
	if r.cfg.APIKey != "" {
		req.Header.Set("X-API-Key", r.cfg.APIKey)
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if wantStatus > 0 && resp.StatusCode != wantStatus {
		return fmt.Errorf("%s %s returned %d: %s", method, url, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode response from %s: %w", url, err)
		}
	}
	return nil
}
