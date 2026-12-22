package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var ErrCapacityExceeded = errors.New("scheduler max concurrent incidents reached")

const (
	defaultMaxBranches   = 3
	defaultBranchTimeout = 25 * time.Second
)

type SubmitRequest struct {
	TenantID         string
	AlertFingerprint string
	AlertName        string
	Service          string
	Severity         string
	Summary          string
	ForkJoin         *bool
	HarnessEnabled   *bool
}

type runOptions struct {
	ForkJoin       *bool
	HarnessEnabled *bool
}

// Scheduler runs Pi Sidecar investigations asynchronously decoupled from HTTP connections,
// orchestrates Speculative Fork-Join parallel hypothesis branches with pruning (or single-branch
// serial mode when Fork-Join is disabled for baseline A/B evaluation),
// persists semantic Session Tree nodes to Store, and publishes fine-grained events to EventBus.
type Scheduler struct {
	store           store.Store
	bus             eventbus.EventBus
	sidecar         *sidecar.Manager
	sem             chan struct{}
	branchTimeout   time.Duration
	forkJoinEnabled bool

	mu     sync.Mutex
	active map[string]context.CancelFunc
	wg     sync.WaitGroup
}

func New(st store.Store, bus eventbus.EventBus, mgr *sidecar.Manager, maxConcurrent int) *Scheduler {
	if maxConcurrent <= 0 {
		maxConcurrent = 8
	}
	return &Scheduler{
		store:           st,
		bus:             bus,
		sidecar:         mgr,
		sem:             make(chan struct{}, maxConcurrent),
		branchTimeout:   defaultBranchTimeout,
		forkJoinEnabled: true,
		active:          make(map[string]context.CancelFunc),
	}
}

// WithForkJoinEnabled sets the default Fork-Join execution mode for submitted incidents.
// When false, incidents run in single-branch serial mode (used with harness_enabled=false
// as the clean Vanilla Pi baseline).
func (s *Scheduler) WithForkJoinEnabled(enabled bool) *Scheduler {
	s.forkJoinEnabled = enabled
	return s
}

func (s *Scheduler) Submit(ctx context.Context, req SubmitRequest) (store.Incident, bool, error) {
	if req.AlertName == "" {
		req.AlertName = "UnnamedAlert"
	}
	if req.Service == "" {
		req.Service = "gateway"
	}
	if req.AlertFingerprint == "" {
		req.AlertFingerprint = fmt.Sprintf("%s:%s", req.Service, req.AlertName)
	}

	inc, reused, err := s.store.CreateOrReuseActiveIncident(ctx, store.Incident{
		TenantID:         req.TenantID,
		AlertFingerprint: req.AlertFingerprint,
		AlertName:        req.AlertName,
		Service:          req.Service,
		Severity:         req.Severity,
		Summary:          req.Summary,
		Status:           store.StatusPending,
		Phase:            "triage",
	})
	if err != nil {
		return store.Incident{}, false, err
	}
	if reused {
		return inc, true, nil
	}

	if !s.launchIncidentWithOptions(ctx, inc, nil, 0, runOptions{
		ForkJoin:       req.ForkJoin,
		HarnessEnabled: req.HarnessEnabled,
	}) {
		_ = s.store.UpdateIncidentState(ctx, inc.ID, store.StatusFailed, "", nil, nil, ErrCapacityExceeded.Error())
		return store.Incident{}, false, ErrCapacityExceeded
	}
	return inc, false, nil
}

func (s *Scheduler) launchIncident(ctx context.Context, inc store.Incident, initialLeafID *string, startSeq int64) bool {
	return s.launchIncidentWithOptions(ctx, inc, initialLeafID, startSeq, runOptions{})
}

func (s *Scheduler) launchIncidentWithOptions(ctx context.Context, inc store.Incident, initialLeafID *string, startSeq int64, opts runOptions) bool {
	select {
	case s.sem <- struct{}{}:
	default:
		return false
	}

	runCtx, cancel := context.WithCancel(telemetry.DetachContext(ctx))
	s.mu.Lock()
	s.active[inc.ID] = cancel
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() { <-s.sem }()
		defer func() {
			s.mu.Lock()
			delete(s.active, inc.ID)
			s.mu.Unlock()
			cancel()
		}()
		s.runIncidentFrom(runCtx, inc, initialLeafID, startSeq, opts)
	}()
	return true
}

func (s *Scheduler) resolveForkJoin(opts runOptions) bool {
	if opts.ForkJoin != nil {
		return *opts.ForkJoin
	}
	return s.forkJoinEnabled
}

func (s *Scheduler) runIncidentFrom(ctx context.Context, inc store.Incident, initialLeafID *string, startSeq int64, opts runOptions) {
	forkJoin := s.resolveForkJoin(opts)
	executionMode := "fork_join"
	if !forkJoin {
		executionMode = "single_branch"
	}
	ctx, incSpan := telemetry.Tracer().Start(ctx, "incident.run",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", inc.ID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.alert_name", inc.AlertName),
			attribute.String("opspi.alert_fingerprint", inc.AlertFingerprint),
			attribute.String("opspi.service", inc.Service),
			attribute.String("opspi.severity", inc.Severity),
			attribute.Bool("opspi.fork_join_enabled", forkJoin),
			attribute.String("opspi.execution_mode", executionMode),
		),
	)
	startedAt := time.Now()
	if !inc.CreatedAt.IsZero() && inc.CreatedAt.Before(startedAt) {
		startedAt = inc.CreatedAt
	}
	tracker := newIncidentMetricsTracker(startedAt)
	finalStatus := store.StatusFailed
	totalTokens := inc.TotalTokens
	var finalErr error
	defer func() {
		if snap := tracker.snapshot(time.Now()); snap.TotalTokens > totalTokens {
			totalTokens = snap.TotalTokens
		}
		incSpan.SetAttributes(
			attribute.String("opspi.status", finalStatus),
			attribute.Int("opspi.total_tokens", totalTokens),
		)
		if finalStatus == store.StatusCancelled {
			incSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
		}
		if finalErr != nil {
			incSpan.SetAttributes(attribute.String("opspi.error", finalErr.Error()))
			telemetry.RecordError(incSpan, finalErr)
		}
		incSpan.End()
	}()

	_ = s.store.UpdateIncidentState(ctx, inc.ID, store.StatusRunning, "triage", nil, nil, "")

	var seqCounter atomic.Int64
	seqCounter.Store(startSeq)

	// 1. Persist root alert node in Session Tree (parent_id = nil) unless resuming from an existing branch leaf.
	mainLeafID := initialLeafID
	if mainLeafID == nil {
		rootContent, _ := json.Marshal(map[string]string{
			"alert_name": inc.AlertName,
			"service":    inc.Service,
			"severity":   inc.Severity,
			"summary":    inc.Summary,
		})
		if rootNode, err := s.store.AppendSessionNode(context.Background(), store.SessionNode{
			IncidentID:     inc.ID,
			BranchName:     "main",
			BranchStatus:   "active",
			Role:           "user",
			ContentJSON:    rootContent,
			PinnedEvidence: true,
			SeqNo:          0,
		}); err == nil {
			id := rootNode.ID
			mainLeafID = &id
			_ = s.store.UpdateIncidentState(context.Background(), inc.ID, "", "triage", mainLeafID, nil, "")
		}
	}

	// Helper to handle streamed events and maintain per-branch parent_id chain.
	makeEventHandler := func(branchName string, parentPtr **string, stageSlot int) func(sidecar.EventPayload) {
		return func(ev sidecar.EventPayload) {
			if ev.Type == "stage_metrics" && stageSlot >= 0 {
				tracker.recordEventPayload(stageSlot, ev.Payload)
				s.flushMetrics(inc.ID, tracker)
			}
			evBranch := ev.Branch
			if evBranch == "" {
				evBranch = branchName
			}
			// Hot tier: publish every streaming event (including text_delta) to EventBus.
			_, _ = s.bus.Publish(context.Background(), inc.ID, eventbus.StreamEvent{
				Type:    ev.Type,
				Branch:  evBranch,
				Phase:   ev.Phase,
				Delta:   ev.Delta,
				Payload: ev.Payload,
			})

			// Cold tier: persist semantic Session Tree nodes to Store (skip fine-grained text_delta / stage_metrics).
			if ev.Type == "text_delta" || ev.Type == "stage_metrics" {
				return
			}
			nodeContent := ev.Payload
			if len(nodeContent) == 0 {
				nodeContent, _ = json.Marshal(map[string]string{
					"phase": ev.Phase,
					"delta": ev.Delta,
				})
			}
			node, appendErr := s.store.AppendSessionNode(context.Background(), store.SessionNode{
				IncidentID:     inc.ID,
				ParentID:       *parentPtr,
				BranchName:     evBranch,
				BranchStatus:   "active",
				Role:           mapEventTypeToRole(ev.Type),
				ContentJSON:    nodeContent,
				PinnedEvidence: ev.Type == "tool_result" || ev.Type == "final_report" || ev.Type == "harness_guard" || ev.Type == "doom_loop_triggered" || ev.Type == "evidence_verified" || ev.Type == "evidence_rejected",
				SeqNo:          seqCounter.Add(1),
			})
			if appendErr == nil {
				id := node.ID
				*parentPtr = &id
				if evBranch == "main" {
					_ = s.store.UpdateIncidentState(context.Background(), inc.ID, "", ev.Phase, *parentPtr, nil, "")
				}
			}
		}
	}

	if !forkJoin {
		status, tokens, err := s.runSingleBranch(ctx, inc, &mainLeafID, opts, tracker, makeEventHandler)
		finalStatus = status
		if tokens > totalTokens {
			totalTokens = tokens
		}
		finalErr = err
		return
	}

	// =========================================================================
	// STAGE 1: Triage on main branch -> produces 1..3 structured hypotheses
	// =========================================================================
	triageCtx, triageSpan := telemetry.Tracer().Start(ctx, "incident.triage",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", inc.ID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.branch", "main"),
			attribute.String("opspi.stage", "triage"),
			attribute.String("opspi.phase", "triage"),
		),
	)
	triageStart := time.Now()
	triageSlot := tracker.startStage("triage", "main")
	triageRaw, err := s.sidecar.Run(triageCtx, sidecar.RunParams{
		IncidentID:     inc.ID,
		AlertName:      inc.AlertName,
		Service:        inc.Service,
		Severity:       inc.Severity,
		Summary:        inc.Summary,
		Branch:         "main",
		Phase:          "triage",
		Stage:          "triage",
		HarnessEnabled: opts.HarnessEnabled,
		Budget:         sidecar.RunBudget{MaxSteps: 4, TimeoutMS: 20000},
	}, makeEventHandler("main", &mainLeafID, triageSlot))
	tracker.recordResultJSON(triageSlot, triageRaw)
	tracker.finalizeStage(triageSlot, time.Since(triageStart), stageStatusFromErr(ctx, err))
	tracker.setPhaseDuration("triage", time.Since(triageStart))
	s.flushMetrics(inc.ID, tracker)
	if s.handleStageFailure(ctx, inc.ID, mainLeafID, err) {
		if ctx.Err() != nil {
			finalStatus = store.StatusCancelled
			finalErr = ctx.Err()
			triageSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
			telemetry.RecordError(triageSpan, ctx.Err())
		} else {
			finalErr = err
			telemetry.RecordError(triageSpan, err)
		}
		triageSpan.End()
		return
	}

	hypotheses := parseHypotheses(triageRaw, inc.Service)
	triageSpan.SetAttributes(attribute.Int("opspi.hypotheses_count", len(hypotheses)))
	triageSpan.End()
	triageForkParent := mainLeafID

	// =========================================================================
	// STAGE 2: Speculative Fork-Join (parallel Sidecar branches sharing parent_id)
	// =========================================================================
	invCtx, invSpan := telemetry.Tracer().Start(ctx, "incident.investigate",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", inc.ID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.stage", "investigate"),
			attribute.String("opspi.phase", "investigate"),
			attribute.Int("opspi.branch_count", len(hypotheses)),
		),
	)
	_ = s.store.UpdateIncidentState(ctx, inc.ID, store.StatusRunning, "investigate", mainLeafID, nil, "")
	forkPayload, _ := json.Marshal(map[string]any{
		"parent_node_id": triageForkParent,
		"hypotheses":     hypotheses,
	})
	_, _ = s.bus.Publish(context.Background(), inc.ID, eventbus.StreamEvent{
		Type:    "fork_started",
		Branch:  "main",
		Phase:   "investigate",
		Delta:   fmt.Sprintf("并行分叉 %d 个假设分支同时排查", len(hypotheses)),
		Payload: forkPayload,
	})

	investigateStart := time.Now()
	findings := make([]sidecar.BranchFinding, len(hypotheses))
	branchSpans := make([]trace.Span, len(hypotheses))
	branchEnds := make([]time.Time, len(hypotheses))
	var forkWg sync.WaitGroup
	for i, hyp := range hypotheses {
		branchSlot := tracker.startStage("investigate_branch", hyp.BranchName)
		forkWg.Add(1)
		go func(idx int, h sidecar.Hypothesis, slot int) {
			defer forkWg.Done()
			branchStart := time.Now()
			branchCtx, branchCancel := context.WithTimeout(invCtx, s.branchTimeout)
			defer branchCancel()

			branchCtx, branchSpan := telemetry.Tracer().Start(branchCtx, "investigate.branch",
				trace.WithAttributes(
					attribute.String("opspi.incident_id", inc.ID),
					attribute.String("opspi.tenant_id", inc.TenantID),
					attribute.String("opspi.branch", h.BranchName),
					attribute.String("opspi.stage", "investigate_branch"),
					attribute.String("opspi.phase", "investigate"),
					attribute.String("opspi.target_service", h.TargetService),
					attribute.String("opspi.hypothesis", h.Hypothesis),
				),
			)
			branchSpans[idx] = branchSpan
			defer func() {
				branchEnds[idx] = time.Now()
			}()

			// Each branch forks from the same triage leaf node.
			var branchLeaf *string
			if triageForkParent != nil {
				cp := *triageForkParent
				branchLeaf = &cp
			}

			raw, bErr := s.sidecar.Run(branchCtx, sidecar.RunParams{
				IncidentID:     inc.ID,
				AlertName:      inc.AlertName,
				Service:        inc.Service,
				Severity:       inc.Severity,
				Summary:        inc.Summary,
				Branch:         h.BranchName,
				Phase:          "investigate",
				Stage:          "investigate_branch",
				HarnessEnabled: opts.HarnessEnabled,
				Hypothesis:     &h,
				Budget:         sidecar.RunBudget{MaxSteps: 5, TimeoutMS: int(s.branchTimeout.Milliseconds())},
			}, makeEventHandler(h.BranchName, &branchLeaf, slot))
			tracker.recordResultJSON(slot, raw)
			tracker.finalizeStage(slot, time.Since(branchStart), stageStatusFromErr(branchCtx, bErr))

			if bErr != nil {
				findings[idx] = sidecar.BranchFinding{
					BranchName:    h.BranchName,
					Hypothesis:    h.Hypothesis,
					TargetService: h.TargetService,
					Confirmed:     false,
					Error:         bErr.Error(),
				}
				if branchCtx.Err() != nil {
					branchSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
				}
				branchSpan.SetAttributes(attribute.String("opspi.error", bErr.Error()))
				telemetry.RecordError(branchSpan, bErr)
				return
			}
			var f sidecar.BranchFinding
			if err := json.Unmarshal(raw, &f); err != nil {
				f = sidecar.BranchFinding{
					BranchName:    h.BranchName,
					Hypothesis:    h.Hypothesis,
					TargetService: h.TargetService,
					Summary:       string(raw),
				}
			}
			if f.BranchName == "" {
				f.BranchName = h.BranchName
			}
			if f.Hypothesis == "" {
				f.Hypothesis = h.Hypothesis
			}
			if f.TargetService == "" {
				f.TargetService = h.TargetService
			}
			findings[idx] = f
			branchSpan.SetAttributes(
				attribute.Bool("opspi.confirmed", f.Confirmed),
				attribute.Float64("opspi.confidence", f.Confidence),
			)
		}(i, hyp, branchSlot)
	}
	forkWg.Wait()
	tracker.setPhaseDuration("investigate", time.Since(investigateStart))
	s.flushMetrics(inc.ID, tracker)

	if ctx.Err() != nil {
		for i, sp := range branchSpans {
			if sp != nil {
				sp.SetAttributes(
					attribute.String("opspi.branch_status", "cancelled"),
					attribute.Bool("opspi.cancelled", true),
				)
				sp.End(trace.WithTimestamp(branchEnds[i]))
			}
		}
		invSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
		telemetry.RecordError(invSpan, ctx.Err())
		invSpan.End()
		finalStatus = store.StatusCancelled
		finalErr = ctx.Err()
		s.finalizeCancel(inc.ID, ctx.Err().Error())
		return
	}

	// Mark confirmed branches as "merged" and disproved/errored branches as "pruned".
	mergedBranches, prunedBranches := s.pruneBranches(inc.ID, findings)
	endBranchSpans(branchSpans, branchEnds, findings, mergedBranches)
	invSpan.SetAttributes(
		attribute.StringSlice("opspi.merged_branches", mergedBranches),
		attribute.StringSlice("opspi.pruned_branches", prunedBranches),
	)
	invSpan.End()
	joinPayload, _ := json.Marshal(map[string]any{
		"merged_branches": mergedBranches,
		"pruned_branches": prunedBranches,
		"findings":        findings,
	})
	_, _ = s.bus.Publish(context.Background(), inc.ID, eventbus.StreamEvent{
		Type:    "fork_joined",
		Branch:  "main",
		Phase:   "verify",
		Delta:   fmt.Sprintf("并行分支收敛完成：合并 %v，剪枝 %v", mergedBranches, prunedBranches),
		Payload: joinPayload,
	})

	// =========================================================================
	// STAGE 3: Merge & Remediate on main branch (human approval gate + final report)
	// =========================================================================
	mergeCtx, mergeSpan := telemetry.Tracer().Start(ctx, "incident.merge",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", inc.ID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.branch", "main"),
			attribute.String("opspi.stage", "merge"),
			attribute.String("opspi.phase", "verify"),
			attribute.StringSlice("opspi.merged_branches", mergedBranches),
			attribute.StringSlice("opspi.pruned_branches", prunedBranches),
		),
	)
	_ = s.store.UpdateIncidentState(ctx, inc.ID, store.StatusRunning, "verify", mainLeafID, nil, "")
	mergeStart := time.Now()
	mergeSlot := tracker.startStage("merge", "main")
	result, err := s.sidecar.Run(mergeCtx, sidecar.RunParams{
		IncidentID:     inc.ID,
		AlertName:      inc.AlertName,
		Service:        inc.Service,
		Severity:       inc.Severity,
		Summary:        inc.Summary,
		Branch:         "main",
		Phase:          "verify",
		Stage:          "merge",
		HarnessEnabled: opts.HarnessEnabled,
		BranchFindings: findings,
		Budget:         sidecar.RunBudget{MaxSteps: 5, TimeoutMS: 60000},
	}, makeEventHandler("main", &mainLeafID, mergeSlot))
	tracker.recordResultJSON(mergeSlot, result)
	tracker.finalizeStage(mergeSlot, time.Since(mergeStart), stageStatusFromErr(ctx, err))
	tracker.setPhaseDuration("merge", time.Since(mergeStart))
	s.flushMetrics(inc.ID, tracker)
	if s.handleStageFailure(ctx, inc.ID, mainLeafID, err) {
		if ctx.Err() != nil {
			finalStatus = store.StatusCancelled
			finalErr = ctx.Err()
			mergeSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
			telemetry.RecordError(mergeSpan, ctx.Err())
		} else {
			finalErr = err
			telemetry.RecordError(mergeSpan, err)
		}
		mergeSpan.End()
		return
	}

	if latest, gErr := s.store.GetIncident(context.Background(), inc.TenantID, inc.ID); gErr == nil && latest.TotalTokens > totalTokens {
		totalTokens = latest.TotalTokens
	}
	if extracted := extractTotalTokens(result); extracted > totalTokens {
		totalTokens = extracted
	}
	mergeSpan.SetAttributes(attribute.Int("opspi.total_tokens", totalTokens))
	mergeSpan.End()
	finalStatus = store.StatusCompleted

	_ = s.store.UpdateIncidentState(context.Background(), inc.ID, store.StatusCompleted, "", mainLeafID, result, "")
	donePayload, _ := json.Marshal(map[string]any{"incident_id": inc.ID, "result": json.RawMessage(result)})
	_, _ = s.bus.Publish(context.Background(), inc.ID, eventbus.StreamEvent{
		Type:     "done",
		Branch:   "main",
		Payload:  donePayload,
		Terminal: true,
	})
}

func (s *Scheduler) runSingleBranch(
	ctx context.Context,
	inc store.Incident,
	mainLeafID **string,
	opts runOptions,
	tracker *incidentMetricsTracker,
	makeEventHandler func(branchName string, parentPtr **string, stageSlot int) func(sidecar.EventPayload),
) (string, int, error) {
	singleCtx, singleSpan := telemetry.Tracer().Start(ctx, "incident.single",
		trace.WithAttributes(
			attribute.String("opspi.incident_id", inc.ID),
			attribute.String("opspi.tenant_id", inc.TenantID),
			attribute.String("opspi.branch", "main"),
			attribute.String("opspi.stage", "full"),
			attribute.String("opspi.phase", "triage"),
			attribute.Bool("opspi.fork_join_enabled", false),
			attribute.String("opspi.execution_mode", "single_branch"),
		),
	)
	singleStart := time.Now()
	singleSlot := tracker.startStage("full", "main")
	result, err := s.sidecar.Run(singleCtx, sidecar.RunParams{
		IncidentID:     inc.ID,
		AlertName:      inc.AlertName,
		Service:        inc.Service,
		Severity:       inc.Severity,
		Summary:        inc.Summary,
		Branch:         "main",
		Phase:          "triage",
		Stage:          "",
		HarnessEnabled: opts.HarnessEnabled,
		Budget:         sidecar.RunBudget{MaxSteps: 12, TimeoutMS: 60000},
	}, makeEventHandler("main", mainLeafID, singleSlot))
	elapsed := time.Since(singleStart)
	tracker.recordResultJSON(singleSlot, result)
	tracker.finalizeStage(singleSlot, elapsed, stageStatusFromErr(ctx, err))
	tracker.setPhaseDuration("investigate", elapsed)
	s.flushMetrics(inc.ID, tracker)

	if s.handleStageFailure(ctx, inc.ID, *mainLeafID, err) {
		if ctx.Err() != nil {
			singleSpan.SetAttributes(attribute.Bool("opspi.cancelled", true))
			telemetry.RecordError(singleSpan, ctx.Err())
			singleSpan.End()
			return store.StatusCancelled, tracker.snapshot(time.Now()).TotalTokens, ctx.Err()
		}
		telemetry.RecordError(singleSpan, err)
		singleSpan.End()
		return store.StatusFailed, tracker.snapshot(time.Now()).TotalTokens, err
	}

	totalTokens := tracker.snapshot(time.Now()).TotalTokens
	if latest, gErr := s.store.GetIncident(context.Background(), inc.TenantID, inc.ID); gErr == nil && latest.TotalTokens > totalTokens {
		totalTokens = latest.TotalTokens
	}
	if extracted := extractTotalTokens(result); extracted > totalTokens {
		totalTokens = extracted
	}
	singleSpan.SetAttributes(attribute.Int("opspi.total_tokens", totalTokens))
	singleSpan.End()

	_ = s.store.UpdateIncidentState(context.Background(), inc.ID, store.StatusCompleted, "", *mainLeafID, result, "")
	donePayload, _ := json.Marshal(map[string]any{"incident_id": inc.ID, "result": json.RawMessage(result)})
	_, _ = s.bus.Publish(context.Background(), inc.ID, eventbus.StreamEvent{
		Type:     "done",
		Branch:   "main",
		Payload:  donePayload,
		Terminal: true,
	})
	return store.StatusCompleted, totalTokens, nil
}

func (s *Scheduler) handleStageFailure(ctx context.Context, incidentID string, leafID *string, err error) bool {
	if ctx.Err() != nil {
		s.finalizeCancel(incidentID, ctx.Err().Error())
		return true
	}
	if err != nil {
		_ = s.store.UpdateIncidentState(context.Background(), incidentID, store.StatusFailed, "", leafID, nil, err.Error())
		errPayload, _ := json.Marshal(map[string]string{"incident_id": incidentID, "error": err.Error()})
		_, _ = s.bus.Publish(context.Background(), incidentID, eventbus.StreamEvent{
			Type:     "error",
			Branch:   "main",
			Payload:  errPayload,
			Terminal: true,
		})
		return true
	}
	return false
}

func (s *Scheduler) pruneBranches(incidentID string, findings []sidecar.BranchFinding) (merged []string, pruned []string) {
	anyConfirmed := false
	bestIdx := 0
	for i, f := range findings {
		if f.Confirmed {
			anyConfirmed = true
		}
		if f.Confidence > findings[bestIdx].Confidence {
			bestIdx = i
		}
	}

	for i, f := range findings {
		keep := f.Confirmed || (!anyConfirmed && i == bestIdx)
		if keep {
			merged = append(merged, f.BranchName)
			_ = s.store.UpdateBranchStatus(context.Background(), incidentID, f.BranchName, "merged")
		} else {
			pruned = append(pruned, f.BranchName)
			_ = s.store.UpdateBranchStatus(context.Background(), incidentID, f.BranchName, "pruned")
		}
	}
	return merged, pruned
}

func parseHypotheses(raw json.RawMessage, defaultService string) []sidecar.Hypothesis {
	var tr sidecar.TriageResult
	if err := json.Unmarshal(raw, &tr); err == nil && len(tr.Hypotheses) > 0 {
		out := tr.Hypotheses
		if len(out) > defaultMaxBranches {
			out = out[:defaultMaxBranches]
		}
		for i := range out {
			if out[i].BranchName == "" {
				out[i].BranchName = fmt.Sprintf("hyp-%d", i+1)
			}
			if out[i].TargetService == "" {
				out[i].TargetService = defaultService
			}
		}
		return out
	}

	return []sidecar.Hypothesis{
		{
			BranchName:    "hyp-order-db",
			Hypothesis:    "Order service slow SQL, nil panic, or DB connection pool exhaustion",
			TargetService: "order",
		},
		{
			BranchName:    "hyp-inventory-redis",
			Hypothesis:    "Downstream inventory service Redis timeout or connectivity issue",
			TargetService: "inventory",
		},
	}
}

func (s *Scheduler) finalizeCancel(incidentID, reason string) {
	cancelledApprovals, _ := s.store.CancelPendingApprovals(context.Background(), incidentID, reason)
	for _, a := range cancelledApprovals {
		_ = s.bus.PublishDecision(context.Background(), eventbus.ApprovalDecision{
			ApprovalID: a.ID,
			IncidentID: incidentID,
			Status:     store.ApprovalCancelled,
			Reason:     reason,
		})
	}
	_ = s.store.UpdateIncidentState(context.Background(), incidentID, store.StatusCancelled, "", nil, nil, reason)
	payload, _ := json.Marshal(map[string]string{"incident_id": incidentID, "reason": reason})
	_, _ = s.bus.Publish(context.Background(), incidentID, eventbus.StreamEvent{
		Type:     "cancelled",
		Branch:   "main",
		Payload:  payload,
		Terminal: true,
	})
}

// Cancel explicitly cancels a running or approval-waiting incident and cascades to all active Pi Sidecar branches.
func (s *Scheduler) Cancel(ctx context.Context, tenantID, incidentID, reason string) error {
	inc, err := s.store.GetIncident(ctx, tenantID, incidentID)
	if err != nil {
		return err
	}
	if !store.IsActiveIncidentStatus(inc.Status) {
		return nil
	}
	if reason == "" {
		reason = "cancelled by user"
	}

	cancelledApprovals, _ := s.store.CancelPendingApprovals(ctx, incidentID, reason)
	for _, a := range cancelledApprovals {
		_ = s.bus.PublishDecision(ctx, eventbus.ApprovalDecision{
			ApprovalID: a.ID,
			IncidentID: incidentID,
			Status:     store.ApprovalCancelled,
			Reason:     reason,
		})
	}

	s.mu.Lock()
	cancel, ok := s.active[incidentID]
	s.mu.Unlock()
	if ok {
		cancel()
	} else {
		s.finalizeCancel(incidentID, reason)
	}
	return nil
}

func (s *Scheduler) Shutdown() {
	s.mu.Lock()
	for _, cancel := range s.active {
		cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func mapEventTypeToRole(evType string) string {
	switch evType {
	case "tool_call":
		return "tool_call"
	case "tool_result":
		return "tool_result"
	case "phase_change":
		return "phase_change"
	case "harness_guard", "doom_loop_triggered", "evidence_verified", "evidence_rejected":
		return "harness_guard"
	case "final_report":
		return "assistant"
	default:
		return "system_summary"
	}
}

func endBranchSpans(spans []trace.Span, ends []time.Time, findings []sidecar.BranchFinding, mergedBranches []string) {
	mergedSet := make(map[string]bool, len(mergedBranches))
	for _, b := range mergedBranches {
		mergedSet[b] = true
	}
	for i, sp := range spans {
		if sp == nil {
			continue
		}
		status := "pruned"
		if i < len(findings) && mergedSet[findings[i].BranchName] {
			status = "merged"
		}
		sp.SetAttributes(attribute.String("opspi.branch_status", status))
		sp.End(trace.WithTimestamp(ends[i]))
	}
}

func extractTotalTokens(raw json.RawMessage) int {
	if len(raw) == 0 {
		return 0
	}
	var payload struct {
		TotalTokens int `json:"total_tokens"`
		Usage       struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return 0
	}
	if payload.TotalTokens > 0 {
		return payload.TotalTokens
	}
	return payload.Usage.TotalTokens
}
