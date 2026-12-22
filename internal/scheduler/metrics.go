package scheduler

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
)

// incidentMetricsTracker aggregates per-stage usage & latency metrics across an entire
// Incident execution (main triage, all parallel Fork-Join branches including cancelled/failed
// ones, and merge) without double-counting event stream vs return payload snapshots.
type incidentMetricsTracker struct {
	mu                    sync.Mutex
	startedAt             time.Time
	triageDurationMS      int64
	investigateDurationMS int64
	mergeDurationMS       int64
	stages                []store.StageMetrics
	hasSnapshot           []bool
}

func newIncidentMetricsTracker(startedAt time.Time) *incidentMetricsTracker {
	if startedAt.IsZero() {
		startedAt = time.Now()
	}
	return &incidentMetricsTracker{startedAt: startedAt}
}

func (t *incidentMetricsTracker) startStage(stage, branch string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	idx := len(t.stages)
	t.stages = append(t.stages, store.StageMetrics{
		Stage:  stage,
		Branch: branch,
		Status: "running",
	})
	t.hasSnapshot = append(t.hasSnapshot, false)
	return idx
}

func (t *incidentMetricsTracker) recordEventPayload(idx int, raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	var sm sidecar.StageMetrics
	if err := json.Unmarshal(raw, &sm); err != nil {
		return
	}
	t.setStageMetrics(idx, normalizeStageMetrics(sm))
}

func (t *incidentMetricsTracker) recordResultJSON(idx int, raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	var wrapper struct {
		Metrics *sidecar.StageMetrics `json:"metrics"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil || wrapper.Metrics == nil {
		return
	}
	t.setStageMetrics(idx, normalizeStageMetrics(*wrapper.Metrics))
}

func (t *incidentMetricsTracker) setStageMetrics(idx int, sm store.StageMetrics) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if idx < 0 || idx >= len(t.stages) {
		return
	}
	existing := t.stages[idx]
	if sm.Stage == "" {
		sm.Stage = existing.Stage
	}
	if sm.Branch == "" {
		sm.Branch = existing.Branch
	}
	if sm.Status == "" {
		sm.Status = existing.Status
	}
	// Never downgrade a finalized stage back to running from an out-of-order live event.
	if existing.Status != "" && existing.Status != "running" && sm.Status == "running" {
		return
	}
	// Replace slot atomically so event stream + stage return payload never double-count.
	// Guard against overwriting a richer snapshot with a strictly smaller token total.
	if !t.hasSnapshot[idx] || sm.TotalTokens >= existing.TotalTokens {
		t.stages[idx] = sm
		t.hasSnapshot[idx] = true
	}
}

func (t *incidentMetricsTracker) finalizeStage(idx int, elapsed time.Duration, status string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if idx < 0 || idx >= len(t.stages) {
		return
	}
	ms := elapsed.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	if !t.hasSnapshot[idx] {
		t.stages[idx].DurationMS = ms
		t.stages[idx].Status = status
	} else {
		if t.stages[idx].DurationMS == 0 && ms > 0 {
			t.stages[idx].DurationMS = ms
		}
		if status != "" && (t.stages[idx].Status == "" || t.stages[idx].Status == "running") {
			t.stages[idx].Status = status
		}
	}
}

func (t *incidentMetricsTracker) setPhaseDuration(phase string, d time.Duration) {
	ms := d.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch phase {
	case "triage":
		t.triageDurationMS = ms
	case "investigate":
		t.investigateDurationMS = ms
	case "merge":
		t.mergeDurationMS = ms
	}
}

func (t *incidentMetricsTracker) snapshot(now time.Time) store.IncidentMetrics {
	t.mu.Lock()
	defer t.mu.Unlock()
	if now.IsZero() {
		now = time.Now()
	}
	totalMS := now.Sub(t.startedAt).Milliseconds()
	if totalMS < 0 {
		totalMS = 0
	}

	out := store.IncidentMetrics{
		TotalDurationMS:       totalMS,
		TriageDurationMS:      t.triageDurationMS,
		InvestigateDurationMS: t.investigateDurationMS,
		MergeDurationMS:       t.mergeDurationMS,
		Stages:                make([]store.StageMetrics, len(t.stages)),
	}
	copy(out.Stages, t.stages)

	for _, sm := range out.Stages {
		out.InputTokens += sm.InputTokens
		out.OutputTokens += sm.OutputTokens
		out.CacheReadTokens += sm.CacheReadTokens
		out.CacheWriteTokens += sm.CacheWriteTokens
		out.CacheTokens += sm.CacheTokens
		out.TotalTokens += sm.TotalTokens
		out.LLMTurns += sm.LLMTurns
		out.ToolCalls += sm.ToolCalls
		out.HarnessGuardCount += sm.HarnessGuardCount
		out.PhaseGateBlocks += sm.PhaseGateBlocks
		out.DoomLoopCount += sm.DoomLoopCount
		out.DoomLoopBreaks += sm.DoomLoopBreaks
		out.EvidenceRejections += sm.EvidenceRejections
		out.CompactionGuards += sm.CompactionGuards
		out.TruncatedResults += sm.TruncatedResults
		// Provide live phase duration fallback while a stage is still running / waiting_approval.
		if sm.Stage == "triage" && t.triageDurationMS == 0 && sm.DurationMS > out.TriageDurationMS {
			out.TriageDurationMS = sm.DurationMS
		}
		if sm.Stage == "investigate_branch" && t.investigateDurationMS == 0 && sm.DurationMS > out.InvestigateDurationMS {
			out.InvestigateDurationMS = sm.DurationMS
		}
		if sm.Stage == "merge" && t.mergeDurationMS == 0 && sm.DurationMS > out.MergeDurationMS {
			out.MergeDurationMS = sm.DurationMS
		}
	}

	// Ensure total_tokens stays consistent even if individual stages omit it.
	sum := out.InputTokens + out.OutputTokens + out.CacheTokens
	if sum > out.TotalTokens {
		out.TotalTokens = sum
	}
	return out
}

func normalizeStageMetrics(sm sidecar.StageMetrics) store.StageMetrics {
	cache := sm.CacheTokens
	if cache == 0 && (sm.CacheReadTokens > 0 || sm.CacheWriteTokens > 0) {
		cache = sm.CacheReadTokens + sm.CacheWriteTokens
	}
	total := sm.TotalTokens
	if sum := sm.InputTokens + sm.OutputTokens + cache; sum > total {
		total = sum
	}
	return store.StageMetrics{
		Stage:              sm.Stage,
		Branch:             sm.Branch,
		Status:             sm.Status,
		InputTokens:        sm.InputTokens,
		OutputTokens:       sm.OutputTokens,
		CacheReadTokens:    sm.CacheReadTokens,
		CacheWriteTokens:   sm.CacheWriteTokens,
		CacheTokens:        cache,
		TotalTokens:        total,
		LLMTurns:           sm.LLMTurns,
		ToolCalls:          sm.ToolCalls,
		DurationMS:         sm.DurationMS,
		HarnessGuardCount:  sm.HarnessGuardCount,
		PhaseGateBlocks:    sm.PhaseGateBlocks,
		DoomLoopCount:      sm.DoomLoopCount,
		DoomLoopBreaks:     sm.DoomLoopBreaks,
		EvidenceRejections: sm.EvidenceRejections,
		CompactionGuards:   sm.CompactionGuards,
		TruncatedResults:   sm.TruncatedResults,
	}
}

func stageStatusFromErr(ctx context.Context, err error) string {
	if ctx != nil && ctx.Err() != nil {
		return "cancelled"
	}
	if err != nil {
		return "failed"
	}
	return "completed"
}

func (s *Scheduler) flushMetrics(incidentID string, tracker *incidentMetricsTracker) {
	if tracker == nil {
		return
	}
	snap := tracker.snapshot(time.Now())
	_ = s.store.UpdateIncidentMetrics(context.Background(), incidentID, snap.TotalTokens, store.MarshalMetrics(snap))
}
