package eval

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/opspi/opspi/internal/store"
)

// Group constants for A/B comparison runs.
const (
	GroupBaseline = "baseline" // Vanilla Pi: fork_join=false, harness_enabled=false
	GroupOpsPi    = "opspi"    // Full OpsPi: fork_join=true, harness_enabled=true
)

// CaseOutcome carries real persisted state fetched from the control plane after one incident finishes.
type CaseOutcome struct {
	Group           string               `json:"group"`
	Incident        store.Incident       `json:"incident"`
	Nodes           []store.SessionNode  `json:"nodes,omitempty"`
	Artifacts       []store.ToolArtifact `json:"artifacts,omitempty"`
	WallDurationMS  int64                `json:"wall_duration_ms"`
	ApprovalCount   int                  `json:"approval_count"`
	TimedOut        bool                 `json:"timed_out,omitempty"`
	RunnerError     string               `json:"runner_error,omitempty"`
	CleanupError    string               `json:"cleanup_error,omitempty"`
	CheckoutSummary string               `json:"checkout_summary,omitempty"`
}

// CaseScore captures deterministic grading metrics for a single (group, case) execution.
type CaseScore struct {
	Group              string   `json:"group"`
	CaseID             string   `json:"case_id"`
	Category           string   `json:"category"`
	IncidentID         string   `json:"incident_id"`
	Status             string   `json:"status"`
	SuspectedService   string   `json:"suspected_service"`
	ExpectedServices   []string `json:"expected_services"`
	RootCauseHit       bool     `json:"root_cause_hit"`
	SignatureHit       bool     `json:"signature_hit"`
	Untraced           bool     `json:"untraced"`
	UntracedReasons    []string `json:"untraced_reasons,omitempty"`
	VerificationStatus string   `json:"verification_status,omitempty"`
	ArtifactOffloaded  bool     `json:"artifact_offloaded"`
	ArtifactReadCalled bool     `json:"artifact_read_called"`
	CitedEvidenceCount int      `json:"cited_evidence_count"`
	TotalTokens        int      `json:"total_tokens"`
	InputTokens        int      `json:"input_tokens"`
	OutputTokens       int      `json:"output_tokens"`
	CacheTokens        int      `json:"cache_tokens"`
	LLMTurns           int      `json:"llm_turns"`
	ToolCalls          int      `json:"tool_calls"`
	DurationMS         int64    `json:"duration_ms"`
	HarnessGuardCount  int      `json:"harness_guard_count"`
	PhaseGateBlocks    int      `json:"phase_gate_blocks"`
	DoomLoopCount      int      `json:"doom_loop_count"`
	DoomLoopBreaks     int      `json:"doom_loop_breaks"`
	EvidenceRejections int      `json:"evidence_rejections"`
	CompactionGuards   int      `json:"compaction_guards"`
	TruncatedResults   int      `json:"truncated_results"`
	ForkedBranches     int      `json:"forked_branches"`
	TimedOut           bool     `json:"timed_out,omitempty"`
	Notes              string   `json:"notes,omitempty"`
}

// GroupSummary aggregates metrics across all cases executed in one group.
type GroupSummary struct {
	Group                   string  `json:"group"`
	TotalCases              int     `json:"total_cases"`
	CompletedCases          int     `json:"completed_cases"`
	FailedCases             int     `json:"failed_cases"`
	TimedOutCases           int     `json:"timed_out_cases"`
	RootCauseHits           int     `json:"root_cause_hits"`
	RootCauseHitRate        float64 `json:"root_cause_hit_rate"`
	SignatureHits           int     `json:"signature_hits"`
	SignatureHitRate        float64 `json:"signature_hit_rate"`
	UntracedCases           int     `json:"untraced_cases"`
	UntracedRate            float64 `json:"untraced_rate"`
	NoiseCases              int     `json:"noise_cases"`
	NoiseArtifactReads      int     `json:"noise_artifact_reads"`
	NoiseArtifactReadRate   float64 `json:"noise_artifact_read_rate"`
	TotalTokens             int     `json:"total_tokens"`
	AvgTotalTokens          float64 `json:"avg_total_tokens"`
	AvgInputTokens          float64 `json:"avg_input_tokens"`
	AvgOutputTokens         float64 `json:"avg_output_tokens"`
	AvgLLMTurns             float64 `json:"avg_llm_turns"`
	AvgToolCalls            float64 `json:"avg_tool_calls"`
	AvgDurationMS           float64 `json:"avg_duration_ms"`
	TotalHarnessGuards      int     `json:"total_harness_guards"`
	TotalPhaseGateBlocks    int     `json:"total_phase_gate_blocks"`
	TotalDoomLoopCount      int     `json:"total_doom_loop_count"`
	TotalDoomLoopBreaks     int     `json:"total_doom_loop_breaks"`
	TotalEvidenceRejections int     `json:"total_evidence_rejections"`
	TotalCompactionGuards   int     `json:"total_compaction_guards"`
	TotalTruncatedResults   int     `json:"total_truncated_results"`
}

// ComparisonDelta captures (opspi - baseline) deltas for A/B reports.
type ComparisonDelta struct {
	RootCauseHitRateDelta  float64 `json:"root_cause_hit_rate_delta"`
	SignatureHitRateDelta  float64 `json:"signature_hit_rate_delta"`
	UntracedRateDelta      float64 `json:"untraced_rate_delta"`
	AvgTotalTokensDelta    float64 `json:"avg_total_tokens_delta"`
	AvgDurationMSDelta     float64 `json:"avg_duration_ms_delta"`
	HarnessGuardsDelta     int     `json:"harness_guards_delta"`
	NoiseArtifactReadDelta float64 `json:"noise_artifact_read_delta"`
}

var (
	artifactRefRe     = regexp.MustCompile(`(?i)artifact:([a-z0-9._-]+)`)
	artifactIDRe      = regexp.MustCompile(`(?i)\b(art[-_][a-z0-9_-]{3,})\b`)
	commitPrefixRefRe = regexp.MustCompile(`(?i)(?:recent_commit|commit|sha|rev)[_:\s-]+([0-9a-f]{7,40})\b`)
	svcShorthandRe    = regexp.MustCompile(`(?i)^([a-z][a-z0-9_-]*)_(logs?|metrics?|health|healthy|ok)$`)
)

type parsedReport struct {
	SuspectedService     string   `json:"suspected_service"`
	RootCause            string   `json:"root_cause"`
	Conclusion           string   `json:"conclusion"`
	CitedEvidence        []string `json:"cited_evidence"`
	EvidenceVerification *struct {
		Status          string   `json:"status"`
		CheckedCount    int      `json:"checked_count"`
		UnverifiedItems []string `json:"unverified_items"`
		Retries         int      `json:"retries"`
	} `json:"evidence_verification"`
}

// ScoreCase evaluates a single incident outcome purely from persisted Incident,
// SessionNode, ToolArtifact, and IncidentMetrics records.
func ScoreCase(ec EvalCase, outcome CaseOutcome) CaseScore {
	inc := outcome.Incident
	sc := CaseScore{
		Group:            outcome.Group,
		CaseID:           ec.ID,
		Category:         ec.Category,
		IncidentID:       inc.ID,
		Status:           inc.Status,
		ExpectedServices: append([]string(nil), ec.ExpectedRule.ExpectedServices...),
		TimedOut:         outcome.TimedOut,
		DurationMS:       outcome.WallDurationMS,
	}

	if outcome.RunnerError != "" {
		sc.Notes = outcome.RunnerError
	} else if inc.ErrorMessage != "" {
		sc.Notes = inc.ErrorMessage
	}
	if outcome.CleanupError != "" {
		if sc.Notes != "" {
			sc.Notes += "; "
		}
		sc.Notes += "cleanup: " + outcome.CleanupError
	}

	if m := store.ParseMetrics(inc.MetricsJSON); m != nil {
		sc.TotalTokens = m.TotalTokens
		sc.InputTokens = m.InputTokens
		sc.OutputTokens = m.OutputTokens
		sc.CacheTokens = m.CacheTokens
		sc.LLMTurns = m.LLMTurns
		sc.ToolCalls = m.ToolCalls
		if m.TotalDurationMS > 0 {
			sc.DurationMS = m.TotalDurationMS
		}
		sc.HarnessGuardCount = m.HarnessGuardCount
		sc.PhaseGateBlocks = m.PhaseGateBlocks
		sc.DoomLoopCount = m.DoomLoopCount
		sc.DoomLoopBreaks = m.DoomLoopBreaks
		sc.EvidenceRejections = m.EvidenceRejections
		sc.CompactionGuards = m.CompactionGuards
		sc.TruncatedResults = m.TruncatedResults
	} else if inc.TotalTokens > 0 {
		sc.TotalTokens = inc.TotalTokens
	}

	obs := buildObservationIndex(outcome.Nodes, outcome.Artifacts)
	sc.ArtifactOffloaded = len(obs.artifactIDs) > 0
	sc.ArtifactReadCalled = obs.readArtifactCalled
	sc.ForkedBranches = len(obs.nonMainBranches)

	var report parsedReport
	if len(inc.ResultJSON) > 0 {
		_ = json.Unmarshal(inc.ResultJSON, &report)
	}
	sc.SuspectedService = strings.TrimSpace(strings.ToLower(report.SuspectedService))
	sc.CitedEvidenceCount = len(report.CitedEvidence)
	if report.EvidenceVerification != nil {
		sc.VerificationStatus = report.EvidenceVerification.Status
	}

	if inc.Status == store.StatusCompleted {
		reportText := strings.ToLower(strings.Join([]string{
			report.SuspectedService,
			report.RootCause,
			report.Conclusion,
			strings.Join(report.CitedEvidence, " "),
		}, " "))

		sc.RootCauseHit = matchRootCauseService(ec.ExpectedRule, sc.SuspectedService, reportText)
		sc.SignatureHit = matchSignatureKeywords(ec.ExpectedRule.SignatureKeywords, reportText)

		untracedReasons := checkEvidenceGrounding(ec.ExpectedRule, report, obs)
		if len(untracedReasons) > 0 {
			sc.Untraced = true
			sc.UntracedReasons = untracedReasons
		}
	} else {
		// Incomplete/failed/cancelled incidents count as misses and untraced only when they failed to finish.
		if ec.ExpectedRule.RequireEvidence {
			sc.Untraced = true
			sc.UntracedReasons = []string{"incident did not complete: " + nonEmpty(sc.Status, "unknown")}
		}
	}

	return sc
}

type observationIndex struct {
	artifactIDs        map[string]bool
	toolResultCorpus   string
	observedTools      map[string]bool
	toolsByService     map[string]map[string]bool
	readArtifactCalled bool
	nonMainBranches    map[string]bool
}

func buildObservationIndex(nodes []store.SessionNode, artifacts []store.ToolArtifact) observationIndex {
	idx := observationIndex{
		artifactIDs:     make(map[string]bool),
		observedTools:   make(map[string]bool),
		toolsByService:  make(map[string]map[string]bool),
		nonMainBranches: make(map[string]bool),
	}
	var corpus strings.Builder

	for _, a := range artifacts {
		if a.ID != "" {
			idx.artifactIDs[strings.ToLower(a.ID)] = true
		}
		if a.RawContent != "" {
			corpus.WriteString("\n")
			corpus.WriteString(strings.ToLower(a.RawContent))
		}
	}

	for _, n := range nodes {
		if n.BranchName != "" && n.BranchName != "main" {
			idx.nonMainBranches[n.BranchName] = true
		}
		raw := string(n.ContentJSON)
		if raw == "" {
			continue
		}
		switch n.Role {
		case "tool_call":
			var tc struct {
				Tool string          `json:"tool"`
				Args json.RawMessage `json:"args"`
			}
			if json.Unmarshal(n.ContentJSON, &tc) == nil && tc.Tool != "" {
				toolLower := strings.ToLower(tc.Tool)
				idx.observedTools[toolLower] = true
				if toolLower == "read_artifact" {
					idx.readArtifactCalled = true
				}
				var args struct {
					Service string `json:"service"`
				}
				if len(tc.Args) > 0 && json.Unmarshal(tc.Args, &args) == nil && args.Service != "" {
					svc := strings.ToLower(args.Service)
					if idx.toolsByService[svc] == nil {
						idx.toolsByService[svc] = make(map[string]bool)
					}
					idx.toolsByService[svc][toolLower] = true
				}
			}
		case "tool_result":
			corpus.WriteString("\n")
			corpus.WriteString(strings.ToLower(raw))
			var tr struct {
				Tool   string `json:"tool"`
				Result struct {
					ArtifactID string `json:"artifact_id"`
					Offloaded  bool   `json:"offloaded"`
				} `json:"result"`
			}
			if json.Unmarshal(n.ContentJSON, &tr) == nil {
				if tr.Tool != "" {
					idx.observedTools[strings.ToLower(tr.Tool)] = true
				}
				if tr.Result.ArtifactID != "" {
					idx.artifactIDs[strings.ToLower(tr.Result.ArtifactID)] = true
				}
			}
		}
	}
	idx.toolResultCorpus = corpus.String()
	return idx
}

func matchRootCauseService(rule RootCauseRule, suspected, reportText string) bool {
	if rule.RequireAllTargets {
		for _, target := range rule.ExpectedServices {
			t := strings.ToLower(target)
			if !strings.Contains(suspected, t) && !strings.Contains(reportText, t) {
				return false
			}
		}
		return len(rule.ExpectedServices) > 0
	}
	candidates := rule.AcceptableServices
	if len(candidates) == 0 {
		candidates = rule.ExpectedServices
	}
	for _, svc := range candidates {
		s := strings.ToLower(svc)
		if suspected == s || strings.Contains(suspected, s) {
			return true
		}
	}
	return false
}

func matchSignatureKeywords(keywords []string, reportText string) bool {
	if len(keywords) == 0 {
		return true
	}
	for _, kw := range keywords {
		if strings.Contains(reportText, strings.ToLower(kw)) {
			return true
		}
	}
	return false
}

func checkEvidenceGrounding(rule RootCauseRule, report parsedReport, obs observationIndex) []string {
	var reasons []string
	if report.EvidenceVerification != nil {
		if report.EvidenceVerification.Status == "unverified" {
			reasons = append(reasons, "evidence_verifier settled as unverified")
		}
		for _, item := range report.EvidenceVerification.UnverifiedItems {
			reasons = append(reasons, "verifier unverified: "+item)
		}
	}
	if rule.RequireEvidence && len(report.CitedEvidence) == 0 {
		reasons = append(reasons, "missing cited_evidence in final report")
		return reasons
	}

	for _, rawItem := range report.CitedEvidence {
		item := strings.TrimSpace(rawItem)
		if item == "" {
			continue
		}
		// 1. Check artifact ID citations against real persisted artifacts / tool_results.
		for _, m := range artifactRefRe.FindAllStringSubmatch(item, -1) {
			aid := strings.ToLower(m[1])
			if !obs.artifactIDs[aid] {
				reasons = append(reasons, "unobserved artifact citation: "+aid)
			}
		}
		for _, m := range artifactIDRe.FindAllStringSubmatch(item, -1) {
			aid := strings.ToLower(m[1])
			if !obs.artifactIDs[aid] {
				reasons = append(reasons, "unobserved artifact citation: "+aid)
			}
		}
		// 2. Check explicit commit hash citations against real tool outputs.
		for _, m := range commitPrefixRefRe.FindAllStringSubmatch(item, -1) {
			sha := strings.ToLower(m[1])
			if !strings.Contains(obs.toolResultCorpus, sha) {
				reasons = append(reasons, "unobserved commit citation: "+sha)
			}
		}
		// 3. Check service shorthand citations (e.g. order_logs) against actual tool calls.
		if m := svcShorthandRe.FindStringSubmatch(item); m != nil {
			svc := strings.ToLower(m[1])
			kind := strings.ToLower(m[2])
			tools := obs.toolsByService[svc]
			if len(tools) == 0 {
				reasons = append(reasons, "unobserved service citation: "+item)
				continue
			}
			if strings.HasPrefix(kind, "log") && !tools["query_logs"] && !obs.readArtifactCalled {
				reasons = append(reasons, "cited logs without calling query_logs: "+item)
			}
			if strings.HasPrefix(kind, "metric") && !tools["query_metrics"] {
				reasons = append(reasons, "cited metrics without calling query_metrics: "+item)
			}
		}
	}
	return dedupStrings(reasons)
}

func dedupStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

// AggregateGroup computes summary statistics for one evaluation group.
func AggregateGroup(groupName string, scores []CaseScore, noiseSet map[string]bool) GroupSummary {
	sum := GroupSummary{
		Group:      groupName,
		TotalCases: len(scores),
	}
	if len(scores) == 0 {
		return sum
	}
	var (
		totalInput    int
		totalOutput   int
		totalLLMTurns int
		totalTools    int
		totalDurMS    int64
	)
	for _, s := range scores {
		switch s.Status {
		case store.StatusCompleted:
			sum.CompletedCases++
		default:
			sum.FailedCases++
		}
		if s.TimedOut {
			sum.TimedOutCases++
		}
		if s.RootCauseHit {
			sum.RootCauseHits++
		}
		if s.SignatureHit {
			sum.SignatureHits++
		}
		if s.Untraced {
			sum.UntracedCases++
		}
		if noiseSet[s.CaseID] {
			sum.NoiseCases++
			if s.ArtifactReadCalled {
				sum.NoiseArtifactReads++
			}
		}
		sum.TotalTokens += s.TotalTokens
		totalInput += s.InputTokens
		totalOutput += s.OutputTokens
		totalLLMTurns += s.LLMTurns
		totalTools += s.ToolCalls
		totalDurMS += s.DurationMS
		sum.TotalHarnessGuards += s.HarnessGuardCount
		sum.TotalPhaseGateBlocks += s.PhaseGateBlocks
		sum.TotalDoomLoopCount += s.DoomLoopCount
		sum.TotalDoomLoopBreaks += s.DoomLoopBreaks
		sum.TotalEvidenceRejections += s.EvidenceRejections
		sum.TotalCompactionGuards += s.CompactionGuards
		sum.TotalTruncatedResults += s.TruncatedResults
	}

	n := float64(len(scores))
	sum.RootCauseHitRate = float64(sum.RootCauseHits) / n
	sum.SignatureHitRate = float64(sum.SignatureHits) / n
	sum.UntracedRate = float64(sum.UntracedCases) / n
	sum.AvgTotalTokens = float64(sum.TotalTokens) / n
	sum.AvgInputTokens = float64(totalInput) / n
	sum.AvgOutputTokens = float64(totalOutput) / n
	sum.AvgLLMTurns = float64(totalLLMTurns) / n
	sum.AvgToolCalls = float64(totalTools) / n
	sum.AvgDurationMS = float64(totalDurMS) / n
	if sum.NoiseCases > 0 {
		sum.NoiseArtifactReadRate = float64(sum.NoiseArtifactReads) / float64(sum.NoiseCases)
	}
	return sum
}

// ComputeDelta returns (opspi - baseline).
func ComputeDelta(baseline, opspi GroupSummary) *ComparisonDelta {
	return &ComparisonDelta{
		RootCauseHitRateDelta:  opspi.RootCauseHitRate - baseline.RootCauseHitRate,
		SignatureHitRateDelta:  opspi.SignatureHitRate - baseline.SignatureHitRate,
		UntracedRateDelta:      opspi.UntracedRate - baseline.UntracedRate,
		AvgTotalTokensDelta:    opspi.AvgTotalTokens - baseline.AvgTotalTokens,
		AvgDurationMSDelta:     opspi.AvgDurationMS - baseline.AvgDurationMS,
		HarnessGuardsDelta:     opspi.TotalHarnessGuards - baseline.TotalHarnessGuards,
		NoiseArtifactReadDelta: opspi.NoiseArtifactReadRate - baseline.NoiseArtifactReadRate,
	}
}
