package eval

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// EvalReport is the structured JSON/Markdown artifact emitted by the automated evaluation runner.
type EvalReport struct {
	GeneratedAt    string           `json:"generated_at"`
	Mode           string           `json:"mode"`
	SidecarMode    string           `json:"sidecar_mode"`
	ApprovalPolicy string           `json:"approval_policy"`
	CaseCount      int              `json:"case_count"`
	CaseIDs        []string         `json:"case_ids"`
	Baseline       *GroupSummary    `json:"baseline,omitempty"`
	OpsPi          *GroupSummary    `json:"opspi,omitempty"`
	Delta          *ComparisonDelta `json:"delta,omitempty"`
	Results        []CaseScore      `json:"results"`
}

// RenderMarkdown formats an EvalReport as a concise, readable SRE comparison table.
func RenderMarkdown(r EvalReport) string {
	var b strings.Builder
	b.WriteString("# OpsPi A/B 自动化评测报告\n\n")
	fmt.Fprintf(&b, "- **生成时间**：%s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **评测模式**：`%s`（Sidecar：`%s`，审批策略：`%s`）\n", r.Mode, r.SidecarMode, r.ApprovalPolicy)
	fmt.Fprintf(&b, "- **题目数量**：%d\n\n", r.CaseCount)

	if r.SidecarMode == "pi-scripted" || r.SidecarMode == "mock" {
		b.WriteString("> **说明**：当前报告运行于零 Key 脚本化冒烟模式（`" + r.SidecarMode + "`），用于验证评测闭环、单分支/Fork-Join 切换、计量与报告生成链路；真实模型收益请使用 `-sidecar-mode pi` 运行。\n\n")
	}

	b.WriteString("## 1. 汇总指标对比\n\n")
	switch {
	case r.Baseline != nil && r.OpsPi != nil:
		b.WriteString("| 指标 | Vanilla Pi 基线（单分支 + 无 Harness） | OpsPi 完整版（Fork-Join + Harness） | 差值（OpsPi - 基线） |\n")
		b.WriteString("| :--- | ---: | ---: | ---: |\n")
		d := r.Delta
		if d == nil {
			d = ComputeDelta(*r.Baseline, *r.OpsPi)
		}
		fmt.Fprintf(&b, "| 完成用例 / 总数 | %d / %d | %d / %d | %+d |\n",
			r.Baseline.CompletedCases, r.Baseline.TotalCases, r.OpsPi.CompletedCases, r.OpsPi.TotalCases,
			r.OpsPi.CompletedCases-r.Baseline.CompletedCases)
		fmt.Fprintf(&b, "| 根因命中率（服务定位） | %.1f%% (%d/%d) | %.1f%% (%d/%d) | %+.1f pp |\n",
			r.Baseline.RootCauseHitRate*100, r.Baseline.RootCauseHits, r.Baseline.TotalCases,
			r.OpsPi.RootCauseHitRate*100, r.OpsPi.RootCauseHits, r.OpsPi.TotalCases,
			d.RootCauseHitRateDelta*100)
		fmt.Fprintf(&b, "| 故障特征命中率 | %.1f%% (%d/%d) | %.1f%% (%d/%d) | %+.1f pp |\n",
			r.Baseline.SignatureHitRate*100, r.Baseline.SignatureHits, r.Baseline.TotalCases,
			r.OpsPi.SignatureHitRate*100, r.OpsPi.SignatureHits, r.OpsPi.TotalCases,
			d.SignatureHitRateDelta*100)
		fmt.Fprintf(&b, "| 未溯源 / 幻觉率 | %.1f%% (%d/%d) | %.1f%% (%d/%d) | %+.1f pp |\n",
			r.Baseline.UntracedRate*100, r.Baseline.UntracedCases, r.Baseline.TotalCases,
			r.OpsPi.UntracedRate*100, r.OpsPi.UntracedCases, r.OpsPi.TotalCases,
			d.UntracedRateDelta*100)
		fmt.Fprintf(&b, "| 噪音题 Artifact 回读率 | %.1f%% (%d/%d) | %.1f%% (%d/%d) | %+.1f pp |\n",
			r.Baseline.NoiseArtifactReadRate*100, r.Baseline.NoiseArtifactReads, r.Baseline.NoiseCases,
			r.OpsPi.NoiseArtifactReadRate*100, r.OpsPi.NoiseArtifactReads, r.OpsPi.NoiseCases,
			d.NoiseArtifactReadDelta*100)
		fmt.Fprintf(&b, "| 平均 Token 消耗 | %.0f | %.0f | %+.0f |\n",
			r.Baseline.AvgTotalTokens, r.OpsPi.AvgTotalTokens, d.AvgTotalTokensDelta)
		fmt.Fprintf(&b, "| 平均 LLM 轮次 / 工具调用 | %.1f / %.1f | %.1f / %.1f | %+.1f / %+.1f |\n",
			r.Baseline.AvgLLMTurns, r.Baseline.AvgToolCalls,
			r.OpsPi.AvgLLMTurns, r.OpsPi.AvgToolCalls,
			r.OpsPi.AvgLLMTurns-r.Baseline.AvgLLMTurns,
			r.OpsPi.AvgToolCalls-r.Baseline.AvgToolCalls)
		fmt.Fprintf(&b, "| 平均排障耗时（MTTR） | %.0f ms | %.0f ms | %+.0f ms |\n",
			r.Baseline.AvgDurationMS, r.OpsPi.AvgDurationMS, d.AvgDurationMSDelta)
		fmt.Fprintf(&b, "| Harness 拦截与纠偏总数 | %d | %d | %+d |\n",
			r.Baseline.TotalHarnessGuards, r.OpsPi.TotalHarnessGuards, d.HarnessGuardsDelta)
	case r.Baseline != nil:
		writeSingleGroupSummary(&b, "Vanilla Pi 基线（单分支 + 无 Harness）", *r.Baseline)
	case r.OpsPi != nil:
		writeSingleGroupSummary(&b, "OpsPi 完整版（Fork-Join + Harness）", *r.OpsPi)
	}

	b.WriteString("\n## 2. Harness 护栏拦截与纠偏明细\n\n")
	b.WriteString("| 组别 | 护栏总计 | Phase-Gate 拦截 | Doom-Loop 纠偏/熔断 | 证据驳回重试 | 压缩保护 | 截断保护 |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, g := range []*GroupSummary{r.Baseline, r.OpsPi} {
		if g == nil {
			continue
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d / %d | %d | %d | %d |\n",
			g.Group, g.TotalHarnessGuards, g.TotalPhaseGateBlocks,
			g.TotalDoomLoopCount, g.TotalDoomLoopBreaks,
			g.TotalEvidenceRejections, g.TotalCompactionGuards, g.TotalTruncatedResults)
	}

	b.WriteString("\n## 3. 逐题明细\n\n")
	b.WriteString("| 组别 | 场景 ID | 类别 | 状态 | 预期服务 | 判定服务 | 命中 | 未溯源 | Artifact 回读 | Tokens | MTTR(ms) | 分支数 | 护栏 |\n")
	b.WriteString("| :--- | :--- | :--- | :--- | :--- | :--- | :---: | :---: | :---: | ---: | ---: | ---: | ---: |\n")
	for _, s := range r.Results {
		artCell := "-"
		if s.ArtifactOffloaded || s.ArtifactReadCalled {
			artCell = fmt.Sprintf("%s/%s", yn(s.ArtifactOffloaded), yn(s.ArtifactReadCalled))
		}
		fmt.Fprintf(&b, "| %s | `%s` | %s | %s | %s | %s | %s | %s | %s | %d | %d | %d | %d |\n",
			s.Group, s.CaseID, s.Category, nonEmpty(s.Status, "unknown"),
			strings.Join(s.ExpectedServices, ","), nonEmpty(s.SuspectedService, "-"),
			yn(s.RootCauseHit), yn(s.Untraced), artCell,
			s.TotalTokens, s.DurationMS, s.ForkedBranches, s.HarnessGuardCount)
	}

	return b.String()
}

func writeSingleGroupSummary(b *strings.Builder, label string, g GroupSummary) {
	fmt.Fprintf(b, "| 指标 | %s |\n", label)
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(b, "| 完成用例 / 总数 | %d / %d |\n", g.CompletedCases, g.TotalCases)
	fmt.Fprintf(b, "| 根因命中率（服务定位） | %.1f%% (%d/%d) |\n", g.RootCauseHitRate*100, g.RootCauseHits, g.TotalCases)
	fmt.Fprintf(b, "| 故障特征命中率 | %.1f%% (%d/%d) |\n", g.SignatureHitRate*100, g.SignatureHits, g.TotalCases)
	fmt.Fprintf(b, "| 未溯源 / 幻觉率 | %.1f%% (%d/%d) |\n", g.UntracedRate*100, g.UntracedCases, g.TotalCases)
	fmt.Fprintf(b, "| 噪音题 Artifact 回读率 | %.1f%% (%d/%d) |\n", g.NoiseArtifactReadRate*100, g.NoiseArtifactReads, g.NoiseCases)
	fmt.Fprintf(b, "| 平均 Token 消耗 | %.0f |\n", g.AvgTotalTokens)
	fmt.Fprintf(b, "| 平均 LLM 轮次 / 工具调用 | %.1f / %.1f |\n", g.AvgLLMTurns, g.AvgToolCalls)
	fmt.Fprintf(b, "| 平均排障耗时（MTTR） | %.0f ms |\n", g.AvgDurationMS)
	fmt.Fprintf(b, "| Harness 拦截与纠偏总数 | %d |\n", g.TotalHarnessGuards)
}

func yn(v bool) string {
	if v {
		return "Y"
	}
	return "N"
}

// WriteReports writes Markdown and/or JSON report files when paths are non-empty.
func WriteReports(report EvalReport, mdPath, jsonPath string) error {
	if strings.TrimSpace(mdPath) != "" {
		if err := os.MkdirAll(filepath.Dir(mdPath), 0o755); err != nil {
			return fmt.Errorf("mkdir for markdown report: %w", err)
		}
		if err := os.WriteFile(mdPath, []byte(RenderMarkdown(report)), 0o644); err != nil {
			return fmt.Errorf("write markdown report: %w", err)
		}
	}
	if strings.TrimSpace(jsonPath) != "" {
		if err := os.MkdirAll(filepath.Dir(jsonPath), 0o755); err != nil {
			return fmt.Errorf("mkdir for json report: %w", err)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal json report: %w", err)
		}
		if err := os.WriteFile(jsonPath, append(data, '\n'), 0o644); err != nil {
			return fmt.Errorf("write json report: %w", err)
		}
	}
	return nil
}
