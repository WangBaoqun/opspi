package eval

import (
	"fmt"
	"sort"
	"strings"

	"github.com/opspi/opspi/lab/scenarios"
)

// FaultCommand defines how a drill scenario is injected and triggered on the lab.
type FaultCommand struct {
	Fault           string   `json:"fault"`
	Targets         []string `json:"targets"`
	TriggerCheckout bool     `json:"trigger_checkout"`
	CheckoutCalls   int      `json:"checkout_calls"`
}

// RootCauseRule defines deterministic, zero-leakage grading criteria for one scenario.
type RootCauseRule struct {
	ExpectedServices    []string `json:"expected_services"`
	AcceptableServices  []string `json:"acceptable_services,omitempty"`
	RequireAllTargets   bool     `json:"require_all_targets,omitempty"`
	FaultCategory       string   `json:"fault_category"`
	SignatureKeywords   []string `json:"signature_keywords"`
	RequireEvidence     bool     `json:"require_evidence"`
	RequireArtifactRead bool     `json:"require_artifact_read,omitempty"`
	Notes               string   `json:"notes,omitempty"`
}

// CleanupAction defines the expected post-case reset action on the lab.
type CleanupAction struct {
	Fault    string   `json:"fault"`
	Services []string `json:"services"`
}

// EvalCase binds a lab scenario to its alert input, fault injection instruction,
// root-cause grading rule, and cleanup action.
type EvalCase struct {
	ID            string        `json:"id"`
	Category      string        `json:"category"`
	Title         string        `json:"title"`
	AlertName     string        `json:"alert_name"`
	EntryService  string        `json:"entry_service"`
	Severity      string        `json:"severity"`
	Summary       string        `json:"summary"`
	ExpectNoise   bool          `json:"expect_noise,omitempty"`
	FaultCommand  FaultCommand  `json:"fault_command"`
	ExpectedRule  RootCauseRule `json:"expected_rule"`
	CleanupAction CleanupAction `json:"cleanup_action"`
}

type ruleSpec struct {
	expectedServices   []string
	acceptableServices []string
	requireAllTargets  bool
	keywords           []string
	checkoutCalls      int
	notes              string
}

// scenarioRuleSpecs defines root-cause expectations for every scenario in lab/scenarios.
// Keep expectedServices and keywords aligned with the real symptoms emitted by labd.
var scenarioRuleSpecs = map[string]ruleSpec{
	// Group A: Base single-point scenarios (5)
	"slow_sql": {
		expectedServices: []string{"order"},
		keywords:         []string{"slow query", "idx_user_status", "slow_sql", "sql", "1502", "latency"},
		notes:            "order 缺失索引 idx_user_status 引发慢 SQL",
	},
	"code_500": {
		expectedServices: []string{"order"},
		keywords:         []string{"panic", "nil pointer", "a1b2c3d", "handler.go", "500"},
		notes:            "order handler 空指针 panic（commit a1b2c3d）",
	},
	"conn_pool": {
		expectedServices: []string{"order"},
		keywords:         []string{"pool", "exhausted", "connection", "wait_queue", "503"},
		notes:            "order 数据库连接池耗尽",
	},
	"redis_timeout": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"redis", "timeout", "1200", "504", "stock:sku"},
		notes:            "inventory Redis 扣减超时",
	},
	"bad_config": {
		expectedServices: []string{"gateway"},
		keywords:         []string{"timeout", "misconfigured", "5ms", "config", "504"},
		notes:            "gateway 上游超时错误配置为 5ms",
	},

	// Group B: Multi-hop cascading faults (3)
	"cascade_retry_storm": {
		expectedServices:   []string{"inventory"},
		acceptableServices: []string{"inventory", "order", "gateway"},
		keywords:           []string{"lock wait", "retry", "circuit breaker", "contention", "sku_stock"},
		notes:              "inventory 行锁超时经 order 3 次同步重试放大并触发 gateway 熔断",
	},
	"cascade_pool_saturation": {
		expectedServices:   []string{"inventory"},
		acceptableServices: []string{"inventory", "order"},
		keywords:           []string{"gc pause", "pool", "saturated", "downstream", "340"},
		notes:              "inventory GC 停顿拖慢下游 RPC，导致 order 持有事务的连接池打满",
	},
	"cascade_tls_expiry": {
		expectedServices:   []string{"order"},
		acceptableServices: []string{"order", "gateway"},
		keywords:           []string{"certificate", "expired", "x509", "tls", "mtls"},
		notes:              "order mTLS 叶子证书过期引发 gateway 调用 502",
	},

	// Group C: High-noise logs triggering >2KB Artifact offloading (3)
	"noisy_log_oom": {
		expectedServices: []string{"order"},
		keywords:         []string{"out of memory", "oom", "heap", "1920", "invoice_pdf_exporter"},
		notes:            "大噪音日志掩埋 order invoice_pdf_exporter OOM 堆栈",
	},
	"noisy_log_deadlock": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"deadlock", "1213", "idx_warehouse_sku", "e7c42f1"},
		notes:            "大噪音日志掩埋 inventory MySQL 1213 死锁",
	},
	"noisy_log_dns_flap": {
		expectedServices: []string{"gateway"},
		keywords:         []string{"dns", "servfail", "coredns", "lookup", "udp timeout"},
		notes:            "大噪音日志掩埋 gateway CoreDNS 解析超时",
	},

	// Group D: Misleading recent deploy / red herring commit (3)
	"red_herring_deploy": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"readonly", "read only", "replica", "redis", "0a8b5d3"},
		notes:            "证伪 gateway f8c2a19，真实根因是 inventory Redis 只读副本",
	},
	"red_herring_hotkey": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"hotkey", "sku-flash-01", "cache", "48200", "940"},
		notes:            "证伪 order 3a7f6c1，真实根因是 inventory 缓存热点 Key 饱和",
	},
	"red_herring_config_drift": {
		expectedServices: []string{"gateway"},
		keywords:         []string{"rate_limit", "rate limit", "consul", "override", "429"},
		notes:            "证伪 order 7e3a5f6，真实根因是 gateway Consul 带外限流漂移",
	},

	// Group E: Multi-branch concurrent anomalies (2)
	"multi_branch_dual_5xx": {
		expectedServices:  []string{"order", "inventory"},
		requireAllTargets: true,
		keywords:          []string{"nan", "discount_ratio", "1f7d3a9", "resourceexhausted", "warehouse-sync"},
		notes:             "order (NaN 序列化失败) 与 inventory (warehouse-sync 配额耗尽) 双根因",
	},
	"multi_branch_split_latency": {
		expectedServices:  []string{"gateway", "inventory"},
		requireAllTargets: true,
		keywords:          []string{"event loop", "cpu_quota", "gzip", "stock_ledger", "6c3e9a4"},
		notes:             "gateway 事件循环卡顿与 inventory 批量扫描延迟叠加",
	},

	// Group F: Slow tool / read-only probe timeout (2)
	"slow_probe_metrics": {
		expectedServices: []string{"order"},
		keywords:         []string{"mutex", "prometheus", "scrape", "1720", "contention"},
		notes:            "order Prometheus 指标采集锁竞争导致慢探测",
	},
	"slow_probe_logs": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"audit sink", "buffer full", "4096", "4d2a1b7", "queue"},
		notes:            "inventory 日志查询慢背压且审计缓冲区已满",
	},

	// Group G: Intermittent errors / flapping & jitter (2)
	"intermittent_502_flap": {
		expectedServices: []string{"order"},
		keywords:         []string{"connection reset", "ephemeral port", "28140", "502"},
		checkoutCalls:    2,
		notes:            "order 间歇性 502（需多次请求暴露奇数次连接重置）",
	},
	"intermittent_latency_jitter": {
		expectedServices: []string{"inventory"},
		keywords:         []string{"gc spike", "minor gc", "stop-the-world", "352", "heap"},
		checkoutCalls:    2,
		notes:            "inventory 间歇性 GC 尾延迟尖刺（需多次请求暴露双峰分布）",
	},
}

// BuildDataset constructs the full evaluation benchmark directly from lab/scenarios.List().
// It fails loudly if any scenario lacks a root-cause rule so dataset and lab stay strictly in sync.
func BuildDataset() ([]EvalCase, error) {
	all := scenarios.List()
	cases := make([]EvalCase, 0, len(all))
	for _, sc := range all {
		spec, ok := scenarioRuleSpecs[sc.Name]
		if !ok {
			return nil, fmt.Errorf("scenario %q is missing an evaluation rule spec in eval/dataset.go", sc.Name)
		}
		calls := spec.checkoutCalls
		if calls <= 0 {
			calls = 1
		}
		acceptable := spec.acceptableServices
		if len(acceptable) == 0 {
			acceptable = append([]string(nil), spec.expectedServices...)
		} else {
			acceptable = append([]string(nil), acceptable...)
		}
		cases = append(cases, EvalCase{
			ID:           sc.Name,
			Category:     sc.Category,
			Title:        sc.Title,
			AlertName:    sc.AlertName,
			EntryService: sc.Entry,
			Severity:     sc.Severity,
			Summary:      sc.Summary,
			ExpectNoise:  sc.ExpectNoise,
			FaultCommand: FaultCommand{
				Fault:           sc.Name,
				Targets:         append([]string(nil), sc.Targets...),
				TriggerCheckout: true,
				CheckoutCalls:   calls,
			},
			ExpectedRule: RootCauseRule{
				ExpectedServices:    append([]string(nil), spec.expectedServices...),
				AcceptableServices:  acceptable,
				RequireAllTargets:   spec.requireAllTargets,
				FaultCategory:       sc.Category,
				SignatureKeywords:   append([]string(nil), spec.keywords...),
				RequireEvidence:     true,
				RequireArtifactRead: sc.ExpectNoise,
				Notes:               spec.notes,
			},
			CleanupAction: CleanupAction{
				Fault:    "reset",
				Services: append([]string(nil), scenarios.AllServices...),
			},
		})
	}
	return cases, nil
}

// FilterCases filters the benchmark dataset by comma-separated scenario names or "category:<name>" selectors,
// then optionally truncates to limit (> 0).
func FilterCases(all []EvalCase, expr string, limit int) ([]EvalCase, error) {
	expr = strings.TrimSpace(expr)
	var out []EvalCase
	if expr == "" {
		out = append([]EvalCase(nil), all...)
	} else {
		tokens := strings.Split(expr, ",")
		wantNames := make(map[string]bool)
		wantCategories := make(map[string]bool)
		for _, tok := range tokens {
			t := strings.TrimSpace(strings.ToLower(tok))
			if t == "" {
				continue
			}
			if strings.HasPrefix(t, "category:") {
				cat := strings.TrimSpace(strings.TrimPrefix(t, "category:"))
				if cat != "" {
					wantCategories[cat] = true
				}
			} else {
				wantNames[t] = true
			}
		}
		matchedNames := make(map[string]bool)
		matchedCategories := make(map[string]bool)
		for _, ec := range all {
			if wantNames[strings.ToLower(ec.ID)] {
				out = append(out, ec)
				matchedNames[strings.ToLower(ec.ID)] = true
				continue
			}
			if wantCategories[strings.ToLower(ec.Category)] {
				out = append(out, ec)
				matchedCategories[strings.ToLower(ec.Category)] = true
			}
		}
		var unknown []string
		for name := range wantNames {
			if !matchedNames[name] {
				unknown = append(unknown, name)
			}
		}
		for cat := range wantCategories {
			if !matchedCategories[cat] {
				unknown = append(unknown, "category:"+cat)
			}
		}
		sort.Strings(unknown)
		if len(unknown) > 0 {
			return nil, fmt.Errorf("unknown eval selector(s): %s", strings.Join(unknown, ", "))
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
