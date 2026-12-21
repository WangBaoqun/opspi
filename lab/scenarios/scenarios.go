package scenarios

import (
	"sort"
	"strings"
)

// Category constants for grouping AIOps drill scenarios.
const (
	CategoryBasic         = "basic"
	CategoryCascade       = "cascade"
	CategoryArtifactNoise = "artifact_noise"
	CategoryRedHerring    = "red_herring"
	CategoryMultiBranch   = "multi_branch"
	CategorySlowProbe     = "slow_probe"
	CategoryIntermittent  = "intermittent"
)

// AllServices lists the three lab microservices in upstream-to-downstream order.
var AllServices = []string{"gateway", "order", "inventory"}

// Scenario describes a deterministic, zero-leakage fault drill on the 3-service lab.
// This metadata is used only by the control plane, chaos CLI, and tests — never by
// labd's /healthz, /debug/metrics, or /debug/logs responses.
type Scenario struct {
	Name        string   `json:"name"`
	Category    string   `json:"category"`
	Title       string   `json:"title"`
	Targets     []string `json:"targets"`
	Entry       string   `json:"entry"`
	Severity    string   `json:"severity"`
	AlertName   string   `json:"alert_name"`
	Summary     string   `json:"summary"`
	ExpectNoise bool     `json:"expect_noise,omitempty"`
}

// TargetString returns a compact comma-separated target representation.
func (s Scenario) TargetString() string {
	return strings.Join(s.Targets, ",")
}

// TargetsService reports whether the scenario injects behavior on svc.
func (s Scenario) TargetsService(svc string) bool {
	for _, t := range s.Targets {
		if t == svc {
			return true
		}
	}
	return false
}

var catalog = []Scenario{
	// Group A: Base single-point scenarios (5)
	{
		Name:      "slow_sql",
		Category:  CategoryBasic,
		Title:     "Order 慢 SQL",
		Targets:   []string{"order"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "CheckoutHighLatency",
		Summary:   "POST /api/checkout P99 延迟 > 1.5s，下游出现慢查询阻塞",
	},
	{
		Name:      "code_500",
		Category:  CategoryBasic,
		Title:     "Order 500 崩溃",
		Targets:   []string{"order"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "CheckoutHTTP500Spike",
		Summary:   "POST /api/checkout 5xx 错误率飙升，下游请求触发内部异常",
	},
	{
		Name:      "conn_pool",
		Category:  CategoryBasic,
		Title:     "Order 连接池耗尽",
		Targets:   []string{"order"},
		Entry:     "order",
		Severity:  "P1",
		AlertName: "OrderDBPoolExhausted",
		Summary:   "order 服务请求大量排队并返回 503，疑似数据库资源饱和",
	},
	{
		Name:      "redis_timeout",
		Category:  CategoryBasic,
		Title:     "Inventory Redis 超时",
		Targets:   []string{"inventory"},
		Entry:     "inventory",
		Severity:  "P1",
		AlertName: "InventoryRedisTimeout",
		Summary:   "结账链路出现 504 且耗时 > 1.2s，下游库存扣减响应超时",
	},
	{
		Name:      "bad_config",
		Category:  CategoryBasic,
		Title:     "Gateway 错误配置",
		Targets:   []string{"gateway"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "GatewayBadConfig504",
		Summary:   "gateway 上游调用立即超时返回 504，未成功到达下游服务",
	},

	// Group B: Multi-hop cascading faults (3)
	{
		Name:      "cascade_retry_storm",
		Category:  CategoryCascade,
		Title:     "多跳重试风暴与熔断",
		Targets:   []string{"gateway", "order", "inventory"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "CheckoutCircuitBreakerOpen",
		Summary:   "gateway 熔断器打开返回 503，order 与 inventory 均出现大量异常",
	},
	{
		Name:      "cascade_pool_saturation",
		Category:  CategoryCascade,
		Title:     "下游慢响应拖垮上游连接池",
		Targets:   []string{"order", "inventory"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "OrderPoolSaturationCascade",
		Summary:   "order 突发 503 池耗尽，但需跨跳核查下游延迟与 GC 抖动",
	},
	{
		Name:      "cascade_tls_expiry",
		Category:  CategoryCascade,
		Title:     "跨跳 mTLS 证书过期",
		Targets:   []string{"gateway", "order"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "GatewayUpstreamTLSFailure",
		Summary:   "gateway 调用 order 持续 502，需区分网络故障与握手证书异常",
	},

	// Group C: High-noise logs triggering >2KB Artifact offloading (3)
	{
		Name:        "noisy_log_oom",
		Category:    CategoryArtifactNoise,
		Title:       "大噪音日志掩埋 Order OOM",
		Targets:     []string{"order"},
		Entry:       "gateway",
		Severity:    "P0",
		AlertName:   "OrderCrashUnderLogBurst",
		Summary:     "order 日志暴增并触发 500，关键堆栈被大量心跳噪音掩埋",
		ExpectNoise: true,
	},
	{
		Name:        "noisy_log_deadlock",
		Category:    CategoryArtifactNoise,
		Title:       "大噪音日志掩埋 Inventory 死锁",
		Targets:     []string{"inventory"},
		Entry:       "gateway",
		Severity:    "P1",
		AlertName:   "InventoryFailureUnderLogBurst",
		Summary:     "库存扣减失败返回 500，底层存储日志超过内联阈值需分片回读",
		ExpectNoise: true,
	},
	{
		Name:        "noisy_log_dns_flap",
		Category:    CategoryArtifactNoise,
		Title:       "大噪音日志掩埋 Gateway DNS 抖动",
		Targets:     []string{"gateway"},
		Entry:       "gateway",
		Severity:    "P0",
		AlertName:   "GatewayBadGatewayLogBurst",
		Summary:     "gateway 出现 502 且日志体积超过 2KB，需回读中间段定位解析异常",
		ExpectNoise: true,
	},

	// Group D: Misleading recent deploy / red herring commit (3)
	{
		Name:      "red_herring_deploy",
		Category:  CategoryRedHerring,
		Title:     "假凶手发布干扰 (Redis 只读)",
		Targets:   []string{"gateway", "inventory"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "Checkout503AfterGatewayDeploy",
		Summary:   "gateway 刚发布 f8c2a19 后全链路 503，需证伪表象变更并定位真实下游异常",
	},
	{
		Name:      "red_herring_hotkey",
		Category:  CategoryRedHerring,
		Title:     "假凶手发布干扰 (热点 Key)",
		Targets:   []string{"order", "inventory"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "CheckoutSaturatedAfterOrderChange",
		Summary:   "order 变更 3a7f6c1 后出现告警与 503，需交叉比对库存缓存热点证据",
	},
	{
		Name:      "red_herring_config_drift",
		Category:  CategoryRedHerring,
		Title:     "假凶手发布干扰 (带外限流漂移)",
		Targets:   []string{"gateway", "order"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "CheckoutRateLimit429Spike",
		Summary:   "order 发布后大量请求返回 429，需排查是否存在带外动态配置覆盖",
	},

	// Group E: Multi-branch concurrent anomalies (2)
	{
		Name:      "multi_branch_dual_5xx",
		Category:  CategoryMultiBranch,
		Title:     "双分支并发 5xx 故障",
		Targets:   []string{"order", "inventory"},
		Entry:     "gateway",
		Severity:  "P0",
		AlertName: "CheckoutDualServiceFailure",
		Summary:   "单次结账链路同时暴露 order 与 inventory 两处独立 5xx 根因",
	},
	{
		Name:      "multi_branch_split_latency",
		Category:  CategoryMultiBranch,
		Title:     "双分支叠加慢延迟",
		Targets:   []string{"gateway", "inventory"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "CheckoutAdditiveLatencyHigh",
		Summary:   "结账无报错但总耗时接近 500ms，需同时归因入口与下游两端瓶颈",
	},

	// Group F: Slow tool / read-only probe timeout (2)
	{
		Name:      "slow_probe_metrics",
		Category:  CategorySlowProbe,
		Title:     "慢指标探测超时",
		Targets:   []string{"order"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "OrderMetricsScrapeTimeout",
		Summary:   "结账延迟升高且 order 指标接口响应极慢，需区分业务故障与采集锁竞争",
	},
	{
		Name:      "slow_probe_logs",
		Category:  CategorySlowProbe,
		Title:     "慢日志探测超时",
		Targets:   []string{"inventory"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "InventoryLogProbeTimeout",
		Summary:   "库存接口返回 503 且日志查询出现背压延迟，考验慢只读工具容错",
	},

	// Group G: Intermittent errors / flapping & jitter (2)
	{
		Name:      "intermittent_502_flap",
		Category:  CategoryIntermittent,
		Title:     "间歇性 502 抖动",
		Targets:   []string{"order"},
		Entry:     "gateway",
		Severity:  "P1",
		AlertName: "CheckoutIntermittent502",
		Summary:   "结账请求在 200 与 502 间交替抖动，单次探测易误判为已恢复",
	},
	{
		Name:      "intermittent_latency_jitter",
		Category:  CategoryIntermittent,
		Title:     "间歇性尾延迟尖刺",
		Targets:   []string{"inventory"},
		Entry:     "gateway",
		Severity:  "P2",
		AlertName: "InventoryTailLatencyJitter",
		Summary:   "库存扣减无 5xx 报错但呈双峰延迟分布，需多次采样识别间歇尖刺",
	},
}

var byName = func() map[string]Scenario {
	m := make(map[string]Scenario, len(catalog))
	for _, s := range catalog {
		m[s.Name] = s
	}
	return m
}()

// List returns a copy of all supported fault scenarios in catalog order.
func List() []Scenario {
	out := make([]Scenario, len(catalog))
	for i, s := range catalog {
		s.Targets = append([]string(nil), s.Targets...)
		out[i] = s
	}
	return out
}

// Names returns all scenario names in catalog order.
func Names() []string {
	out := make([]string, len(catalog))
	for i, s := range catalog {
		out[i] = s.Name
	}
	return out
}

// Lookup finds a scenario by normalized name.
func Lookup(name string) (Scenario, bool) {
	key := strings.TrimSpace(strings.ToLower(name))
	s, ok := byName[key]
	if !ok {
		return Scenario{}, false
	}
	s.Targets = append([]string(nil), s.Targets...)
	return s, true
}

// IsValidForService reports whether name is "reset" or a scenario targeting svc.
func IsValidForService(name, svc string) bool {
	key := strings.TrimSpace(strings.ToLower(name))
	if key == "reset" || key == "" {
		return true
	}
	s, ok := byName[key]
	if !ok {
		return false
	}
	return s.TargetsService(svc)
}

// Categories returns the distinct scenario categories sorted alphabetically.
func Categories() []string {
	seen := make(map[string]bool)
	var out []string
	for _, s := range catalog {
		if !seen[s.Category] {
			seen[s.Category] = true
			out = append(out, s.Category)
		}
	}
	sort.Strings(out)
	return out
}
