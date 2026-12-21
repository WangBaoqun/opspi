package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/opspi/opspi/lab/scenarios"
)

const (
	maxLogLines    = 160
	slowProbeDelay = 1700 * time.Millisecond
)

type serviceState struct {
	name     string
	addr     string
	mu       sync.RWMutex
	fault    string
	logs     []string
	reqCount atomic.Int64
	errCount atomic.Int64
	totalMs  atomic.Int64
	seq      atomic.Int64
}

func (s *serviceState) appendLog(level, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	line := fmt.Sprintf("%s [%s] [%s] %s", time.Now().Format(time.RFC3339), level, s.name, msg)
	s.logs = append(s.logs, line)
	if len(s.logs) > maxLogLines {
		s.logs = s.logs[len(s.logs)-maxLogLines:]
	}
}

// appendNoiseBurst emits realistic structured INFO lines burying rootCauseErr in the middle
// so the total /debug/logs payload exceeds the 2KB inline threshold while keeping the first
// 400 bytes purely benign noise.
func (s *serviceState) appendNoiseBurst(prefixLines, suffixLines int, rootCauseLevel, rootCauseMsg, component string) {
	for i := 0; i < prefixLines; i++ {
		s.appendLog("INFO", fmt.Sprintf(
			"heartbeat worker=pool-%02d trace_id=tr-%s-%04d component=%s req_bytes=%d resp_bytes=%d queue_depth=%d status=ok",
			(i%8)+1, s.name[:3], i+1, component, 480+(i*13)%320, 1120+(i*17)%512, i%4,
		))
	}
	s.appendLog(rootCauseLevel, rootCauseMsg)
	for i := 0; i < suffixLines; i++ {
		idx := prefixLines + i + 1
		s.appendLog("INFO", fmt.Sprintf(
			"heartbeat worker=pool-%02d trace_id=tr-%s-%04d component=%s req_bytes=%d resp_bytes=%d queue_depth=%d status=ok",
			(idx%8)+1, s.name[:3], idx, component, 480+(idx*13)%320, 1120+(idx*17)%512, idx%4,
		))
	}
}

func (s *serviceState) getFault() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.fault
}

func (s *serviceState) setFault(f string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f == "reset" || f == "" {
		s.fault = ""
	} else {
		s.fault = f
	}
	// Reset runtime state on every reset or scenario switch to prevent stale residue.
	s.logs = nil
	s.reqCount.Store(0)
	s.errCount.Store(0)
	s.totalMs.Store(0)
	s.seq.Store(0)
}

func (s *serviceState) mountCommonRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"service": s.name, "status": "ok"})
	})
	mux.HandleFunc("GET /debug/metrics", func(w http.ResponseWriter, _ *http.Request) {
		if s.name == "order" && s.getFault() == "slow_probe_metrics" {
			time.Sleep(slowProbeDelay)
		}
		reqs := s.reqCount.Load()
		var avgMs float64
		if reqs > 0 {
			avgMs = float64(s.totalMs.Load()) / float64(reqs)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service":        s.name,
			"request_count":  reqs,
			"error_count":    s.errCount.Load(),
			"avg_latency_ms": avgMs,
		})
	})
	mux.HandleFunc("GET /debug/logs", func(w http.ResponseWriter, _ *http.Request) {
		if s.name == "inventory" && s.getFault() == "slow_probe_logs" {
			time.Sleep(slowProbeDelay)
		}
		s.mu.RLock()
		cp := append([]string(nil), s.logs...)
		s.mu.RUnlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"service": s.name, "logs": cp})
	})
	mux.HandleFunc("POST /debug/fault", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Fault string `json:"fault"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !scenarios.IsValidForService(body.Fault, s.name) {
			http.Error(w, fmt.Sprintf("unsupported fault %q for service %s", body.Fault, s.name), http.StatusBadRequest)
			return
		}
		s.setFault(body.Fault)
		_ = json.NewEncoder(w).Encode(map[string]any{"service": s.name, "active_fault": s.getFault()})
	})
}

func newGatewayHandler(s *serviceState, orderURL string) http.Handler {
	mux := http.NewServeMux()
	s.mountCommonRoutes(mux)
	client := &http.Client{Timeout: 3 * time.Second}

	mux.HandleFunc("/api/checkout", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.reqCount.Add(1)
		defer func() { s.totalMs.Add(time.Since(start).Milliseconds()) }()

		fault := s.getFault()
		switch fault {
		case "bad_config":
			s.errCount.Add(1)
			s.appendLog("ERROR", "upstream timeout misconfigured to 5ms; Bearer sk-demo-secret-12345 rejected")
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
			return
		case "noisy_log_dns_flap":
			s.errCount.Add(1)
			s.appendNoiseBurst(
				20, 22,
				"ERROR",
				"lookup order.prod.svc on 10.96.0.10:53: read udp timeout (coredns SERVFAIL burst=14 ndots=5)",
				"dns-resolver",
			)
			http.Error(w, "upstream service unreachable", http.StatusBadGateway)
			return
		case "multi_branch_split_latency":
			time.Sleep(220 * time.Millisecond)
			s.appendLog("WARN", "event loop stall 221ms cpu_quota_throttled=68% gzip_level=9 response_encode=checkout")
		case "red_herring_deploy":
			s.appendLog("WARN", "structured access-log sampling rate changed to 20% commit=f8c2a19 overhead_ms=2")
		}

		resp, err := client.Get(orderURL)
		if err != nil {
			s.errCount.Add(1)
			s.appendLog("ERROR", "call order service failed: "+err.Error())
			http.Error(w, "upstream order failed: "+err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)

		if fault == "red_herring_config_drift" {
			s.errCount.Add(1)
			s.appendLog("ERROR", "dynamic route override rejected request: rate_limit_rpm=10 source=consul_kv/prod/checkout override_by=ops-manual")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		if resp.StatusCode >= 500 {
			s.errCount.Add(1)
			switch fault {
			case "cascade_retry_storm":
				s.appendLog("ERROR", fmt.Sprintf("circuit breaker state=open upstream=order consecutive_failures=12 retry_budget_exhausted last_status=%d", resp.StatusCode))
			case "cascade_tls_expiry":
				s.appendLog("ERROR", fmt.Sprintf("upstream TLS handshake failure calling order.prod.svc: %s", string(body)))
			default:
				s.appendLog("ERROR", fmt.Sprintf("order returned %d: %s", resp.StatusCode, string(body)))
			}
			http.Error(w, string(body), resp.StatusCode)
			return
		}
		s.appendLog("INFO", fmt.Sprintf("checkout ok in %dms", time.Since(start).Milliseconds()))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})

	return mux
}

func startGateway(s *serviceState) *http.Server {
	srv := &http.Server{Addr: s.addr, Handler: newGatewayHandler(s, "http://127.0.0.1:8082/internal/orders/create")}
	go func() {
		log.Printf("[lab] %s listening on %s", s.name, s.addr)
		_ = srv.ListenAndServe()
	}()
	return srv
}

func newOrderHandler(s *serviceState, inventoryURL string) http.Handler {
	mux := http.NewServeMux()
	s.mountCommonRoutes(mux)
	client := &http.Client{Timeout: 3 * time.Second}

	mux.HandleFunc("/internal/orders/create", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.reqCount.Add(1)
		defer func() { s.totalMs.Add(time.Since(start).Milliseconds()) }()

		fault := s.getFault()
		switch fault {
		case "slow_sql":
			time.Sleep(1500 * time.Millisecond)
			s.appendLog("WARN", "slow query duration=1502ms rows_examined=1842900 sql='SELECT * FROM orders WHERE user_id=42 AND status=1' (missing index idx_user_status)")
		case "code_500":
			s.errCount.Add(1)
			s.appendLog("ERROR", "panic recovered: runtime error: invalid memory address or nil pointer dereference at order/handler.go:88 (commit a1b2c3d)")
			http.Error(w, "internal server error (nil pointer)", http.StatusInternalServerError)
			return
		case "conn_pool":
			s.errCount.Add(1)
			s.appendLog("ERROR", "db connection pool exhausted (in_use=50/50, wait_queue=128) api_key=demo-db-key-999")
			http.Error(w, "db connection pool exhausted", http.StatusServiceUnavailable)
			return
		case "cascade_tls_expiry":
			s.errCount.Add(1)
			s.appendLog("WARN", "internal mTLS leaf certificate expired not_after=2026-12-20T00:00:00Z issuer=internal-ca-v2 cn=order.prod.svc")
			http.Error(w, "x509: certificate has expired or is not yet valid", http.StatusBadGateway)
			return
		case "noisy_log_oom":
			s.errCount.Add(1)
			s.appendNoiseBurst(
				20, 22,
				"ERROR",
				"fatal heap allocation failure: runtime out of memory delta_mb=1920 cgroup_limit_mb=2048 component=invoice_pdf_exporter oom_kill_count=1",
				"invoice-exporter",
			)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		case "red_herring_hotkey":
			s.appendLog("WARN", "pool metric histogram bucket re-indexed commit=3a7f6c1 scrape_latency_ms=4")
		case "red_herring_config_drift":
			s.appendLog("INFO", "promo payload parser running v2 schema commit=7e3a5f6")
		case "slow_probe_metrics":
			time.Sleep(180 * time.Millisecond)
			s.appendLog("WARN", "prometheus registry mutex contention during scrape wait_ms=1720 exporter=order_metrics")
		case "intermittent_502_flap":
			if s.seq.Add(1)%2 == 1 {
				s.errCount.Add(1)
				s.appendLog("ERROR", "upstream connection reset by peer on internal socket (ephemeral port pressure active=28140/28232)")
				http.Error(w, "upstream connection reset", http.StatusBadGateway)
				return
			}
		case "cascade_retry_storm":
			var lastStatus int
			var lastBody string
			for attempt := 1; attempt <= 3; attempt++ {
				resp, err := client.Get(inventoryURL)
				if err != nil {
					lastStatus = http.StatusBadGateway
					lastBody = err.Error()
					s.appendLog("WARN", fmt.Sprintf("downstream inventory deduct failed attempt=%d/3 err=%s", attempt, err.Error()))
					continue
				}
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				lastStatus = resp.StatusCode
				lastBody = string(b)
				if resp.StatusCode < 500 {
					s.appendLog("INFO", fmt.Sprintf("order created after retry attempt=%d", attempt))
					_ = json.NewEncoder(w).Encode(map[string]any{"status": "order_created", "latency_ms": time.Since(start).Milliseconds()})
					return
				}
				s.appendLog("WARN", fmt.Sprintf("downstream inventory deduct failed attempt=%d/3 status=%d body=%s", attempt, resp.StatusCode, lastBody))
			}
			s.errCount.Add(1)
			s.appendLog("ERROR", fmt.Sprintf("inventory lock contention after 3 retries (last_status=%d)", lastStatus))
			http.Error(w, "inventory lock contention after 3 retries", http.StatusServiceUnavailable)
			return
		}

		resp, err := client.Get(inventoryURL)
		if err != nil {
			s.errCount.Add(1)
			s.appendLog("ERROR", "call inventory failed: "+err.Error())
			http.Error(w, "inventory unreachable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)

		if fault == "multi_branch_dual_5xx" {
			s.errCount.Add(1)
			if resp.StatusCode >= 500 {
				s.appendLog("ERROR", fmt.Sprintf("inventory returned %d: %s", resp.StatusCode, string(body)))
			}
			s.appendLog("ERROR", "json marshal failed: unsupported float NaN in discount_ratio at order/pricing.go:142 (commit 1f7d3a9)")
			http.Error(w, "order serialization error and downstream inventory unavailable", http.StatusInternalServerError)
			return
		}

		if fault == "cascade_pool_saturation" {
			elapsed := time.Since(start).Milliseconds()
			if elapsed >= 200 {
				s.errCount.Add(1)
				s.appendLog("ERROR", fmt.Sprintf("acquired db tx before downstream RPC; active_conns=50/50 wait_queue=94 downstream_latency_ms=%d", elapsed))
				http.Error(w, "db connection pool saturated waiting for downstream", http.StatusServiceUnavailable)
				return
			}
		}

		if resp.StatusCode >= 500 {
			s.errCount.Add(1)
			s.appendLog("ERROR", fmt.Sprintf("inventory returned %d: %s", resp.StatusCode, string(body)))
			http.Error(w, string(body), resp.StatusCode)
			return
		}
		s.appendLog("INFO", fmt.Sprintf("order created in %dms", time.Since(start).Milliseconds()))
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "order_created", "latency_ms": time.Since(start).Milliseconds()})
	})

	return mux
}

func startOrder(s *serviceState) *http.Server {
	srv := &http.Server{Addr: s.addr, Handler: newOrderHandler(s, "http://127.0.0.1:8083/internal/inventory/deduct")}
	go func() {
		log.Printf("[lab] %s listening on %s", s.name, s.addr)
		_ = srv.ListenAndServe()
	}()
	return srv
}

func newInventoryHandler(s *serviceState) http.Handler {
	mux := http.NewServeMux()
	s.mountCommonRoutes(mux)

	mux.HandleFunc("/internal/inventory/deduct", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.reqCount.Add(1)
		defer func() { s.totalMs.Add(time.Since(start).Milliseconds()) }()

		switch s.getFault() {
		case "redis_timeout":
			time.Sleep(1200 * time.Millisecond)
			s.errCount.Add(1)
			s.appendLog("ERROR", "redis GET stock:sku-1001 i/o timeout after 1200ms (redis://127.0.0.1:6379)")
			http.Error(w, "redis timeout", http.StatusGatewayTimeout)
			return
		case "cascade_retry_storm":
			time.Sleep(100 * time.Millisecond)
			s.errCount.Add(1)
			s.appendLog("ERROR", "lock wait timeout exceeded on table sku_stock row=sku-2041 tx=deduct_order")
			http.Error(w, "db lock wait timeout", http.StatusServiceUnavailable)
			return
		case "cascade_pool_saturation":
			time.Sleep(350 * time.Millisecond)
			s.appendLog("WARN", "gc pause duration=340ms heap_inuse=94% allocation_stall=true worker=stock-cache")
		case "noisy_log_deadlock":
			s.errCount.Add(1)
			s.appendNoiseBurst(
				20, 22,
				"ERROR",
				"mysql error 1213: deadlock found when trying to get lock on idx_warehouse_sku (tx1=reserve_batch tx2=reconcile_job commit=e7c42f1)",
				"stock-tx",
			)
			http.Error(w, "inventory persistence error", http.StatusInternalServerError)
			return
		case "red_herring_deploy":
			s.errCount.Add(1)
			s.appendLog("ERROR", "READONLY You can't write against a read only replica; redis slot=11204 node=10.20.4.18:6379 commit=0a8b5d3")
			http.Error(w, "redis readonly replica", http.StatusServiceUnavailable)
			return
		case "red_herring_hotkey":
			s.errCount.Add(1)
			s.appendLog("ERROR", "cache hotkey saturation key=stock:sku-flash-01 shard=redis-02 qps=48200 p99_ms=940 dropped=31%")
			http.Error(w, "stock cache overloaded", http.StatusServiceUnavailable)
			return
		case "multi_branch_dual_5xx":
			s.errCount.Add(1)
			s.appendLog("ERROR", "grpc ResourceExhausted calling warehouse-sync quota_used=10000/10000 region=ap-east")
			http.Error(w, "warehouse sync quota exhausted", http.StatusServiceUnavailable)
			return
		case "multi_branch_split_latency":
			time.Sleep(260 * time.Millisecond)
			s.appendLog("WARN", "slow batch reserve duration=262ms rows_scanned=81200 table=stock_ledger commit=6c3e9a4")
		case "slow_probe_logs":
			s.errCount.Add(1)
			s.appendLog("ERROR", "audit sink buffer full; dropping write ack queue=4096/4096 commit=4d2a1b7")
			http.Error(w, "inventory audit sink unavailable", http.StatusServiceUnavailable)
			return
		case "intermittent_latency_jitter":
			if s.seq.Add(1)%2 == 1 {
				time.Sleep(350 * time.Millisecond)
				s.appendLog("WARN", "stop-the-world minor gc spike pause_ms=352 live_heap_mb=1480")
			}
		}
		s.appendLog("INFO", "inventory deducted ok")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "deducted"})
	})

	return mux
}

func startInventory(s *serviceState) *http.Server {
	srv := &http.Server{Addr: s.addr, Handler: newInventoryHandler(s)}
	go func() {
		log.Printf("[lab] %s listening on %s", s.name, s.addr)
		_ = srv.ListenAndServe()
	}()
	return srv
}

func main() {
	gw := &serviceState{name: "gateway", addr: ":8081"}
	ord := &serviceState{name: "order", addr: ":8082"}
	inv := &serviceState{name: "inventory", addr: ":8083"}

	s1 := startGateway(gw)
	s2 := startOrder(ord)
	s3 := startInventory(inv)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	_ = s1.Close()
	_ = s2.Close()
	_ = s3.Close()
	log.Println("[lab] all 3 microservices stopped")
}
