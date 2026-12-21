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
)

type serviceState struct {
	name      string
	addr      string
	mu        sync.RWMutex
	fault     string
	logs      []string
	reqCount  atomic.Int64
	errCount  atomic.Int64
	totalMs   atomic.Int64
}

func (s *serviceState) appendLog(level, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	line := fmt.Sprintf("%s [%s] [%s] %s", time.Now().Format(time.RFC3339), level, s.name, msg)
	s.logs = append(s.logs, line)
	if len(s.logs) > 50 {
		s.logs = s.logs[len(s.logs)-50:]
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
	if f == "reset" {
		s.fault = ""
	} else {
		s.fault = f
	}
}

func (s *serviceState) mountCommonRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"service": s.name, "status": "ok"})
	})
	mux.HandleFunc("GET /debug/metrics", func(w http.ResponseWriter, _ *http.Request) {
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

		if s.getFault() == "bad_config" {
			s.errCount.Add(1)
			s.appendLog("ERROR", "upstream timeout misconfigured to 5ms; Bearer sk-demo-secret-12345 rejected")
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
			return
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
		if resp.StatusCode >= 500 {
			s.errCount.Add(1)
			s.appendLog("ERROR", fmt.Sprintf("order returned %d: %s", resp.StatusCode, string(body)))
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

		switch s.getFault() {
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
		}

		resp, err := client.Get(inventoryURL)
		if err != nil {
			s.errCount.Add(1)
			s.appendLog("ERROR", "call inventory failed: "+err.Error())
			http.Error(w, "inventory unreachable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 500 {
			s.errCount.Add(1)
			body, _ := io.ReadAll(resp.Body)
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

		if s.getFault() == "redis_timeout" {
			time.Sleep(1200 * time.Millisecond)
			s.errCount.Add(1)
			s.appendLog("ERROR", "redis GET stock:sku-1001 i/o timeout after 1200ms (redis://127.0.0.1:6379)")
			http.Error(w, "redis timeout", http.StatusGatewayTimeout)
			return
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
