package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/opspi/opspi/internal/api"
	"github.com/opspi/opspi/internal/eventbus"
	"github.com/opspi/opspi/internal/gateway"
	"github.com/opspi/opspi/internal/middleware"
	"github.com/opspi/opspi/internal/scheduler"
	"github.com/opspi/opspi/internal/sidecar"
	"github.com/opspi/opspi/internal/store"
	"github.com/opspi/opspi/internal/telemetry"
	"github.com/opspi/opspi/internal/web"
)

func main() {
	ctx := context.Background()

	otelProvider, err := telemetry.InitFromEnv(ctx)
	if err != nil {
		log.Fatalf("init opentelemetry: %v", err)
	}
	log.Printf("[opspi] otel tracing: mode=%s service=%s", otelProvider.Mode(), otelProvider.ServiceName())

	addr := envOr("OPSPI_ADDR", ":8090")
	labURL := envOr("OPSPI_LAB_URL", "http://127.0.0.1:8081")
	sidecarScript := envOr("OPSPI_SIDECAR_SCRIPT", filepath.Join("sidecar-pi", "src", "rpc-bridge.mjs"))
	pgDSN := os.Getenv("OPSPI_PG_DSN")
	redisAddr := os.Getenv("OPSPI_REDIS_ADDR")
	redisPass := os.Getenv("OPSPI_REDIS_PASSWORD")
	approvalTimeout := envDuration("OPSPI_APPROVAL_TIMEOUT", 5*time.Minute)

	// 1. Initialize Store (PostgreSQL when OPSPI_PG_DSN is set, else MemoryStore).
	var st store.Store
	if pgDSN != "" {
		pg, err := store.NewPGStore(ctx, pgDSN)
		if err != nil {
			log.Fatalf("init postgres store: %v", err)
		}
		st = pg
		log.Printf("[opspi] store backend: PostgreSQL")
	} else {
		st = store.NewMemoryStore()
		log.Printf("[opspi] store backend: MemoryStore (set OPSPI_PG_DSN to switch to PostgreSQL)")
	}
	defer st.Close()

	// 2. Initialize EventBus (Redis Stream + Pub/Sub when OPSPI_REDIS_ADDR is set, else MemoryBus).
	var bus eventbus.EventBus
	if redisAddr != "" {
		rb, err := eventbus.NewRedisBus(ctx, redisAddr, redisPass, 0)
		if err != nil {
			log.Fatalf("init redis eventbus: %v", err)
		}
		bus = rb
		log.Printf("[opspi] eventbus backend: Redis (%s)", redisAddr)
	} else {
		bus = eventbus.NewMemoryBus()
		log.Printf("[opspi] eventbus backend: MemoryBus (set OPSPI_REDIS_ADDR to switch to Redis)")
	}
	defer bus.Close()

	// 3. Wire Gateway (with human-in-the-loop approval & artifact offloading), Sidecar Manager, Scheduler, and HTTP Server.
	maxInline := envInt("OPSPI_MAX_INLINE_BYTES", 2048)
	gw := gateway.New(labURL, 4,
		gateway.WithApprovalBackend(st, bus, approvalTimeout),
		gateway.WithMaxInlineBytes(maxInline),
	)
	harnessEnabled := envBool("OPSPI_HARNESS_ENABLED", true)
	forkJoinEnabled := envBool("OPSPI_FORK_JOIN_ENABLED", true)
	mgr := sidecar.NewManager("node", sidecarScript, gw).
		WithMode(envOr("OPSPI_SIDECAR_MODE", "mock")).
		WithHarnessEnabled(harnessEnabled)
	log.Printf("[opspi] harness extensions enabled: %v, fork-join enabled: %v", harnessEnabled, forkJoinEnabled)
	sched := scheduler.New(st, bus, mgr, 8).WithForkJoinEnabled(forkJoinEnabled)
	recoveryPolicy := scheduler.ParseRecoveryPolicy(os.Getenv("OPSPI_RECOVERY_POLICY"))
	recoverCtx, recoverCancel := context.WithTimeout(ctx, 30*time.Second)
	report, err := sched.Recover(recoverCtx, scheduler.RecoveryOptions{
		ReadOnlyPolicy: recoveryPolicy,
	})
	recoverCancel()
	if err != nil {
		log.Fatalf("startup recovery scan failed: %v", err)
	}
	if report.ScannedIncidents > 0 || report.ScannedApprovals > 0 {
		log.Printf("[opspi] startup recovery complete (policy=%s): incidents=%d requeued=%d terminated=%d expired_approvals=%d orphan_approvals=%d",
			report.Policy, report.ScannedIncidents, len(report.RequeuedIncidents), len(report.TerminatedIncidents),
			len(report.ExpiredApprovals), len(report.ExpiredOrphanApprovals))
	}

	apiSrv := api.NewServer(st, bus, sched, api.Config{
		APIKeys:    middleware.ParseAPIKeys(os.Getenv("OPSPI_API_KEYS")),
		RateRPS:    envFloat("OPSPI_RATE_RPS", 20),
		RateBurst:  envInt("OPSPI_RATE_BURST", 40),
		LabBaseURL: labURL,
		UIHandler:  web.Handler(),
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           apiSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		consoleURL := "http://" + addr + "/"
		if strings.HasPrefix(addr, ":") {
			consoleURL = "http://127.0.0.1" + addr + "/"
		}
		log.Printf("[opspi] control plane listening on %s (console=%s, sidecar=%s, lab=%s)", addr, consoleURL, sidecarScript, labURL)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("[opspi] shutting down...")
	sched.Shutdown()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	otelCtx, otelCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer otelCancel()
	if err := otelProvider.Shutdown(otelCtx); err != nil {
		log.Printf("[opspi] otel shutdown error: %v", err)
	}
	log.Println("[opspi] graceful shutdown complete")
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func envDuration(k string, fallback time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func envFloat(k string, fallback float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

func envInt(k string, fallback int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envBool(k string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(k)))
	if v == "" {
		return fallback
	}
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}
