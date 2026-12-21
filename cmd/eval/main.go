package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/opspi/opspi/eval"
)

func main() {
	mode := flag.String("mode", eval.ModeAB, "Evaluation mode: baseline | opspi | ab")
	sidecarMode := flag.String("sidecar-mode", "pi-scripted", "Sidecar engine mode: pi-scripted | pi | mock")
	sidecarScript := flag.String("sidecar-script", "sidecar-pi/src/rpc-bridge.mjs", "Path to sidecar rpc-bridge.mjs")
	serverURL := flag.String("server-url", "", "External OpsPi control plane URL (starts embedded server when empty)")
	tenant := flag.String("tenant", "eval-runner", "Tenant ID used for eval incidents")
	apiKey := flag.String("api-key", os.Getenv("OPSPI_EVAL_API_KEY"), "Optional API key when targeting auth-enabled external server")
	cases := flag.String("cases", "", "Comma-separated scenario names or category:<name> filter (empty = all 20 cases)")
	limit := flag.Int("limit", 0, "Maximum number of cases to run (0 = unlimited)")
	concurrency := flag.Int("concurrency", 1, "Concurrency hint (shared lab mutations are serialized safely)")
	timeout := flag.Duration("timeout", 0, "Per-case timeout (default: 45s for scripted, 120s for pi)")
	approval := flag.String("approval", eval.ApprovalAutoApprove, "HITL approval policy during eval: auto-approve | auto-reject")
	labGateway := flag.String("lab-gateway", "http://127.0.0.1:8081", "Lab gateway base URL")
	labOrder := flag.String("lab-order", "http://127.0.0.1:8082", "Lab order base URL")
	labInventory := flag.String("lab-inventory", "http://127.0.0.1:8083", "Lab inventory base URL")
	maxInlineBytes := flag.Int("max-inline-bytes", 2048, "Gateway inline tool output threshold before artifact offloading")
	outMD := flag.String("out-md", "eval-report.md", "Output path for Markdown comparison report")
	outJSON := flag.String("out-json", "eval-report.json", "Output path for JSON comparison report")
	list := flag.Bool("list", false, "List all benchmark evaluation cases and exit")
	flag.Parse()

	if *list {
		ds, err := eval.BuildDataset()
		if err != nil {
			fmt.Fprintf(os.Stderr, "[eval] %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("OpsPi benchmark cases (%d):\n", len(ds))
		for _, ec := range ds {
			fmt.Printf("  %-28s [%-14s] entry=%-9s expected=%v noise=%v\n",
				ec.ID, ec.Category, ec.EntryService, ec.ExpectedRule.ExpectedServices, ec.ExpectNoise)
		}
		return
	}

	runner, err := eval.NewRunner(eval.RunnerConfig{
		Mode:            *mode,
		SidecarMode:     *sidecarMode,
		SidecarScript:   *sidecarScript,
		ServerURL:       *serverURL,
		TenantID:        *tenant,
		APIKey:          *apiKey,
		LabGatewayURL:   *labGateway,
		LabOrderURL:     *labOrder,
		LabInventoryURL: *labInventory,
		MaxInlineBytes:  *maxInlineBytes,
		ApprovalPolicy:  *approval,
		CaseFilter:      *cases,
		Limit:           *limit,
		Concurrency:     *concurrency,
		CaseTimeout:     *timeout,
		Logger:          os.Stderr,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "[eval] config error: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	report, err := runner.Run(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[eval] run failed: %v\n", err)
		os.Exit(1)
	}
	if err := eval.WriteReports(report, *outMD, *outJSON); err != nil {
		fmt.Fprintf(os.Stderr, "[eval] write reports: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\n%s\n", eval.RenderMarkdown(report))
	fmt.Fprintf(os.Stderr, "[eval] completed in %s -> md=%s json=%s\n",
		time.Since(start).Round(time.Millisecond), *outMD, *outJSON)
}
