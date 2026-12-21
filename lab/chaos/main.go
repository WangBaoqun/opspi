package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/opspi/opspi/lab/scenarios"
)

var serviceURLs = map[string]string{
	"gateway":   "http://127.0.0.1:8081/debug/fault",
	"order":     "http://127.0.0.1:8082/debug/fault",
	"inventory": "http://127.0.0.1:8083/debug/fault",
}

func main() {
	fault := flag.String("fault", "slow_sql", "Fault scenario to inject (use -list to see all scenarios) or 'reset'")
	list := flag.Bool("list", false, "List all supported fault scenarios and exit")
	flag.Parse()

	if *list {
		printScenarios(os.Stdout)
		return
	}

	name := strings.TrimSpace(strings.ToLower(*fault))
	client := &http.Client{Timeout: 3 * time.Second}

	if name == "reset" {
		if err := resetAll(client, serviceURLs); err != nil {
			fmt.Fprintf(os.Stderr, "[chaos] %v\n", err)
			os.Exit(1)
		}
		fmt.Println("[chaos] all services reset to healthy state")
		return
	}

	sc, ok := scenarios.Lookup(name)
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown fault %q (available: %s, reset)\n", *fault, strings.Join(scenarios.Names(), ", "))
		os.Exit(1)
	}

	if err := applyScenario(client, serviceURLs, sc); err != nil {
		fmt.Fprintf(os.Stderr, "[chaos] %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[chaos] injected %s (%s) -> targets=%s\n", sc.Name, sc.Category, sc.TargetString())
}

func printScenarios(w io.Writer) {
	all := scenarios.List()
	fmt.Fprintf(w, "Supported lab fault scenarios (%d):\n", len(all))
	for _, sc := range all {
		fmt.Fprintf(w, "  %-28s [%-14s] targets=%-24s %s\n", sc.Name, sc.Category, sc.TargetString(), sc.Title)
	}
	fmt.Fprintf(w, "  %-28s [%-14s] targets=%-24s %s\n", "reset", "control", "gateway,order,inventory", "恢复全部服务健康状态")
}

func resetAll(client *http.Client, urls map[string]string) error {
	for _, svc := range scenarios.AllServices {
		out, err := sendFault(client, urls[svc], "reset")
		if err != nil {
			return err
		}
		fmt.Printf("[chaos] %s -> %s\n", urls[svc], strings.TrimSpace(out))
	}
	return nil
}

func applyScenario(client *http.Client, urls map[string]string, sc scenarios.Scenario) error {
	// Always reset all 3 services before applying a new scenario so no stale state lingers.
	if err := resetAll(client, urls); err != nil {
		return err
	}
	for _, svc := range sc.Targets {
		out, err := sendFault(client, urls[svc], sc.Name)
		if err != nil {
			return err
		}
		fmt.Printf("[chaos] %s -> %s\n", urls[svc], strings.TrimSpace(out))
	}
	return nil
}

func sendFault(client *http.Client, url, fault string) (string, error) {
	body, _ := json.Marshal(map[string]string{"fault": fault})
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("failed to contact %s (is `make lab-up` running?): %w", url, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("POST %s returned HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}
