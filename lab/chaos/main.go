package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	fault := flag.String("fault", "slow_sql", "Fault to inject: slow_sql | code_500 | conn_pool | redis_timeout | bad_config | reset")
	flag.Parse()

	targets := map[string]string{
		"slow_sql":      "http://127.0.0.1:8082/debug/fault",
		"code_500":      "http://127.0.0.1:8082/debug/fault",
		"conn_pool":     "http://127.0.0.1:8082/debug/fault",
		"redis_timeout": "http://127.0.0.1:8083/debug/fault",
		"bad_config":    "http://127.0.0.1:8081/debug/fault",
	}

	if *fault == "reset" {
		for _, url := range []string{
			"http://127.0.0.1:8081/debug/fault",
			"http://127.0.0.1:8082/debug/fault",
			"http://127.0.0.1:8083/debug/fault",
		} {
			sendFault(url, "reset")
		}
		fmt.Println("[chaos] all services reset to healthy state")
		return
	}

	url, ok := targets[*fault]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown fault %q\n", *fault)
		os.Exit(1)
	}
	sendFault(url, *fault)
}

func sendFault(url, fault string) {
	body, _ := json.Marshal(map[string]string{"fault": fault})
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		fmt.Fprintf(os.Stderr, "[chaos] failed to contact %s (is `make lab-up` running?): %v\n", url, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	fmt.Printf("[chaos] %s -> %s\n", url, string(out))
}
