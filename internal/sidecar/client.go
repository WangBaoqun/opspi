package sidecar

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/opspi/opspi/internal/gateway"
)

// Manager launches stateless Pi Sidecar processes and bridges bidirectional NDJSON-RPC.
type Manager struct {
	nodeBin        string
	scriptPath     string
	sidecarMode    string
	harnessEnabled *bool
	executor       gateway.ToolExecutor
}

func NewManager(nodeBin, scriptPath string, executor gateway.ToolExecutor) *Manager {
	if nodeBin == "" {
		nodeBin = "node"
	}
	return &Manager{
		nodeBin:     nodeBin,
		scriptPath:  scriptPath,
		sidecarMode: os.Getenv("OPSPI_SIDECAR_MODE"),
		executor:    executor,
	}
}

func (m *Manager) WithMode(mode string) *Manager {
	m.sidecarMode = mode
	return m
}

func (m *Manager) WithHarnessEnabled(enabled bool) *Manager {
	m.harnessEnabled = &enabled
	return m
}

func upsertEnv(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			out = append(out, entry)
		}
	}
	return append(out, prefix+value)
}

// Run executes a single incident investigation in an isolated Pi Sidecar process.
// Events are streamed to onEvent; canceling ctx triggers session.abort and process cleanup.
func (m *Manager) Run(ctx context.Context, params RunParams, onEvent func(EventPayload)) (json.RawMessage, error) {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(runCtx, m.nodeBin, m.scriptPath)
	if m.sidecarMode != "" && params.SidecarMode == "" {
		params.SidecarMode = m.sidecarMode
	}
	if m.harnessEnabled != nil && params.HarnessEnabled == nil {
		cp := *m.harnessEnabled
		params.HarnessEnabled = &cp
	}
	env := os.Environ()
	if params.SidecarMode != "" {
		env = upsertEnv(env, "OPSPI_SIDECAR_MODE", params.SidecarMode)
	}
	if params.HarnessEnabled != nil {
		env = upsertEnv(env, "OPSPI_HARNESS_ENABLED", strconv.FormatBool(*params.HarnessEnabled))
	}
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start sidecar: %w", err)
	}

	var writeMu sync.Mutex
	writeFrame := func(msg RPCMessage) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		msg.JSONRPC = "2.0"
		data, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		_, err = stdin.Write(append(data, '\n'))
		return err
	}

	// Drain stderr in background so child process never blocks on pipe buffer.
	var stderrBuf []byte
	var stderrWg sync.WaitGroup
	stderrWg.Add(1)
	go func() {
		defer stderrWg.Done()
		stderrBuf, _ = io.ReadAll(io.LimitReader(stderr, 16*1024))
	}()

	// Propagate parent context cancellation as graceful session.abort before force kill.
	abortDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			abortRaw, _ := json.Marshal(AbortParams{
				IncidentID: params.IncidentID,
				Reason:     ctx.Err().Error(),
			})
			_ = writeFrame(RPCMessage{Method: "session.abort", Params: abortRaw})
			time.Sleep(150 * time.Millisecond)
			cancel()
		case <-abortDone:
		}
	}()
	defer close(abortDone)

	// Send initial session.run request.
	runReqID := "run-" + params.IncidentID
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	if err := writeFrame(RPCMessage{
		ID:     runReqID,
		Method: "session.run",
		Params: rawParams,
	}); err != nil {
		return nil, fmt.Errorf("send session.run: %w", err)
	}

	// Read NDJSON frames from sidecar stdout.
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var (
		finalResult json.RawMessage
		finalErr    error
		toolWg      sync.WaitGroup
	)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var msg RPCMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}

		switch {
		case msg.Method == "event.emit":
			var ev EventPayload
			if err := json.Unmarshal(msg.Params, &ev); err == nil && onEvent != nil {
				onEvent(ev)
			}

		case msg.Method == "gateway.exec_tool" && msg.ID != "":
			reqID := msg.ID
			rawToolParams := msg.Params
			toolWg.Add(1)
			go func() {
				defer toolWg.Done()
				m.handleReverseToolCall(runCtx, reqID, rawToolParams, writeFrame)
			}()

		case msg.ID == runReqID && msg.Method == "":
			if msg.Error != nil {
				finalErr = errors.New(msg.Error.Message)
			} else {
				finalResult = msg.Result
			}
			// Close stdin to signal clean shutdown to sidecar.
			_ = stdin.Close()
		}
	}

	toolWg.Wait()
	_ = stdin.Close()
	waitErr := cmd.Wait()
	stderrWg.Wait()

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if finalErr != nil {
		return nil, finalErr
	}
	if finalResult == nil && waitErr != nil {
		return nil, fmt.Errorf("sidecar exited unexpectedly: %w (stderr: %s)", waitErr, string(stderrBuf))
	}
	return finalResult, nil
}

func (m *Manager) handleReverseToolCall(
	ctx context.Context,
	reqID string,
	rawParams json.RawMessage,
	writeFrame func(RPCMessage) error,
) {
	var p ExecToolParams
	if err := json.Unmarshal(rawParams, &p); err != nil {
		_ = writeFrame(RPCMessage{
			ID:    reqID,
			Error: &RPCError{Code: -32602, Message: "invalid exec_tool params: " + err.Error()},
		})
		return
	}

	res, err := m.executor.Execute(ctx, p.IncidentID, reqID, p.Tool, p.Risk, p.Args)
	if err != nil {
		_ = writeFrame(RPCMessage{
			ID:    reqID,
			Error: &RPCError{Code: -32000, Message: err.Error()},
		})
		return
	}
	rawRes, _ := json.Marshal(res)
	_ = writeFrame(RPCMessage{
		ID:     reqID,
		Result: rawRes,
	})
}
