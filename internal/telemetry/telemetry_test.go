package telemetry

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestDefaultConfigIsNoopZeroDeps(t *testing.T) {
	for _, k := range []string{
		"OPSPI_OTEL_EXPORTER",
		"OTEL_TRACES_EXPORTER",
		"OPSPI_OTEL_ENDPOINT",
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OPSPI_OTEL_SERVICE_NAME",
		"OTEL_SERVICE_NAME",
		"OPSPI_OTEL_INSECURE",
	} {
		t.Setenv(k, "")
	}

	cfg := LoadConfigFromEnv()
	if cfg.Exporter != ExporterNone {
		t.Fatalf("expected default exporter %q, got %q", ExporterNone, cfg.Exporter)
	}
	if cfg.ServiceName != DefaultServiceName {
		t.Fatalf("expected default service name %q, got %q", DefaultServiceName, cfg.ServiceName)
	}

	p, err := Init(context.Background(), cfg)
	if err != nil {
		t.Fatalf("noop Init failed: %v", err)
	}
	defer func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Fatalf("noop Shutdown failed: %v", err)
		}
	}()

	if p.Enabled() || p.Mode() != ExporterNone {
		t.Fatalf("expected disabled noop provider, got enabled=%v mode=%q", p.Enabled(), p.Mode())
	}

	_, span := Tracer().Start(context.Background(), "noop.test")
	if span.IsRecording() {
		t.Fatalf("expected non-recording span in noop mode")
	}
	span.End()
}

func TestLoadConfigFromEnvPrecedence(t *testing.T) {
	t.Setenv("OPSPI_OTEL_EXPORTER", "")
	t.Setenv("OTEL_TRACES_EXPORTER", "")
	t.Setenv("OPSPI_OTEL_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
	t.Setenv("OTEL_SERVICE_NAME", "otel-svc")
	t.Setenv("OPSPI_OTEL_SERVICE_NAME", "opspi-custom")
	t.Setenv("OPSPI_OTEL_INSECURE", "true")

	cfg := LoadConfigFromEnv()
	if cfg.Exporter != ExporterOTLP {
		t.Fatalf("expected auto-detected otlp exporter, got %q", cfg.Exporter)
	}
	if cfg.ServiceName != "opspi-custom" {
		t.Fatalf("expected OPSPI_OTEL_SERVICE_NAME precedence, got %q", cfg.ServiceName)
	}
	if !cfg.Insecure {
		t.Fatalf("expected insecure=true")
	}

	t.Setenv("OPSPI_OTEL_EXPORTER", "none")
	cfg = LoadConfigFromEnv()
	if cfg.Exporter != ExporterNone {
		t.Fatalf("expected explicit OPSPI_OTEL_EXPORTER=none to override endpoint, got %q", cfg.Exporter)
	}

	t.Setenv("OPSPI_OTEL_EXPORTER", "")
	t.Setenv("OTEL_TRACES_EXPORTER", "console")
	cfg = LoadConfigFromEnv()
	if cfg.Exporter != "console" {
		t.Fatalf("expected OTEL_TRACES_EXPORTER=console fallback, got %q", cfg.Exporter)
	}
}

func TestStdoutExporterInitAndShutdown(t *testing.T) {
	var buf bytes.Buffer
	p, err := Init(context.Background(), Config{
		Exporter:     ExporterStdout,
		ServiceName:  "opspi-stdout-test",
		StdoutWriter: &buf,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("stdout Init failed: %v", err)
	}
	if !p.Enabled() || p.Mode() != ExporterStdout {
		t.Fatalf("unexpected provider state: enabled=%v mode=%q", p.Enabled(), p.Mode())
	}

	_, span := Tracer().Start(context.Background(), "stdout.span", trace.WithAttributes(attribute.String("k", "v")))
	span.End()

	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("stdout Shutdown failed: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "stdout.span") || !strings.Contains(out, "opspi-stdout-test") {
		t.Fatalf("expected span JSON written to stdout buffer, got: %s", out)
	}
}

func TestUnsupportedExporterReturnsError(t *testing.T) {
	if _, err := Init(context.Background(), Config{Exporter: "carrier-pigeon"}); err == nil {
		t.Fatalf("expected error for unsupported exporter")
	}
}

func TestHTTPMiddlewareExtractsTraceParentAndPreservesFlusher(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, err := Init(context.Background(), Config{
		ServiceName:  "opspi-http-test",
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	var flusherOK bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /api/v1/stream", func(w http.ResponseWriter, _ *http.Request) {
		_, flusherOK = w.(http.Flusher)
		w.WriteHeader(http.StatusInternalServerError)
	})
	handler := HTTPMiddleware(mux)

	// /healthz should be skipped.
	hRec := httptest.NewRecorder()
	handler.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if len(exp.GetSpans()) != 0 {
		t.Fatalf("expected /healthz to be skipped, got %d spans", len(exp.GetSpans()))
	}

	const (
		incomingTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		incomingSpanID  = "00f067aa0ba902b7"
	)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil)
	req.Header.Set("traceparent", "00-"+incomingTraceID+"-"+incomingSpanID+"-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if !flusherOK {
		t.Fatalf("expected ResponseWriter wrapper to preserve http.Flusher")
	}

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	sp := spans[0]
	if sp.SpanContext.TraceID().String() != incomingTraceID {
		t.Fatalf("expected trace ID %s, got %s", incomingTraceID, sp.SpanContext.TraceID())
	}
	if sp.Parent.SpanID().String() != incomingSpanID {
		t.Fatalf("expected parent span ID %s, got %s", incomingSpanID, sp.Parent.SpanID())
	}
	if sp.Status.Code != codes.Error {
		t.Fatalf("expected Error status for HTTP 500, got %v", sp.Status.Code)
	}
	if sp.Name != "GET /api/v1/stream" {
		t.Fatalf("expected route span name, got %q", sp.Name)
	}
}

func TestDetachContextPreservesTraceWithoutCancellation(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, err := Init(context.Background(), Config{
		SpanExporter: exp,
		SyncExport:   true,
	})
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	parentCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	parentCtx, parentSpan := Tracer().Start(parentCtx, "http.entry")
	detached := DetachContext(parentCtx)
	cancel()
	parentSpan.End()

	if detached.Err() != nil {
		t.Fatalf("detached context must not inherit cancellation: %v", detached.Err())
	}
	if _, hasDeadline := detached.Deadline(); hasDeadline {
		t.Fatalf("detached context must not inherit deadline")
	}

	_, childSpan := Tracer().Start(detached, "async.job")
	RecordError(childSpan, errors.New("boom"))
	childSpan.End()

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}
	if spans[0].SpanContext.TraceID() != spans[1].SpanContext.TraceID() {
		t.Fatalf("expected shared trace ID between parent and detached child")
	}
	if spans[1].Parent.SpanID() != spans[0].SpanContext.SpanID() {
		t.Fatalf("expected async.job parent %s, got %s", spans[0].SpanContext.SpanID(), spans[1].Parent.SpanID())
	}
	if spans[1].Status.Code != codes.Error {
		t.Fatalf("expected Error status on child span")
	}
}
