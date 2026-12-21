package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	// InstrumentationName identifies OpsPi spans emitted by the Go control plane.
	InstrumentationName = "github.com/opspi/opspi"
	// DefaultServiceName is used when no service name env var or config override is set.
	DefaultServiceName = "opspi-control-plane"

	ExporterNone   = "none"
	ExporterStdout = "stdout"
	ExporterOTLP   = "otlp"
)

// Config controls OpenTelemetry tracing initialization for the control plane.
type Config struct {
	// Exporter selects "none" (default noop), "stdout" (local debug), or "otlp" (OTLP/HTTP for Jaeger/Collector).
	Exporter string
	// ServiceName sets the OTel resource service.name attribute.
	ServiceName string
	// Endpoint optionally overrides the OTLP/HTTP endpoint (host:port or full URL).
	// When empty, standard OTEL_EXPORTER_OTLP_* environment variables are honored.
	Endpoint string
	// Insecure disables TLS when Endpoint is explicitly configured.
	Insecure bool
	// StdoutWriter overrides os.Stdout for the stdout exporter (useful in tests).
	StdoutWriter io.Writer
	// SpanExporter allows injecting a custom exporter (e.g., tracetest.InMemoryExporter).
	SpanExporter sdktrace.SpanExporter
	// SyncExport uses a synchronous span processor instead of batching (useful in deterministic tests).
	SyncExport bool
}

// Provider manages the lifecycle of an initialized OpenTelemetry TracerProvider.
type Provider struct {
	mode        string
	serviceName string
	tp          *sdktrace.TracerProvider
	prevTP      trace.TracerProvider
	prevProp    propagation.TextMapPropagator
}

// Mode returns the effective exporter mode ("none", "stdout", or "otlp").
func (p *Provider) Mode() string {
	if p == nil {
		return ExporterNone
	}
	return p.mode
}

// ServiceName returns the configured resource service name.
func (p *Provider) ServiceName() string {
	if p == nil {
		return DefaultServiceName
	}
	return p.serviceName
}

// Enabled reports whether a recording SDK TracerProvider is active.
func (p *Provider) Enabled() bool {
	return p != nil && p.tp != nil
}

// Shutdown flushes pending spans and shuts down the SDK TracerProvider if active.
// It also restores the previously installed global TracerProvider and TextMapPropagator.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if p.prevTP != nil {
		otel.SetTracerProvider(p.prevTP)
	}
	if p.prevProp != nil {
		otel.SetTextMapPropagator(p.prevProp)
	}
	if p.tp == nil {
		return nil
	}
	return p.tp.Shutdown(ctx)
}

// LoadConfigFromEnv resolves tracing configuration from OpsPi and standard OTel env vars.
// Defaulting to ExporterNone ensures zero overhead and zero external dependencies when unset.
func LoadConfigFromEnv() Config {
	serviceName := strings.TrimSpace(os.Getenv("OPSPI_OTEL_SERVICE_NAME"))
	if serviceName == "" {
		serviceName = strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	}
	if serviceName == "" {
		serviceName = DefaultServiceName
	}

	rawExporter := strings.TrimSpace(os.Getenv("OPSPI_OTEL_EXPORTER"))
	if rawExporter == "" {
		rawExporter = strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER"))
	}
	endpoint := strings.TrimSpace(os.Getenv("OPSPI_OTEL_ENDPOINT"))
	if rawExporter == "" {
		if endpoint != "" ||
			strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) != "" ||
			strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != "" {
			rawExporter = ExporterOTLP
		} else {
			rawExporter = ExporterNone
		}
	}

	insecure, _ := strconv.ParseBool(strings.TrimSpace(os.Getenv("OPSPI_OTEL_INSECURE")))

	return Config{
		Exporter:    rawExporter,
		ServiceName: serviceName,
		Endpoint:    endpoint,
		Insecure:    insecure,
	}
}

// InitFromEnv initializes tracing using LoadConfigFromEnv().
func InitFromEnv(ctx context.Context) (*Provider, error) {
	return Init(ctx, LoadConfigFromEnv())
}

// Init configures the global OpenTelemetry TracerProvider and W3C TextMapPropagator.
// When exporter is empty or disabled, a zero-overhead noop provider is kept active.
func Init(ctx context.Context, cfg Config) (*Provider, error) {
	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = DefaultServiceName
	}

	mode, err := normalizeExporter(cfg.Exporter)
	if err != nil && cfg.SpanExporter == nil {
		return nil, err
	}

	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()

	// Always install composite W3C propagator when Init is called so traceparent handling is consistent.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	var exp sdktrace.SpanExporter
	if cfg.SpanExporter != nil {
		exp = cfg.SpanExporter
		if mode == "" || mode == ExporterNone {
			mode = "custom"
		}
	} else {
		switch mode {
		case ExporterNone:
			return &Provider{
				mode:        ExporterNone,
				serviceName: serviceName,
				prevTP:      prevTP,
				prevProp:    prevProp,
			}, nil
		case ExporterStdout:
			opts := []stdouttrace.Option{}
			if cfg.StdoutWriter != nil {
				opts = append(opts, stdouttrace.WithWriter(cfg.StdoutWriter))
			}
			exp, err = stdouttrace.New(opts...)
			if err != nil {
				otel.SetTextMapPropagator(prevProp)
				return nil, fmt.Errorf("init stdout trace exporter: %w", err)
			}
		case ExporterOTLP:
			opts := []otlptracehttp.Option{}
			if ep := strings.TrimSpace(cfg.Endpoint); ep != "" {
				if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") {
					opts = append(opts, otlptracehttp.WithEndpointURL(ep))
				} else {
					opts = append(opts, otlptracehttp.WithEndpoint(ep))
				}
			}
			if cfg.Insecure {
				opts = append(opts, otlptracehttp.WithInsecure())
			}
			exp, err = otlptracehttp.New(ctx, opts...)
			if err != nil {
				otel.SetTextMapPropagator(prevProp)
				return nil, fmt.Errorf("init otlp http trace exporter: %w", err)
			}
		default:
			otel.SetTextMapPropagator(prevProp)
			return nil, fmt.Errorf("unsupported otel exporter: %q", cfg.Exporter)
		}
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(serviceName)),
		resource.WithProcessPID(),
	)
	if err != nil {
		_ = exp.Shutdown(ctx)
		otel.SetTextMapPropagator(prevProp)
		return nil, fmt.Errorf("init otel resource: %w", err)
	}

	var spanProcOpt sdktrace.TracerProviderOption
	if cfg.SyncExport {
		spanProcOpt = sdktrace.WithSyncer(exp)
	} else {
		spanProcOpt = sdktrace.WithBatcher(exp)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		spanProcOpt,
	)
	otel.SetTracerProvider(tp)

	return &Provider{
		mode:        mode,
		serviceName: serviceName,
		tp:          tp,
		prevTP:      prevTP,
		prevProp:    prevProp,
	}, nil
}

func normalizeExporter(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "none", "noop", "off", "disabled", "false":
		return ExporterNone, nil
	case "stdout", "console":
		return ExporterStdout, nil
	case "otlp", "otlp-http", "otlp/http", "http":
		return ExporterOTLP, nil
	default:
		return "", errors.New("unsupported OPSPI_OTEL_EXPORTER (expected none, stdout, or otlp)")
	}
}

// Tracer returns the package-scoped OpenTelemetry Tracer from the global provider.
// Before Init is called with an exporter, this returns a zero-overhead noop tracer.
func Tracer() trace.Tracer {
	return otel.Tracer(InstrumentationName)
}

// DetachContext returns a fresh background context carrying only the SpanContext from parent,
// enabling async goroutines (e.g. HTTP 202 jobs) to stay linked in the same trace without
// inheriting the caller's cancellation or deadline.
func DetachContext(parent context.Context) context.Context {
	if parent == nil {
		return context.Background()
	}
	sc := trace.SpanContextFromContext(parent)
	if !sc.IsValid() {
		return context.Background()
	}
	return trace.ContextWithSpanContext(context.Background(), sc)
}

// RecordError records err on span and marks its status as Error when err is non-nil.
func RecordError(span trace.Span, err error) {
	if err == nil || span == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}
