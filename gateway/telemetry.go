package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"google.golang.org/grpc"
)

// Set at build time (-ldflags "-X main.version=..."); reported as service.version.
var version = "dev"

const instrumentationName = "github.com/payload-manager/payload-manager/gateway"

// telemetryEnabled reports whether an OTLP endpoint is configured. Export is
// off without one, as it is for the server: a gateway with nowhere to send
// telemetry should not retry a collector on localhost forever.
func telemetryEnabled() bool {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return false
	}
	for _, key := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"} {
		if os.Getenv(key) != "" {
			return true
		}
	}
	return false
}

// setupTelemetry installs the W3C trace-context propagator always, and the
// OTLP trace and metric pipelines when an endpoint is configured. It returns
// a function that flushes and stops them.
//
// The propagator is installed even with export off. otelhttp then extracts a
// caller's traceparent and otelgrpc injects it into the backend call, so a
// trace started in a browser or by curl continues into payload-manager
// whether or not the gateway reports spans of its own. Before this the
// header was dropped at the gateway and every trace ended there.
//
// Exporters are configured by the standard environment, as the server's are:
// OTEL_EXPORTER_OTLP_ENDPOINT (gRPC, e.g. http://alloy:4317),
// OTEL_EXPORTER_OTLP_INSECURE, OTEL_SERVICE_NAME, OTEL_RESOURCE_ATTRIBUTES.
func setupTelemetry(ctx context.Context) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if !telemetryEnabled() {
		return func(context.Context) error { return nil }, nil
	}

	// resource.WithFromEnv comes after the defaults, so OTEL_SERVICE_NAME and
	// OTEL_RESOURCE_ATTRIBUTES override them.
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName("payload-gateway"),
			semconv.ServiceVersion(version),
			attribute.String("deployment.environment", envOr("PAYLOAD_DEPLOYMENT_ENV", "unknown")),
		),
		resource.WithHost(),
		resource.WithTelemetrySDK(),
		resource.WithFromEnv(),
	)
	if err != nil {
		return nil, err
	}

	traceExporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(traceExporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(tracerProvider)

	metricExporter, err := otlpmetricgrpc.New(ctx)
	if err != nil {
		_ = tracerProvider.Shutdown(ctx)
		return nil, err
	}
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)), sdkmetric.WithResource(res))
	otel.SetMeterProvider(meterProvider)

	log.Printf("telemetry: exporting traces and metrics over OTLP/gRPC")
	return func(ctx context.Context) error {
		return errors.Join(tracerProvider.Shutdown(ctx), meterProvider.Shutdown(ctx))
	}, nil
}

// instrumentHandler wraps the gateway's HTTP handler: a server span per
// request, continued from the caller's traceparent, and the
// http.server.request.duration histogram by method, route and status.
//
// /healthz is left out: the container probes it every few seconds.
func instrumentHandler(h http.Handler) http.Handler {
	return otelhttp.NewHandler(h, "payload-gateway",
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" }),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method + " " + routeOf(r) }),
	)
}

// routeOf names the route a request hit with its identifiers taken out, so
// span names (and the route label) do not grow with every payload id.
func routeOf(r *http.Request) string {
	switch {
	case payloadDownloadPathRe.MatchString(r.URL.Path):
		return "/v1/payloads/{id}/download"
	case strings.HasPrefix(r.URL.Path, "/v1/"):
		return "/v1/*"
	default:
		return "/"
	}
}

// backendTelemetryOptions traces calls to payload-manager and carries the
// trace context on them.
func backendTelemetryOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithStatsHandler(otelgrpc.NewClientHandler())}
}

var (
	downloadCounterOnce sync.Once
	downloadCounter     metric.Int64Counter
)

// recordDownloadBytes counts payload bytes served by GET
// /v1/payloads/{id}/download, by where the gateway read them from (disk or
// shm). The counter binds to the global meter provider on first use, which is
// after setupTelemetry.
func recordDownloadBytes(ctx context.Context, n int64, source string) {
	downloadCounterOnce.Do(func() {
		c, err := otel.Meter(instrumentationName).Int64Counter("payload.gateway.download.bytes",
			metric.WithUnit("By"), metric.WithDescription("Payload bytes served by the download endpoint"))
		if err == nil {
			downloadCounter = c
		}
	})
	if downloadCounter != nil && n > 0 {
		downloadCounter.Add(ctx, n, metric.WithAttributes(attribute.String("source", source)))
	}
}
