package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// The default matcher dropped these, so every trace ended at the gateway.
func TestTraceContextHeadersReachTheBackend(t *testing.T) {
	for _, h := range []string{"traceparent", "Traceparent", "tracestate", "TraceState"} {
		key, ok := incomingHeaderMatcher(h)
		if !ok {
			t.Fatalf("%s is not forwarded", h)
		}
		if key != "traceparent" && key != "tracestate" {
			t.Fatalf("%s forwarded as %q, want its own name", h, key)
		}
	}
}

// With export off, the propagator is still installed, so a caller's trace
// context survives the gateway and reaches the backend call.
func TestACallersTraceContinuesWithTelemetryOff(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	shutdown, err := setupTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var seen trace.SpanContext
	h := instrumentHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = trace.SpanContextFromContext(r.Context())
		carrier := propagation.HeaderCarrier{}
		otel.GetTextMapPropagator().Inject(r.Context(), carrier)
		if got := carrier.Get("traceparent"); got == "" {
			t.Error("nothing would be injected into the backend call")
		}
	}))
	req := httptest.NewRequest(http.MethodGet, "/v1/payloads", nil)
	req.Header.Set("traceparent", parent)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if got := seen.TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace id %q, want the caller's", got)
	}
}

func TestTelemetryNeedsAnEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	if telemetryEnabled() {
		t.Fatal("enabled with no endpoint")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://alloy:4317")
	if !telemetryEnabled() {
		t.Fatal("not enabled with an endpoint")
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	if telemetryEnabled() {
		t.Fatal("OTEL_SDK_DISABLED ignored")
	}
}

// Span names carry the route, not the path, so they do not grow per payload.
func TestRouteNamesAreBounded(t *testing.T) {
	cases := map[string]string{
		"/v1/payloads/AAAAAAAAAAAAAAAAAAAAAA/download": "/v1/payloads/{id}/download",
		"/v1/payloads:list":                            "/v1/*",
		"/assets/index.js":                             "/",
	}
	for path, want := range cases {
		if got := routeOf(httptest.NewRequest(http.MethodGet, path, nil)); got != want {
			t.Errorf("routeOf(%q) = %q, want %q", path, got, want)
		}
	}
}

// The wrapper must not hide the ResponseWriter's ReaderFrom, which is how a
// download reaches sendfile, and must still count what passes through it.
func TestCountingWriterKeepsReaderFrom(t *testing.T) {
	rec := httptest.NewRecorder()
	var w http.ResponseWriter = &countingResponseWriter{ResponseWriter: rec}
	rf, ok := w.(io.ReaderFrom)
	if !ok {
		t.Fatal("countingResponseWriter does not implement io.ReaderFrom")
	}
	n, err := rf.ReadFrom(io.LimitReader(strings.NewReader(strings.Repeat("x", 100000)), 70000))
	if err != nil || n != 70000 {
		t.Fatalf("ReadFrom = %d, %v", n, err)
	}
	if got := w.(*countingResponseWriter).n; got != 70000 {
		t.Fatalf("counted %d, want 70000", got)
	}
	if rec.Body.Len() != 70000 {
		t.Fatalf("wrote %d bytes, want 70000", rec.Body.Len())
	}
}
