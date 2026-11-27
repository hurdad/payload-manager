package middleware

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// readAll answers with how much of the body it could read, or 400 when the
// read failed, which is what grpc-gateway does with a body it cannot decode.
func readAll() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "too large", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, strings.Repeat("x", len(b)))
	})
}

func TestBodyLimitPassesBodiesUnderTheCap(t *testing.T) {
	rec := httptest.NewRecorder()
	WithBodyLimit(readAll(), 10).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/x", strings.NewReader("0123456789")))
	if rec.Code != http.StatusOK || rec.Body.Len() != 10 {
		t.Fatalf("got %d with %d bytes, want 200 with all 10", rec.Code, rec.Body.Len())
	}
}

func TestBodyLimitRefusesADeclaredOversizeBodyUnread(t *testing.T) {
	called := false
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true })
	rec := httptest.NewRecorder()
	WithBodyLimit(next, 10).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/x", strings.NewReader("01234567890")))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if called {
		t.Error("the handler ran for a body over the cap")
	}
}

func TestBodyLimitStopsAnUndeclaredBodyAtTheCap(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/x", strings.NewReader(strings.Repeat("a", 100)))
	req.ContentLength = -1 // chunked: nothing to check up front
	rec := httptest.NewRecorder()
	WithBodyLimit(readAll(), 10).ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want the read to fail at the cap", rec.Code)
	}
}

func TestBodyLimitZeroDisablesIt(t *testing.T) {
	rec := httptest.NewRecorder()
	WithBodyLimit(readAll(), 0).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/x", strings.NewReader(strings.Repeat("a", 100))))
	if rec.Code != http.StatusOK || rec.Body.Len() != 100 {
		t.Fatalf("got %d with %d bytes, want the whole body", rec.Code, rec.Body.Len())
	}
}

func TestBodyLimitLeavesBodylessRequestsAlone(t *testing.T) {
	rec := httptest.NewRecorder()
	WithBodyLimit(readAll(), 10).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/x", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}
