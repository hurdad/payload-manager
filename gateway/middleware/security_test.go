package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSecurityHeadersAreOnEveryResponse(t *testing.T) {
	h := WithSecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))

	for _, path := range []string{"/", "/v1/payloads", "/missing"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))

		want := map[string]string{
			"X-Frame-Options":        "DENY",
			"X-Content-Type-Options": "nosniff",
			"Referrer-Policy":        "no-referrer",
		}
		for name, value := range want {
			if got := rec.Header().Get(name); got != value {
				t.Errorf("%s: %s = %q, want %q", path, name, got, value)
			}
		}
		csp := rec.Header().Get("Content-Security-Policy")
		for _, part := range []string{"default-src 'self'", "script-src 'self'", "frame-ancestors 'none'", "object-src 'none'"} {
			if !strings.Contains(csp, part) {
				t.Errorf("%s: Content-Security-Policy %q lacks %q", path, csp, part)
			}
		}
	}
}

// Scripts must not be allowed inline: that is what the policy is for.
func TestContentSecurityPolicyAllowsNoInlineScript(t *testing.T) {
	for _, directive := range strings.Split(ContentSecurityPolicy, ";") {
		d := strings.TrimSpace(directive)
		if strings.HasPrefix(d, "script-src") || strings.HasPrefix(d, "default-src") {
			if strings.Contains(d, "unsafe-inline") || strings.Contains(d, "unsafe-eval") {
				t.Errorf("%q allows inline or evaluated script", d)
			}
		}
	}
}
