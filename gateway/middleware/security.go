package middleware

import "net/http"

// ContentSecurityPolicy is what the embedded UI needs and no more: its own
// scripts, styles and API. 'unsafe-inline' is for styles only, which the UI's
// components set in style attributes. frame-ancestors stops another site
// putting the UI in a frame and steering clicks onto Delete.
const ContentSecurityPolicy = "default-src 'self'; " +
	"script-src 'self'; " +
	"style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; " +
	"connect-src 'self'; " +
	"object-src 'none'; " +
	"base-uri 'self'; " +
	"form-action 'self'; " +
	"frame-ancestors 'none'"

// WithSecurityHeaders sets the browser-facing headers on every response: the
// UI's pages and the API's alike, since the UI's own origin serves both. A
// handler that sets one of them itself is left with its own value.
func WithSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", ContentSecurityPolicy)
		h.Set("X-Frame-Options", "DENY") // for browsers older than frame-ancestors
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}
