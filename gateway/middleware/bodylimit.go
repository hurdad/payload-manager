package middleware

import (
	"net/http"
	"strconv"
)

// DefaultMaxBodyBytes is twice the payload-manager's 4 MiB gRPC receive limit:
// JSON is larger than the protobuf it decodes to, but a body much past this
// can never become a message the backend accepts.
const DefaultMaxBodyBytes int64 = 8 << 20

// WithBodyLimit caps request bodies at max bytes. Without it a client could
// make the gateway buffer an arbitrarily large JSON body before the backend
// refused the message. A declared Content-Length over the cap is refused with
// 413 before anything is read; a body that streams past it (chunked, or a
// Content-Length that lies) fails its read at the cap, which grpc-gateway
// reports as a 400. max <= 0 disables the cap.
func WithBodyLimit(next http.Handler, max int64) http.Handler {
	if max <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > max {
			http.Error(w, "request body is larger than the "+strconv.FormatInt(max, 10)+"-byte limit", http.StatusRequestEntityTooLarge)
			return
		}
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = http.MaxBytesReader(w, r.Body, max)
		}
		next.ServeHTTP(w, r)
	})
}
