package middleware

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"
)

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// idCollections are the /v1/<collection>/<id> routes whose id is 16 raw bytes
// on the wire: payload ids, lease ids and ring lease ids. Only there is a
// UUID a spelling of something else.
//
// The rewrite used to apply to every segment of every path, so a stream whose
// namespace or name happened to look like a UUID (callers do name streams
// after the job or device they belong to) could be created, since the name
// travels in the body, and then never read or deleted, since the path reached
// the server as 22 characters of base64. Ring ids are strings too.
var idCollections = map[string]struct{}{
	"payloads":    {},
	"leases":      {},
	"ring-leases": {},
}

// UUIDToBase64 returns the unpadded URL-safe base64 of a canonical UUID's 16
// bytes, the form grpc-gateway reads a bytes path parameter from. ok is false
// when s is not a canonical UUID.
func UUIDToBase64(s string) (string, bool) {
	if !uuidRe.MatchString(s) {
		return "", false
	}
	buf, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if err != nil || len(buf) != 16 {
		return "", false
	}
	return base64.RawURLEncoding.EncodeToString(buf), true
}

// RewriteUUIDPath returns path with the id segment of a payload, lease or
// ring-lease route converted from a canonical UUID to base64. Every other
// path, and every other segment, comes back unchanged.
func RewriteUUIDPath(path string) string {
	// "/v1/<collection>/<id>[/...]" splits to "", "v1", collection, id, ...
	parts := strings.SplitN(path, "/", 5)
	if len(parts) < 4 || parts[0] != "" || parts[1] != "v1" {
		return path
	}
	if _, ok := idCollections[parts[2]]; !ok {
		return path
	}
	encoded, ok := UUIDToBase64(parts[3])
	if !ok {
		return path
	}
	parts[3] = encoded
	return strings.Join(parts, "/")
}

// WithUUIDPathRewrite lets callers address payloads and leases by canonical
// UUID, which is how the UI, payloadctl and every log line spell them.
func WithUUIDPathRewrite(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rewritten := RewriteUUIDPath(r.URL.Path); rewritten != r.URL.Path {
			r.URL.Path = rewritten
			// RawPath spelled the old path. A UUID has nothing to escape, so
			// the rewritten path needs no raw form of its own.
			r.URL.RawPath = ""
		}
		next.ServeHTTP(w, r)
	})
}
