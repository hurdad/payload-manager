package middleware

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// The UUID rewrite sees every request path. For any path: the segment count
// is unchanged, at most the id segment of a payload, lease or ring-lease
// route changes, it changes only if it is a canonical UUID, and it becomes
// that UUID's 16 bytes as unpadded URL-safe base64.
func FuzzUUIDPathRewrite(f *testing.F) {
	for _, seed := range []string{
		"/v1/payloads/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5",
		"/v1/payloads/0193F1C2-7A3B-7C4D-8E5F-60718293A4B5/lineage",
		"/v1/leases/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5",
		"/v1/ring-leases/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5",
		"/v1/streams/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5",
		"/v1/payloads/not-a-uuid",
		"//0193f1c2-7a3b-7c4d-8e5f-60718293a4b5//",
		"/v1/payloads/0193f1c27a3b7c4d8e5f60718293a4b5",
		"/",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, path string) {
		in := &url.URL{Path: path}
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.URL = in
		var seen string
		WithUUIDPathRewrite(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			seen = r.URL.Path
		})).ServeHTTP(httptest.NewRecorder(), r)

		before := strings.Split(path, "/")
		after := strings.Split(seen, "/")
		if len(before) != len(after) {
			t.Fatalf("segment count changed: %q -> %q", path, seen)
		}
		isIDRoute := len(before) >= 4 && before[0] == "" && before[1] == "v1" &&
			(before[2] == "payloads" || before[2] == "leases" || before[2] == "ring-leases")
		for i := range before {
			if i != 3 || !isIDRoute || !uuidRe.MatchString(before[i]) {
				if before[i] != after[i] {
					t.Fatalf("segment %d of %q rewritten to %q", i, path, after[i])
				}
				continue
			}
			raw, err := base64.RawURLEncoding.DecodeString(after[i])
			if err != nil || len(raw) != 16 {
				t.Fatalf("UUID %q became %q, which is not 16 bytes of base64url", before[i], after[i])
			}
			if hex.EncodeToString(raw) != strings.ToLower(strings.ReplaceAll(before[i], "-", "")) {
				t.Fatalf("UUID %q became the bytes of a different id", before[i])
			}
		}
	})
}

// ParseOrigins reads -cors-origins. Every entry it returns is trimmed and
// non-empty, and none contains the separator.
func FuzzParseOrigins(f *testing.F) {
	for _, seed := range []string{"", "*", "https://a.example, https://b.example", " , ,", "http://x\t,\n"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, csv string) {
		for _, o := range ParseOrigins(csv) {
			if o == "" || o != strings.TrimSpace(o) || strings.Contains(o, ",") {
				t.Fatalf("ParseOrigins(%q) returned %q", csv, o)
			}
		}
	})
}
