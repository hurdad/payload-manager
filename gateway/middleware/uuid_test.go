package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// The UI and payloadctl both address payloads by canonical UUID, while the
// gRPC-gateway routes expect the 16 raw bytes as URL-safe base64. This rewrite
// is the only thing bridging the two, so a change to it breaks every payload
// route at once.

func capturePath(t *testing.T, in string) string {
	t.Helper()
	var seen string
	h := WithUUIDPathRewrite(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen = r.URL.Path
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, in, nil))
	return seen
}

func TestUUIDSegmentIsRewrittenToBase64(t *testing.T) {
	// 00112233-4455-6677-8899-aabbccddeeff -> the same 16 bytes, base64url.
	got := capturePath(t, "/v1/payloads/00112233-4455-6677-8899-aabbccddeeff")
	want := "/v1/payloads/ABEiM0RVZneImaq7zN3u_w"
	if got != want {
		t.Errorf("path = %q, want %q", got, want)
	}
}

func TestUUIDRewriteIsCaseInsensitive(t *testing.T) {
	lower := capturePath(t, "/v1/payloads/00112233-4455-6677-8899-aabbccddeeff")
	upper := capturePath(t, "/v1/payloads/00112233-4455-6677-8899-AABBCCDDEEFF")
	if lower != upper {
		t.Errorf("case changed the result: %q vs %q", lower, upper)
	}
}

func TestUUIDRewriteLeavesTrailingSegmentsAlone(t *testing.T) {
	got := capturePath(t, "/v1/payloads/00112233-4455-6677-8899-aabbccddeeff/download")
	want := "/v1/payloads/ABEiM0RVZneImaq7zN3u_w/download"
	if got != want {
		t.Errorf("path = %q, want %q", got, want)
	}
}

func TestNonUUIDSegmentsAreUntouched(t *testing.T) {
	for _, path := range []string{
		"/v1/payloads",
		"/v1/streams/ns/name",
		"/v1/payloads/not-a-uuid",
		// One hex digit short: must not be rewritten into something shorter.
		"/v1/payloads/00112233-4455-6677-8899-aabbccddeef",
	} {
		if got := capturePath(t, path); got != path {
			t.Errorf("path %q was rewritten to %q", path, got)
		}
	}
}

// A stream is addressed by namespace and name, both free text, and a ring by
// a string id. A caller that names one after a device or job UUID must still
// be able to read and delete it: the rewrite used to turn those segments into
// base64 as well, so the server was asked for a stream that does not exist.
func TestUUIDNamedStreamsAndRingsAreNotRewritten(t *testing.T) {
	const u = "00112233-4455-6677-8899-aabbccddeeff"
	for _, path := range []string{
		"/v1/streams/" + u + "/" + u,
		"/v1/streams/ns/" + u + "/entries",
		"/v1/streams/" + u + "/name/subscribe",
		"/v1/rings/" + u + "/map",
		"/v1/rings/" + u + "/slots/3/lease",
		// Only the id segment of a payload route, not a later one.
		"/v1/payloads/spill/" + u,
		// Not under /v1 at all: the UI's own routes and static files.
		"/payloads/" + u,
		"/" + u,
	} {
		if got := capturePath(t, path); got != path {
			t.Errorf("path %q was rewritten to %q", path, got)
		}
	}
}

func TestUUIDRewriteCoversEveryRouteThatTakesABinaryID(t *testing.T) {
	const u = "00112233-4455-6677-8899-aabbccddeeff"
	const b = "ABEiM0RVZneImaq7zN3u_w"
	for in, want := range map[string]string{
		"/v1/payloads/" + u + "/lease":           "/v1/payloads/" + b + "/lease",
		"/v1/payloads/" + u + "/metadata/events": "/v1/payloads/" + b + "/metadata/events",
		"/v1/leases/" + u:                        "/v1/leases/" + b,
		"/v1/ring-leases/" + u:                   "/v1/ring-leases/" + b,
		// The parent of a lineage edge is in the body; a second UUID in the
		// path is not an id and stays as it is.
		"/v1/payloads/" + u + "/" + u: "/v1/payloads/" + b + "/" + u,
	} {
		if got := capturePath(t, in); got != want {
			t.Errorf("path %q became %q, want %q", in, got, want)
		}
	}
}
