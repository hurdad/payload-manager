package main

import (
	"encoding/base64"
	"strconv"
	"strings"
	"testing"
)

// The download filename goes into a quoted Content-Disposition header. Whatever
// the client puts in the URL, it must come out as nothing but [A-Za-z0-9_-],
// so no quote, CR, LF or ';' can end the header value or start a new one.
func FuzzSafePayloadIDForFilename(f *testing.F) {
	for _, seed := range []string{
		"AZPxwno7fE2OX2BxgpOktQ", "AZPxwno7fE2OX2BxgpOktQ==", `x"; filename="evil`, "a\r\nSet-Cookie: x=1", "../../etc/passwd", "",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, id string) {
		out := safePayloadIDForFilename(id)
		if strings.IndexFunc(out, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
		}) >= 0 {
			t.Fatalf("safePayloadIDForFilename(%q) = %q, which is not header-safe", id, out)
		}
	})
}

// decodeJSONUint64 reads offset and length from the lease response, as a JSON
// number or, as grpc-gateway writes uint64, a JSON string. Whatever it
// accepts is a real uint64 that reads back the same.
func FuzzDecodeJSONUint64(f *testing.F) {
	for _, seed := range []string{"0", "18446744073709551615", `"42"`, `"18446744073709551616"`, "-1", `""`, "1e3", `"4"`} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		n, err := decodeJSONUint64(raw)
		if err != nil {
			return
		}
		if back, err := decodeJSONUint64(strconv.FormatUint(n, 10)); err != nil || back != n {
			t.Fatalf("decodeJSONUint64(%q) = %d, which does not read back", raw, n)
		}
	})
}

// normalizePayloadID reads the id out of a download URL, and what it returns
// goes into the path of the gateway's own sub-requests. Whatever the client
// sends, an accepted id is 16 bytes of URL-safe base64 and nothing that could
// add a path segment, a query or a fragment.
func FuzzNormalizePayloadID(f *testing.F) {
	for _, seed := range []string{
		"ABEiM0RVZneImaq7zN3u_w", "ABEiM0RVZneImaq7zN3u_w==", "ABEiM0RVZneImaq7zN3u_w%3D%3D",
		"00112233-4455-6677-8899-aabbccddeeff", "+%2F8AAAAAAAAAAAAAAAAAAA",
		"x%20y", "spill%3F", "..%2F..%2Fadmin", "%zz", "",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, escaped string) {
		id, ok := normalizePayloadID(escaped)
		if !ok {
			return
		}
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(id, "="))
		if err != nil || len(raw) != 16 {
			t.Fatalf("normalizePayloadID(%q) accepted %q, which is not 16 bytes of base64url", escaped, id)
		}
	})
}
