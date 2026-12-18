package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
)

// withPayloadDownload is the one handler that does not proxy: it re-enters the
// gateway's own mux with synthesized sub-requests (lease, release). Those requests used to be built from scratch, carrying none of the
// caller's headers, which is invisible while the API is unauthenticated and
// breaks every download the moment it is not.
//
// These tests pin the propagation. The alternative fix — exempting
// internally-generated requests from auth — would turn this endpoint into a way
// to call any API method unauthenticated, since the client controls the URL that
// reaches it.

// recordingMux stands in for the gRPC-gateway mux, answering the
// sub-requests plausibly while recording the headers each one arrived with.
// The lease's placement follows tier: ram (shmName), gpu, or disk (diskPath).
type recordingMux struct {
	mu       sync.Mutex
	seen     map[string]http.Header
	bodies   map[string]string
	tier     string
	diskPath string
	shmName  string
	length   int

	// leaseIDs are handed out in order, the last one repeatedly; empty means
	// testLeaseID. leaseTTL, when set, puts an expiry that far ahead on each.
	leaseIDs []string
	leaseTTL time.Duration
	acquired []string // lease ids handed out, in order
	released []string // lease ids released, in order, as the path spelled them
	// releaseHook, when set, runs inside the release sub-request.
	releaseHook func(r *http.Request)
}

// 16 bytes of 0xff: the standard base64 the server answers with is all '/',
// the worst case for a release path.
const (
	testLeaseID        = "/////////////////////w=="
	testLeaseIDURLSafe = "_____________________w=="
)

func (m *recordingMux) nextLeaseID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := testLeaseID
	if n := len(m.leaseIDs); n > 0 {
		id = m.leaseIDs[min(len(m.acquired), n-1)]
	}
	m.acquired = append(m.acquired, id)
	return id
}

func (m *recordingMux) leaseCounts() (acquired, released []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.acquired...), append([]string(nil), m.released...)
}

func (m *recordingMux) record(path string, h http.Header) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.seen == nil {
		m.seen = map[string]http.Header{}
	}
	m.seen[path] = h.Clone()
}

func (m *recordingMux) paths() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.seen))
	for p := range m.seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func (m *recordingMux) saw(path string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.seen[path]
	return ok
}

func (m *recordingMux) authFor(path string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[path].Get("Authorization")
}

func (m *recordingMux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := r.Method + " " + r.URL.Path
	m.record(key, r.Header)
	if r.Body != nil {
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		if m.bodies == nil {
			m.bodies = map[string]string{}
		}
		m.bodies[key] = string(body)
		m.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")

	switch {
	case strings.HasSuffix(r.URL.Path, "/snapshot"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"payloadDescriptor": map[string]any{"tier": m.tier},
		})
	case r.URL.Path == "/v1/payloads/spill":
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
	case strings.HasSuffix(r.URL.Path, "/lease"):
		desc := map[string]any{"tier": m.tier}
		switch m.tier {
		case "TIER_RAM":
			desc["ram"] = map[string]any{"shmName": m.shmName, "lengthBytes": strconv.Itoa(m.length)}
		case "TIER_GPU":
			desc["gpu"] = map[string]any{"deviceId": 0, "lengthBytes": strconv.Itoa(m.length)}
		default:
			desc["disk"] = map[string]any{
				"path":        m.diskPath,
				"offsetBytes": "0",
				"lengthBytes": strconv.Itoa(m.length),
			}
		}
		resp := map[string]any{
			"leaseId":           map[string]any{"value": m.nextLeaseID()},
			"payloadDescriptor": desc,
		}
		if m.leaseTTL > 0 {
			resp["leaseExpiresAt"] = time.Now().Add(m.leaseTTL).UTC().Format(time.RFC3339Nano)
		}
		_ = json.NewEncoder(w).Encode(resp)
	case strings.HasPrefix(r.URL.Path, "/v1/leases/"):
		if m.releaseHook != nil {
			m.releaseHook(r)
		}
		m.mu.Lock()
		m.released = append(m.released, strings.TrimPrefix(r.URL.Path, "/v1/leases/"))
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// downloadOnce drives one full download through withPayloadDownload and returns
// the recorder plus the mux that observed the sub-requests.
func downloadOnce(t *testing.T, tier, authHeader string) (*httptest.ResponseRecorder, *recordingMux) {
	t.Helper()
	return downloadWith(t, &recordingMux{tier: tier}, authHeader)
}

// downloadWith fills in a payload file on "disk" and a segment in a stand-in
// shm root (unless the mux names its own), then runs one download.
func downloadWith(t *testing.T, m *recordingMux, authHeader string) (*httptest.ResponseRecorder, *recordingMux) {
	t.Helper()

	dir := t.TempDir()
	shm := t.TempDir()
	content := []byte("payload-bytes")
	diskPath := filepath.Join(dir, "payload.bin")
	if err := os.WriteFile(diskPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	// A segment is page-rounded, so it is longer than the payload: only
	// lengthBytes of it may be served.
	if err := os.WriteFile(filepath.Join(shm, "pm-seg"), append([]byte("payload-bytes"), make([]byte, 64)...), 0o600); err != nil {
		t.Fatal(err)
	}
	if m.diskPath == "" {
		m.diskPath = diskPath
	}
	if m.shmName == "" {
		m.shmName = "/pm-seg"
	}
	if m.length == 0 {
		m.length = len(content)
	}
	h := withPayloadDownload(m, dir, shm)

	req := httptest.NewRequest(http.MethodGet, "/v1/payloads/ABEiM0RVZneImaq7zN3u_w/download", nil)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
		req.Header.Set("X-Request-Id", "req-42")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec, m
}

func TestDownloadPropagatesCredentialsToEverySubRequest(t *testing.T) {
	rec, m := downloadOnce(t, "TIER_RAM", "Bearer token-xyz")

	if rec.Code != http.StatusOK {
		t.Fatalf("download failed: %d %q", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "payload-bytes" {
		t.Errorf("body = %q", got)
	}

	want := []string{
		"DELETE /v1/leases/" + testLeaseIDURLSafe,
		"POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w/lease",
	}
	got := m.paths()
	if len(got) != len(want) {
		t.Fatalf("sub-requests = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sub-requests = %v, want %v", got, want)
		}
	}

	// The assertion that matters: every one of them carried the credential.
	for _, p := range want {
		if auth := m.authFor(p); auth != "Bearer token-xyz" {
			t.Errorf("sub-request %q carried Authorization %q, want the caller's token", p, auth)
		}
	}
}

func TestDownloadPropagatesRequestID(t *testing.T) {
	_, m := downloadOnce(t, "TIER_RAM", "Bearer token-xyz")
	m.mu.Lock()
	defer m.mu.Unlock()
	for p, h := range m.seen {
		if got := h.Get("X-Request-Id"); got != "req-42" {
			t.Errorf("sub-request %q carried X-Request-Id %q, want req-42", p, got)
		}
	}
}

func TestDownloadWithoutCredentialsSendsNone(t *testing.T) {
	// No Authorization in, none forged on the way out — the handler must not
	// invent a credential of its own.
	_, m := downloadOnce(t, "TIER_DISK_HOT", "")
	m.mu.Lock()
	defer m.mu.Unlock()
	for p, h := range m.seen {
		if got := h.Get("Authorization"); got != "" {
			t.Errorf("sub-request %q carried Authorization %q, want none", p, got)
		}
	}
}

// A GET must never move a payload down a tier: it used to spill RAM and GPU
// payloads to disk before serving them, so a link preview could evict hot data.
func TestDownloadNeverSpills(t *testing.T) {
	for _, tier := range []string{"TIER_RAM", "TIER_GPU", "TIER_DISK_HOT", "TIER_DISK_COLD", "TIER_OBJECT"} {
		_, m := downloadOnce(t, tier, "Bearer t")
		for _, p := range m.paths() {
			if strings.Contains(p, "/spill") || strings.HasSuffix(p, "/promote") {
				t.Errorf("%s: download sent %q; a GET must not change placement downward", tier, p)
			}
		}
	}
}

func TestDownloadServesRamFromSharedMemory(t *testing.T) {
	rec, _ := downloadOnce(t, "TIER_RAM", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("download failed: %d %q", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "payload-bytes" {
		t.Errorf("body = %q, want the payload's bytes and none of the segment's padding", got)
	}
	if got := rec.Header().Get("Content-Length"); got != "13" {
		t.Errorf("Content-Length = %q, want 13", got)
	}
}

func TestDownloadServesDisk(t *testing.T) {
	rec, _ := downloadOnce(t, "TIER_DISK_HOT", "")
	if rec.Code != http.StatusOK || rec.Body.String() != "payload-bytes" {
		t.Fatalf("download = %d %q", rec.Code, rec.Body.String())
	}
}

func TestDownloadRamWithoutTheServersSharedMemoryIs503(t *testing.T) {
	// The segment is not under this gateway's shm root: it is not in the
	// server's IPC namespace. Say so, without the path.
	rec, _ := downloadWith(t, &recordingMux{tier: "TIER_RAM", shmName: "/pm-elsewhere"}, "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d %q, want 503", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ipc: host") {
		t.Errorf("body %q does not say how to fix it", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "pm-elsewhere") || strings.Contains(rec.Body.String(), os.TempDir()) {
		t.Errorf("body %q leaks a path", rec.Body.String())
	}
}

func TestDownloadGpuIsRefusedNotSpilled(t *testing.T) {
	rec, m := downloadOnce(t, "TIER_GPU", "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d %q, want 409", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "POST /v1/payloads/spill") {
		t.Errorf("body %q does not point at the explicit spill", rec.Body.String())
	}
	if !m.saw("DELETE /v1/leases/" + testLeaseIDURLSafe) {
		t.Error("the lease taken for a refused GPU download was not released")
	}
}

func TestDownloadRefusesAnShmNameThatLeavesTheRoot(t *testing.T) {
	for _, name := range []string{"/../etc/passwd", "a/b", "..", "/"} {
		rec, _ := downloadWith(t, &recordingMux{tier: "TIER_RAM", shmName: name}, "")
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("shm name %q: status = %d %q, want 500", name, rec.Code, rec.Body.String())
		}
	}
}

func TestDownloadOfAMissingDiskFileHidesThePath(t *testing.T) {
	rec, _ := downloadWith(t, &recordingMux{tier: "TIER_DISK_HOT", diskPath: "/nonexistent/secret/dir/p.bin"}, "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "secret") {
		t.Errorf("body %q leaks the server's filesystem path", rec.Body.String())
	}
}

func TestNonDownloadPathsPassStraightThrough(t *testing.T) {
	m := &recordingMux{}
	h := withPayloadDownload(m, t.TempDir(), t.TempDir())

	// Wrong method on the download path, and an unrelated path.
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/payloads/ABEiM0RVZneImaq7zN3u_w/download"},
		{http.MethodGet, "/v1/payloads"},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if !m.saw(tc.method + " " + tc.path) {
			t.Errorf("%s %s did not reach the wrapped handler", tc.method, tc.path)
		}
	}
}

// ---------------------------------------------------------------------------
// Header forwarding
// ---------------------------------------------------------------------------

func TestAuthorizationReachesTheBackendUnrenamed(t *testing.T) {
	// grpc-gateway's default matcher forwards Authorization as
	// "grpcgateway-authorization". The server reads "authorization", so the
	// default would make every gateway request fail authentication while direct
	// gRPC clients succeeded — and nothing on either side would say why.
	for _, spelling := range []string{"Authorization", "authorization", "AUTHORIZATION"} {
		key, ok := incomingHeaderMatcher(spelling)
		if !ok {
			t.Errorf("%q was not forwarded at all", spelling)
			continue
		}
		if key != "authorization" {
			t.Errorf("%q forwarded as %q, want %q", spelling, key, "authorization")
		}
	}
}

func TestDefaultMatcherWouldRenameAuthorization(t *testing.T) {
	// Pins the premise the override exists for. If a future grpc-gateway stops
	// renaming Authorization, this fails and incomingHeaderMatcher can go.
	key, ok := runtime.DefaultHeaderMatcher("Authorization")
	if !ok {
		t.Fatal("DefaultHeaderMatcher now drops Authorization entirely")
	}
	if key == "authorization" {
		t.Fatal("DefaultHeaderMatcher no longer renames Authorization; the override is obsolete")
	}
	// v2.28 returns "grpcgateway-Authorization" — the prefix is lowercase but
	// the header's own casing is preserved. It reaches the server lowercased
	// regardless, since gRPC normalises metadata keys on the wire, but either
	// way it is not "authorization" and the server would never find it.
	if !strings.HasPrefix(strings.ToLower(key), "grpcgateway-") {
		t.Errorf("DefaultHeaderMatcher maps Authorization to %q, an unexpected form", key)
	}
}

func TestOtherHeadersKeepTheDefaultBehaviour(t *testing.T) {
	// The override must not otherwise replace grpc-gateway's own policy.
	// Since v2.33 that policy no longer forwards Grpc-Metadata-* headers: they
	// let any HTTP client set any gRPC metadata key the server reads. Nothing
	// here sends them, so the gateway keeps that safer default.
	if key, ok := incomingHeaderMatcher("Grpc-Metadata-X-Thing"); ok {
		t.Errorf("a client-chosen Grpc-Metadata- header is forwarded again, as %q", key)
	}
	if key, ok := incomingHeaderMatcher("Content-Type"); !ok || !strings.HasPrefix(strings.ToLower(key), "grpcgateway-") {
		t.Errorf("permanent headers no longer reach the server: got %q, %v", key, ok)
	}
	if _, ok := incomingHeaderMatcher("X-Not-Forwarded"); ok {
		t.Error("an arbitrary header is now forwarded; the default matcher was bypassed")
	}
}

func TestBackendDialOptions(t *testing.T) {
	// No CA means plaintext, which is what every pre-TLS deployment gets.
	if opts, err := backendDialOptions("", ""); err != nil || len(opts) != 1 {
		t.Errorf("plaintext dial: %v, %d options", err, len(opts))
	}

	// A server name with nothing to verify against is a configuration mistake
	// that would otherwise be silently ignored.
	if _, err := backendDialOptions("", "payload-manager"); err == nil {
		t.Error("-grpc-server-name without -grpc-ca was accepted")
	}

	if _, err := backendDialOptions(filepath.Join(t.TempDir(), "absent.pem"), ""); err == nil {
		t.Error("a missing CA file was accepted")
	}

	// AppendCertsFromPEM reports only a bool, so a file that is not PEM would
	// otherwise surface much later as a handshake failure.
	junk := filepath.Join(t.TempDir(), "junk.pem")
	if err := os.WriteFile(junk, []byte("this is not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := backendDialOptions(junk, ""); err == nil {
		t.Error("a non-PEM CA file was accepted")
	}
}

// ---------------------------------------------------------------------------
// The id in a download URL
// ---------------------------------------------------------------------------

// downloadRequest builds GET /v1/payloads/<id>/download as a server parses it
// off the wire, where id is still percent-encoded: Path decoded, RawPath as
// sent. httptest.NewRequest would refuse some of these ids itself.
func downloadRequest(t *testing.T, escapedID string) *http.Request {
	t.Helper()
	decoded, err := url.PathUnescape(escapedID)
	if err != nil {
		t.Fatalf("id %q: %v", escapedID, err)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.URL.Path = "/v1/payloads/" + decoded + "/download"
	req.URL.RawPath = "/v1/payloads/" + escapedID + "/download"
	if got := req.URL.EscapedPath(); got != req.URL.RawPath {
		t.Fatalf("id %q: the request would carry %q, not the path under test", escapedID, got)
	}
	return req
}

// The id segment is the client's and used to be percent-decoded and pasted
// into the path of the sub-requests. A decoded space made the request parser
// panic, before any authentication; a decoded '?' or '/' turned the lease
// request into a request for some other route, made as the caller.
func TestDownloadRejectsAnIDThatIsNotAPayloadID(t *testing.T) {
	for _, id := range []string{
		"x%20y",                      // panicked in httptest.NewRequest
		"spill%3F",                   // became POST /v1/payloads/spill?/lease
		"spill%3Fx=",                 //
		"spill%23",                   // '#'
		"..%2F..%2Fadmin%2Fstats%3F", // another route altogether
		"%0d%0aX-Injected:%201",      // header injection material
		"not-a-uuid",                 //
		"ABEiM0RVZneImaq7zN3u_",      // one character short
		"ABEiM0RVZneImaq7zN3u_w=",    // half padded
		"ABEiM0RVZneImaq7zN3u_wAA",   // 18 bytes
		"00112233-4455-6677-8899-aabbccddeef",
	} {
		m := &recordingMux{tier: "TIER_DISK_HOT"}
		h := withPayloadDownload(m, t.TempDir(), t.TempDir())
		req := downloadRequest(t, id)
		rec := httptest.NewRecorder()

		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("id %q: handler panicked: %v", id, p)
				}
			}()
			h.ServeHTTP(rec, req)
		}()

		if rec.Code != http.StatusBadRequest {
			t.Errorf("id %q: status = %d %q, want 400", id, rec.Code, rec.Body.String())
		}
		if got := m.paths(); len(got) != 0 {
			t.Errorf("id %q: sub-requests were sent: %v", id, got)
		}
	}
}

func TestDownloadAcceptsEverySpellingOfAnID(t *testing.T) {
	// 0xfb 0xff ... encodes to "+/" in the standard alphabet, the two
	// characters that differ.
	const leasePath = "POST /v1/payloads/-_8AAAAAAAAAAAAAAAAAAA/lease"
	for id, want := range map[string]string{
		"ABEiM0RVZneImaq7zN3u_w":               "POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w/lease",
		"ABEiM0RVZneImaq7zN3u_w==":             "POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w==/lease",
		"ABEiM0RVZneImaq7zN3u_w%3D%3D":         "POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w==/lease",
		"00112233-4455-6677-8899-aabbccddeeff": "POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w/lease",
		"00112233-4455-6677-8899-AABBCCDDEEFF": "POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w/lease",
		"-_8AAAAAAAAAAAAAAAAAAA":               leasePath,
		"+%2F8AAAAAAAAAAAAAAAAAAA":             leasePath,
		"%2B%2F8AAAAAAAAAAAAAAAAAAA":           leasePath,
	} {
		m := &recordingMux{tier: "TIER_DISK_HOT"}
		dir := t.TempDir()
		m.diskPath = filepath.Join(dir, "p.bin")
		m.length = 3
		if err := os.WriteFile(m.diskPath, []byte("abc"), 0o600); err != nil {
			t.Fatal(err)
		}
		h := withPayloadDownload(m, dir, t.TempDir())
		req := downloadRequest(t, id)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Body.String() != "abc" {
			t.Errorf("id %q: download = %d %q", id, rec.Code, rec.Body.String())
		}
		if !m.saw(want) {
			t.Errorf("id %q: sub-requests = %v, want %q among them", id, m.paths(), want)
		}
	}
}

// Sub-requests are served requests as far as the mux can tell: the caller's
// Host and address, not httptest's "example.com" and 192.0.2.1.
func TestSubRequestsCarryTheCallersHostAndAddress(t *testing.T) {
	var hosts, addrs []string
	var mu sync.Mutex
	m := &recordingMux{tier: "TIER_DISK_HOT"}
	spy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hosts, addrs = append(hosts, r.Host), append(addrs, r.RemoteAddr)
		mu.Unlock()
		m.ServeHTTP(w, r)
	})
	dir := t.TempDir()
	m.diskPath = filepath.Join(dir, "p.bin")
	m.length = 3
	if err := os.WriteFile(m.diskPath, []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/payloads/ABEiM0RVZneImaq7zN3u_w/download", nil)
	req.Host, req.RemoteAddr = "pm.example:8443", "10.1.2.3:55555"
	withPayloadDownload(spy, dir, t.TempDir()).ServeHTTP(httptest.NewRecorder(), req)

	if len(hosts) != 2 {
		t.Fatalf("saw %d sub-requests, want the lease and its release", len(hosts))
	}
	for i := range hosts {
		if hosts[i] != "pm.example:8443" || addrs[i] != "10.1.2.3:55555" {
			t.Errorf("sub-request %d had Host %q and RemoteAddr %q", i, hosts[i], addrs[i])
		}
	}
}

// ---------------------------------------------------------------------------
// The lease a download holds
// ---------------------------------------------------------------------------

// The server answers with standard base64. About one lease id in four has a
// '/' in it, which used to go into the release path as it was.
func TestDownloadReleasesALeaseWhoseIDContainsASlash(t *testing.T) {
	rec, m := downloadOnce(t, "TIER_DISK_HOT", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("download failed: %d %q", rec.Code, rec.Body.String())
	}
	_, released := m.leaseCounts()
	if len(released) != 1 || released[0] != testLeaseIDURLSafe {
		t.Errorf("released %q, want exactly %q", released, testLeaseIDURLSafe)
	}
}

func TestDownloadAsksForTheLongestLease(t *testing.T) {
	_, m := downloadOnce(t, "TIER_DISK_HOT", "")
	m.mu.Lock()
	body := m.bodies["POST /v1/payloads/ABEiM0RVZneImaq7zN3u_w/lease"]
	m.mu.Unlock()
	var req struct {
		MinLeaseDurationMs string `json:"minLeaseDurationMs"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("lease request body %q: %v", body, err)
	}
	ms, err := strconv.ParseInt(req.MinLeaseDurationMs, 10, 64)
	// The server clamps to leases.max_lease; an hour is beyond any sane one.
	if err != nil || ms < time.Hour.Milliseconds() {
		t.Errorf("minLeaseDurationMs = %q, want at least an hour so the server's maximum applies", req.MinLeaseDurationMs)
	}
}

func TestRenewDelay(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	for _, tc := range []struct {
		name, expiresAt string
		want            time.Duration
	}{
		{"half of what is left", at(2 * time.Minute), time.Minute},
		{"never a busy loop", at(100 * time.Millisecond), minRenewInterval},
		{"no expiry in the response", "", fallbackRenewInterval},
		{"not a timestamp", "soon", fallbackRenewInterval},
		{"already past by this clock", at(-time.Minute), fallbackRenewInterval},
	} {
		if got := renewDelay(tc.expiresAt, now); got != tc.want {
			t.Errorf("%s: renewDelay = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func leaseIDs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("AAAAAAAAAAAAAAAAAAA%03d==", i)
	}
	return out
}

// A download that outlasts its lease used to finish unprotected. The lease is
// now replaced before it runs out, and every lease taken is released.
func TestHeldLeaseIsRenewedUntilReleased(t *testing.T) {
	oldMin := minRenewInterval
	minRenewInterval = 5 * time.Millisecond
	defer func() { minRenewInterval = oldMin }()

	m := &recordingMux{tier: "TIER_DISK_HOT", diskPath: "/x", length: 1, leaseIDs: leaseIDs(200), leaseTTL: 40 * time.Millisecond}
	c := caller{ctx: context.Background(), header: http.Header{"Authorization": {"Bearer t"}}}

	first, _, err := acquireReadLease(m, c, "ABEiM0RVZneImaq7zN3u_w")
	if err != nil {
		t.Fatal(err)
	}
	release := holdLease(m, c, "ABEiM0RVZneImaq7zN3u_w", first)

	deadline := time.Now().Add(10 * time.Second)
	for {
		if acquired, _ := m.leaseCounts(); len(acquired) >= 4 {
			break
		}
		if time.Now().After(deadline) {
			acquired, _ := m.leaseCounts()
			t.Fatalf("the lease was renewed %d times in 10 s, want at least 3", len(acquired)-1)
		}
		time.Sleep(2 * time.Millisecond)
	}
	release()

	acquired, released := m.leaseCounts()
	if len(released) != len(acquired) {
		t.Fatalf("acquired %d leases and released %d: %v / %v", len(acquired), len(released), acquired, released)
	}
	// In order: each lease is released only once the next one is held, so the
	// payload is never without one.
	for i := range acquired {
		if released[i] != acquired[i] {
			t.Fatalf("release %d was %q, want %q", i, released[i], acquired[i])
		}
	}
	if auth := m.authFor("DELETE /v1/leases/" + acquired[1]); auth != "Bearer t" {
		t.Errorf("a renewal's release carried Authorization %q, want the caller's", auth)
	}

	// Nothing more after release.
	time.Sleep(60 * time.Millisecond)
	if again, _ := m.leaseCounts(); len(again) != len(acquired) {
		t.Errorf("renewal went on after release: %d leases, then %d", len(acquired), len(again))
	}
}

func TestLeaseRenewalStopsWhenTheCallerGoesAway(t *testing.T) {
	oldMin := minRenewInterval
	minRenewInterval = 5 * time.Millisecond
	defer func() { minRenewInterval = oldMin }()

	m := &recordingMux{tier: "TIER_DISK_HOT", diskPath: "/x", length: 1, leaseIDs: leaseIDs(200), leaseTTL: 40 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	c := caller{ctx: ctx, header: http.Header{}}
	first, _, err := acquireReadLease(m, c, "ABEiM0RVZneImaq7zN3u_w")
	if err != nil {
		t.Fatal(err)
	}
	release := holdLease(m, c, "ABEiM0RVZneImaq7zN3u_w", first)
	cancel()
	time.Sleep(60 * time.Millisecond)
	before, _ := m.leaseCounts()
	time.Sleep(60 * time.Millisecond)
	after, _ := m.leaseCounts()
	if len(after) != len(before) {
		t.Errorf("renewal continued for a caller that is gone: %d leases, then %d", len(before), len(after))
	}
	// The release still happens, on a context of its own.
	release()
	acquired, released := m.leaseCounts()
	if len(released) != len(acquired) {
		t.Errorf("acquired %v, released %v", acquired, released)
	}
}

// The release is detached from the caller, so it needs an end of its own:
// against a backend that never answers it used to wait for ever.
func TestLeaseReleaseIsDetachedButBounded(t *testing.T) {
	var (
		hadDeadline atomic.Bool
		within      atomic.Int64
		cancelled   atomic.Bool
	)
	m := &recordingMux{tier: "TIER_DISK_HOT"}
	m.releaseHook = func(r *http.Request) {
		if d, ok := r.Context().Deadline(); ok {
			hadDeadline.Store(true)
			within.Store(int64(time.Until(d)))
		}
		cancelled.Store(r.Context().Err() != nil)
	}
	dir := t.TempDir()
	m.diskPath = filepath.Join(dir, "p.bin")
	m.length = 3
	if err := os.WriteFile(m.diskPath, []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}

	// The client has already gone: the lease must be released all the same.
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/v1/payloads/ABEiM0RVZneImaq7zN3u_w/download", nil).WithContext(ctx)
	h := withPayloadDownload(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.ServeHTTP(w, r)
		if strings.HasSuffix(r.URL.Path, "/lease") {
			cancel()
		}
	}), dir, t.TempDir())
	h.ServeHTTP(httptest.NewRecorder(), req)

	if _, released := m.leaseCounts(); len(released) != 1 {
		t.Fatalf("released %v, want the one lease", released)
	}
	if cancelled.Load() {
		t.Error("the release ran on the caller's cancelled context")
	}
	if !hadDeadline.Load() {
		t.Fatal("the release has no deadline")
	}
	if d := time.Duration(within.Load()); d <= 0 || d > releaseTimeout {
		t.Errorf("the release deadline is %v away, want within %v", d, releaseTimeout)
	}
}

// ---------------------------------------------------------------------------
// Server timeouts
// ---------------------------------------------------------------------------

// ReadTimeout is there for slow request bodies. This holds that it does not
// also end a response that outlasts it, which is what a stream subscription
// and a large download are. The timeouts are scaled down; the server is
// otherwise the one main() runs.
func TestReadTimeoutDoesNotCutALongResponse(t *testing.T) {
	const chunks = 10
	var cut atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		rc := http.NewResponseController(w)
		for i := 0; i < chunks; i++ {
			select {
			case <-r.Context().Done():
				cut.Add(1)
				return
			case <-time.After(100 * time.Millisecond):
			}
			if _, err := fmt.Fprintf(w, "chunk %d\n", i); err != nil {
				cut.Add(1)
				return
			}
			_ = rc.Flush()
		}
	})

	for _, proto := range []string{"HTTP/1.1", "HTTP/2"} {
		srv := newHTTPServer("", handler)
		if srv.ReadTimeout == 0 {
			t.Skip("the server has no ReadTimeout; nothing to hold")
		}
		// A second of response against 300 ms of ReadTimeout, in the
		// proportion of a 100 s stream against the real 30 s.
		srv.ReadHeaderTimeout = 200 * time.Millisecond
		srv.ReadTimeout = 300 * time.Millisecond
		srv.ErrorLog = log.New(io.Discard, "", 0)

		ts := httptest.NewUnstartedServer(nil)
		ts.Config = srv
		if proto == "HTTP/2" {
			ts.EnableHTTP2 = true
			ts.StartTLS()
		} else {
			ts.Start()
		}

		for _, method := range []string{http.MethodGet, http.MethodPost} {
			var body io.Reader
			if method == http.MethodPost {
				body = bytes.NewReader([]byte(`{"x":1}`))
			}
			req, err := http.NewRequest(method, ts.URL+"/v1/streams/ns/name/subscribe", body)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatalf("%s %s: %v", proto, method, err)
			}
			got, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.Proto != proto && !(proto == "HTTP/2" && resp.ProtoMajor == 2) {
				t.Fatalf("%s %s: spoke %s", proto, method, resp.Proto)
			}
			if err != nil {
				t.Errorf("%s %s: response cut after %d bytes: %v", proto, method, len(got), err)
			}
			if n := strings.Count(string(got), "chunk"); n != chunks {
				t.Errorf("%s %s: got %d of %d chunks", proto, method, n, chunks)
			}
		}
		// The control: the timeout is armed, and does end a request whose
		// body stops arriving. Without this the test above would also pass on
		// a server with no ReadTimeout at all.
		if proto == "HTTP/1.1" {
			conn, err := net.Dial("tcp", ts.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.WriteString(conn, "POST /v1/payloads HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\nhalf")
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			started := time.Now()
			_, _ = io.ReadAll(conn) // returns when the server gives up on the body
			conn.Close()
			if took := time.Since(started); took > 3*time.Second {
				t.Errorf("a stalled request body was still being waited for after %v; ReadTimeout is %v", took, srv.ReadTimeout)
			}
			if n := cut.Swap(0); n != 1 {
				t.Errorf("the stalled-body request ended %d handlers, want 1", n)
			}
		}
		ts.Close()
		if n := cut.Load(); n != 0 {
			t.Errorf("%s: %d handlers saw their request cancelled or their write fail", proto, n)
		}
	}
}

// The ring routes are in the published OpenAPI document; the handler that
// serves them was generated and never registered, so each answered 404.
func TestMainRegistersEveryGeneratedService(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	stubs, err := filepath.Glob("gen/go/payload/manager/services/v1/*.pb.gw.go")
	if err != nil || len(stubs) == 0 {
		t.Fatalf("no generated gateway stubs found: %v", err)
	}
	for _, stub := range stubs {
		gen, err := os.ReadFile(stub)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(gen), "\n") {
			if !strings.HasPrefix(line, "func Register") || !strings.Contains(line, "HandlerFromEndpoint(") {
				continue
			}
			name := strings.TrimPrefix(line[:strings.Index(line, "(")], "func ")
			if !bytes.Contains(src, []byte("adminv1."+name+",")) {
				t.Errorf("%s (%s) is not registered in main.go: its routes answer 404", name, filepath.Base(stub))
			}
		}
	}
}
