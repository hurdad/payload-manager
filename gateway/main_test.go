package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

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
	tier     string
	diskPath string
	shmName  string
	length   int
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
		_ = json.NewEncoder(w).Encode(map[string]any{
			"leaseId":           map[string]any{"value": "lease-abc"},
			"payloadDescriptor": desc,
		})
	case strings.HasPrefix(r.URL.Path, "/v1/leases/"):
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
		"DELETE /v1/leases/lease-abc",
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
	if !m.saw("DELETE /v1/leases/lease-abc") {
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
