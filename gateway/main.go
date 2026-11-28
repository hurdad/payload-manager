package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	adminv1 "github.com/payload-manager/payload-manager/gateway/gen/go/payload/manager/services/v1"
	"github.com/payload-manager/payload-manager/gateway/middleware"
)

//go:embed static
var staticFS embed.FS
var payloadDownloadPathRe = regexp.MustCompile(`^/v1/payloads/([^/]+)/download$`)

func main() {
	grpcAddr := flag.String("grpc-addr", envOr("GRPC_ADDR", "localhost:50051"), "gRPC server address")
	httpAddr := flag.String("http-addr", envOr("HTTP_ADDR", ":8080"), "HTTP listen address")
	diskRootPath := flag.String("disk-root", envOr("DISK_ROOT_PATH", "/var/lib/payload-manager/payloads"), "Payload disk storage root path")
	shmRootPath := flag.String("shm-root", envOr("SHM_ROOT_PATH", "/dev/shm"), "Where the server's RAM payload segments are visible (needs the server's IPC namespace)")
	maxBodyBytes := flag.Int64("max-body-bytes", envInt64Or("MAX_BODY_BYTES", middleware.DefaultMaxBodyBytes), "Largest request body accepted, in bytes; 0 disables the limit")
	corsOrigins := flag.String("cors-origins", envOr("CORS_ORIGINS", ""), "Comma-separated origins allowed to make cross-origin requests; empty disables CORS, '*' allows any")
	healthcheck := flag.Bool("healthcheck", false, "Probe /healthz on -http-addr and exit; for container HEALTHCHECK")
	grpcCA := flag.String("grpc-ca", envOr("GRPC_CA", ""), "PEM CA bundle for the payload-manager connection; empty means plaintext")
	grpcServerName := flag.String("grpc-server-name", envOr("GRPC_SERVER_NAME", ""), "Name to verify against the payload-manager certificate, when -grpc-addr is not it")
	tlsCert := flag.String("tls-cert", envOr("TLS_CERT", ""), "PEM certificate to serve HTTPS with; empty serves plain HTTP")
	tlsKey := flag.String("tls-key", envOr("TLS_KEY", ""), "Private key for -tls-cert")
	flag.Parse()

	if (*tlsCert == "") != (*tlsKey == "") {
		log.Fatal("gateway: -tls-cert and -tls-key must be given together")
	}
	serveTLS := *tlsCert != ""

	// Container HEALTHCHECK entry point. The distroless runtime image has no
	// shell and no curl, so the binary probes itself.
	if *healthcheck {
		os.Exit(probeHealth(*httpAddr, serveTLS))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	shutdownTelemetry, err := setupTelemetry(ctx)
	if err != nil {
		log.Fatalf("gateway: telemetry: %v", err)
	}

	// Without this, grpc-gateway's DefaultHeaderMatcher treats Authorization as
	// a permanent HTTP header and forwards it renamed to the metadata key
	// "grpcgateway-authorization". The server's AuthMetadataProcessor reads
	// "authorization", so every request arriving through the gateway would fail
	// authentication while direct gRPC clients succeeded — a difference with no
	// visible cause on either side.
	mux := runtime.NewServeMux(runtime.WithIncomingHeaderMatcher(incomingHeaderMatcher))
	dialOpts, err := backendDialOptions(*grpcCA, *grpcServerName)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	dialOpts = append(dialOpts, backendTelemetryOptions()...)

	register := []func(context.Context, *runtime.ServeMux, string, []grpc.DialOption) error{
		adminv1.RegisterPayloadAdminServiceHandlerFromEndpoint,
		adminv1.RegisterPayloadCatalogServiceHandlerFromEndpoint,
		adminv1.RegisterPayloadDataServiceHandlerFromEndpoint,
		adminv1.RegisterPayloadStreamServiceHandlerFromEndpoint,
	}
	for _, fn := range register {
		if err := fn(ctx, mux, *grpcAddr, dialOpts); err != nil {
			log.Fatalf("failed to register gateway handler: %v", err)
		}
	}

	rootMux := http.NewServeMux()
	rootMux.Handle("/v1/", withPayloadDownload(mux, *diskRootPath, *shmRootPath))

	// Liveness only: it reports that the HTTP server is up, not that the gRPC
	// backend is reachable. Deliberate — a gateway that still serves the UI and
	// returns useful errors while payload-manager restarts should not itself be
	// restarted by the orchestrator.
	rootMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})

	staticSub, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatalf("failed to read embedded static files: %v", err)
	}
	spa := middleware.SPAHandler(staticSub, "index.html")
	rootMux.Handle("/", spa)

	origins := middleware.ParseOrigins(*corsOrigins)
	if len(origins) == 0 {
		log.Printf("CORS disabled (no -cors-origins); the embedded UI and the vite dev proxy are both same-origin and need none")
	} else {
		log.Printf("CORS enabled for %v", origins)
	}
	handler := instrumentHandler(middleware.WithUUIDPathRewrite(middleware.WithCORS(middleware.WithBodyLimit(rootMux, *maxBodyBytes), origins)))

	// ReadTimeout bounds reading the whole request, body included, so a client
	// trickling a body cannot hold a connection open indefinitely. There is
	// deliberately no WriteTimeout: downloads stream for as long as they take.
	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// Stop accepting, then let in-flight requests finish. Payload downloads
	// stream straight off disk and can run for minutes; ListenAndServe alone
	// cut every one of them the instant the container got SIGTERM.
	idle := make(chan struct{})
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		log.Printf("shutting down; waiting for in-flight requests")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer shutdownCancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown failed: %v", err)
		}
		close(idle)
	}()

	scheme := "http"
	if serveTLS {
		scheme = "https"
	}
	log.Printf("gateway listening on %s://%s -> %s", scheme, *httpAddr, *grpcAddr)

	listenErr := func() error {
		if serveTLS {
			return srv.ListenAndServeTLS(*tlsCert, *tlsKey)
		}
		return srv.ListenAndServe()
	}()
	if listenErr != nil && !errors.Is(listenErr, http.ErrServerClosed) {
		log.Fatal(listenErr)
	}
	<-idle
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer flushCancel()
	if err := shutdownTelemetry(flushCtx); err != nil {
		log.Printf("telemetry shutdown: %v", err)
	}
}

// backendDialOptions builds the dial options for the payload-manager
// connection. No CA configured means plaintext, which is what every deployment
// predating TLS gets and why they keep working untouched.
//
// The gateway attaches no bearer token of its own. Tokens belong to the caller
// and are forwarded per request, so payload-manager stays the single place
// authorization is decided and the gateway never becomes a way to act with more
// authority than the browser behind it.
// incomingHeaderMatcher decides which HTTP headers reach the gRPC backend, and
// under what metadata key.
//
// Authorization is the reason this exists. grpc-gateway's DefaultHeaderMatcher
// treats it as a permanent HTTP header and forwards it *renamed* to
// "grpcgateway-authorization". The server's AuthMetadataProcessor reads
// "authorization", so with the default matcher every request arriving through
// the gateway fails authentication while direct gRPC clients succeed — with
// nothing on either side to suggest why.
//
// traceparent and tracestate are forwarded under their own names for the same
// reason: the default matcher drops them, so a trace started by the caller
// ended at the gateway. With telemetry on, otelgrpc replaces them with the
// gateway's own span as the parent; with it off they pass through unchanged.
func incomingHeaderMatcher(key string) (string, bool) {
	switch {
	case strings.EqualFold(key, "authorization"):
		return "authorization", true
	case strings.EqualFold(key, "traceparent"):
		return "traceparent", true
	case strings.EqualFold(key, "tracestate"):
		return "tracestate", true
	}
	return runtime.DefaultHeaderMatcher(key)
}

func backendDialOptions(caFile, serverName string) ([]grpc.DialOption, error) {
	if caFile == "" {
		if serverName != "" {
			return nil, fmt.Errorf("-grpc-server-name was set without -grpc-ca; there is no certificate to verify")
		}
		return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
	}

	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("cannot read -grpc-ca %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		// AppendCertsFromPEM reports only a bool, so a DER file or a truncated
		// PEM would otherwise surface much later as a handshake failure.
		return nil, fmt.Errorf("-grpc-ca %q contains no PEM certificates", caFile)
	}

	return []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs:    pool,
			ServerName: serverName, // empty => derived from the dial target
			MinVersion: tls.VersionTLS12,
		})),
	}, nil
}

// probeHealth GETs /healthz on addr and returns a process exit code. addr is
// the listen address, so a bare ":8080" has to be dialled on loopback.
func probeHealth(addr string, useTLS bool) int {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		log.Printf("healthcheck: cannot parse -http-addr %q: %v", addr, err)
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}

	// The probe talks to this same process over loopback, so certificate
	// verification would only be checking the certificate against itself — and
	// would fail for any cert that does not happen to name 127.0.0.1. What the
	// healthcheck establishes is that the server is answering, not who it is.
	client := &http.Client{Timeout: 3 * time.Second}
	scheme := "http://"
	if useTLS {
		scheme = "https://"
		client.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} // #nosec G402 -- loopback self-probe
	}
	resp, err := client.Get(scheme + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		log.Printf("healthcheck: %v", err)
		return 1
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		log.Printf("healthcheck: /healthz returned %s", resp.Status)
		return 1
	}
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// envInt64Or is envOr for a number; an unparsable value is a startup error
// rather than a silent fallback to the default.
func envInt64Or(key string, fallback int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		log.Fatalf("%s=%q is not an integer", key, v)
	}
	return n
}

type acquireLeaseResponse struct {
	PayloadDescriptor struct {
		Tier string `json:"tier"`
		Ram  *struct {
			ShmName     string `json:"shmName"`
			LengthBytes string `json:"lengthBytes"`
		} `json:"ram"`
		Gpu  *struct{} `json:"gpu"`
		Disk *struct {
			Path        string `json:"path"`
			OffsetBytes string `json:"offsetBytes"`
			LengthBytes string `json:"lengthBytes"`
		} `json:"disk"`
	} `json:"payloadDescriptor"`
	LeaseID struct {
		Value string `json:"value"`
	} `json:"leaseId"`
}

// withPayloadDownload serves GET /v1/payloads/{id}/download.
//
// A GET must not change where a payload lives. This used to spill RAM and GPU
// payloads to disk before serving them, a demotion that outlived the request,
// so browser prefetch, link unfurlers, crawlers or an <img> tag on any page an
// operator opened could push hot payloads out of RAM. Now it takes a read
// lease and serves the bytes from wherever they already are:
//
//   - RAM: straight from the shm segment. The gateway has to share the
//     server's IPC namespace (`ipc: host` in compose) to see it.
//   - Disk: from the file under diskRoot, as before.
//   - Cold disk and object: the lease asks for TIER_DISK_HOT with a blocking
//     promotion, so these are copied up onto the hot level to be served. That
//     moves a payload up, never down, and is the only way to reach its bytes.
//   - GPU: refused with 409. Copying device memory out needs CUDA; move the
//     payload with an explicit POST /v1/payloads/spill first.
//
// Error responses carry no filesystem paths; the detail goes to the log.
func withPayloadDownload(next http.Handler, diskRoot, shmRoot string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		match := payloadDownloadPathRe.FindStringSubmatch(r.URL.EscapedPath())
		if len(match) != 2 || r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		// Decode the percent-encoded ID from the URL, then normalize to
		// URL-safe base64 (no padding) so internal gRPC-gateway routes work
		// even when the standard base64 ID contains '/' or '+'.
		rawID := match[1]
		if decoded, err := url.PathUnescape(rawID); err == nil {
			rawID = decoded
		}
		payloadID := toURLSafeBase64(rawID)

		// Every sub-request below runs as the original caller.
		c := callerFrom(r)

		lease, statusCode, err := acquireReadLease(next, c, payloadID)
		if err != nil {
			http.Error(w, err.Error(), statusCode)
			return
		}
		if lease.LeaseID.Value != "" {
			defer func() {
				// Detached: by the time this runs the response is written and a
				// client that disconnected mid-stream has already cancelled
				// r.Context(). Releasing on the caller's live context would skip
				// exactly the releases that matter, pinning the payload against
				// eviction until the lease TTL expires.
				if releaseErr := releaseReadLease(next, c.detached(), lease.LeaseID.Value); releaseErr != nil {
					log.Printf("release lease failed for payload %s: %v", payloadID, releaseErr)
				}
			}()
		}

		desc := lease.PayloadDescriptor
		var (
			filePath       string
			offset, length uint64
		)
		switch {
		case desc.Ram != nil:
			name := strings.TrimPrefix(desc.Ram.ShmName, "/")
			if name == "" || strings.ContainsAny(name, "/\\") || name == "." || name == ".." {
				log.Printf("download %s: unusable shm name %q in lease response", payloadID, desc.Ram.ShmName)
				http.Error(w, "invalid RAM placement in lease response", http.StatusInternalServerError)
				return
			}
			if length, err = decodeJSONUint64(desc.Ram.LengthBytes); err != nil {
				http.Error(w, "invalid RAM length in lease response", http.StatusInternalServerError)
				return
			}
			filePath = shmRoot + "/" + name
		case desc.Disk != nil:
			if offset, err = decodeJSONUint64(desc.Disk.OffsetBytes); err != nil {
				http.Error(w, "invalid disk offset in lease response", http.StatusInternalServerError)
				return
			}
			if length, err = decodeJSONUint64(desc.Disk.LengthBytes); err != nil {
				http.Error(w, "invalid disk length in lease response", http.StatusInternalServerError)
				return
			}
			filePath = desc.Disk.Path
			if !strings.HasPrefix(filePath, "/") {
				filePath = diskRoot + "/" + filePath
			}
		case desc.Gpu != nil:
			http.Error(w, "payload is in GPU memory, which this endpoint cannot read; "+
				"move it to RAM or disk with POST /v1/payloads/spill first", http.StatusConflict)
			return
		default:
			http.Error(w, "payload has no placement this endpoint can serve", http.StatusConflict)
			return
		}

		f, err := os.Open(filePath)
		if err != nil {
			log.Printf("download %s: open %s: %v", payloadID, filePath, err)
			if desc.Ram != nil && errors.Is(err, os.ErrNotExist) {
				// The lease holds the payload in place, so a missing segment
				// means this gateway cannot see the server's shared memory.
				http.Error(w, "payload is in RAM but this gateway cannot see the server's shared memory; "+
					"run the gateway in the server's IPC namespace (ipc: host)", http.StatusServiceUnavailable)
				return
			}
			http.Error(w, "payload bytes are not readable by the gateway", http.StatusInternalServerError)
			return
		}
		defer f.Close()
		source := "disk"
		if desc.Ram != nil {
			source = "shm"
		}
		counted := &countingResponseWriter{ResponseWriter: w}
		err = streamPayloadBytes(counted, payloadID, f, offset, length)
		recordDownloadBytes(r.Context(), counted.n, source)
		if err != nil {
			// Headers may already be out, so the client sees a short body;
			// the log is where the cause goes.
			log.Printf("download %s: stream %s: %v", payloadID, filePath, err)
		}
	})
}

// caller carries the originating request's identity and deadline into the
// sub-requests the download handler issues against the gateway's own mux.
//
// withPayloadDownload does not proxy — it re-enters `next` with synthesized
// requests. Those used to be built by bare httptest.NewRequest, copying no
// headers and (for the snapshot) not even the context. That was invisible while
// the API was unauthenticated; the moment a credential is required, all four
// sub-requests arrive without one and every download fails.
//
// The fix has to be propagation, never an exemption for internally-generated
// requests: the client controls the URL that reaches this handler, so a
// "skip auth for internal calls" rule would make the download endpoint a
// general-purpose way to call the API unauthenticated.
type caller struct {
	ctx    context.Context
	header http.Header
}

// Headers copied onto sub-requests. Deliberately a short allow list rather than
// the whole header set: copying Content-Length or Content-Type from a GET onto
// a synthesized POST body produces requests that describe themselves wrongly.
var forwardedSubRequestHeaders = []string{"Authorization", "X-Request-Id"}

func callerFrom(r *http.Request) caller {
	return caller{ctx: r.Context(), header: r.Header}
}

// detached returns a caller that keeps the credentials but drops the deadline.
// Releasing a lease has to run even when the client has gone away, which is
// exactly when the original context is already cancelled.
func (c caller) detached() caller {
	return caller{ctx: context.WithoutCancel(c.ctx), header: c.header}
}

func (c caller) newRequest(method, path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, path, body).WithContext(c.ctx)
	for _, h := range forwardedSubRequestHeaders {
		if v := c.header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	return req
}

// toURLSafeBase64 converts standard base64 to URL-safe base64 (RFC 4648 §5), keeping
// padding. grpc-gateway decodes bytes path params with base64.URLEncoding which requires
// '-'/'_' alphabet and '=' padding. The '/' → '_' swap avoids splitting the URL path.
func toURLSafeBase64(s string) string {
	return strings.NewReplacer("+", "-", "/", "_").Replace(s)
}

func acquireReadLease(next http.Handler, c caller, payloadID string) (*acquireLeaseResponse, int, error) {
	reqBody := map[string]any{
		"mode":               "LEASE_MODE_READ",
		"minTier":            "TIER_DISK_HOT",
		"promotionPolicy":    "PROMOTION_POLICY_BLOCKING",
		"minLeaseDurationMs": "30000",
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}

	rr := httptest.NewRecorder()
	req := c.newRequest(http.MethodPost, "/v1/payloads/"+payloadID+"/lease", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	next.ServeHTTP(rr, req)
	if rr.Code >= 400 {
		return nil, rr.Code, parseGatewayError(rr.Body.Bytes())
	}

	var resp acquireLeaseResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		return nil, http.StatusInternalServerError, err
	}
	return &resp, http.StatusOK, nil
}

func releaseReadLease(next http.Handler, c caller, leaseID string) error {
	rr := httptest.NewRecorder()
	req := c.newRequest(http.MethodDelete, "/v1/leases/"+leaseID, nil)
	next.ServeHTTP(rr, req)
	if rr.Code >= 400 {
		return parseGatewayError(rr.Body.Bytes())
	}
	return nil
}

func parseGatewayError(body []byte) error {
	if len(body) == 0 {
		return errors.New("gateway request failed")
	}
	var payload struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Message != "" {
		return errors.New(payload.Message)
	}
	return fmt.Errorf("gateway request failed: %s", strings.TrimSpace(string(body)))
}

func decodeJSONUint64(raw string) (uint64, error) {
	n, err := strconv.ParseUint(raw, 10, 64)
	if err == nil {
		return n, nil
	}
	var quoted string
	if err := json.Unmarshal([]byte(raw), &quoted); err != nil {
		return 0, err
	}
	return strconv.ParseUint(quoted, 10, 64)
}

func streamPayloadBytes(w http.ResponseWriter, payloadID string, f *os.File, offset, length uint64) error {
	if _, err := f.Seek(int64(offset), io.SeekStart); err != nil {
		http.Error(w, "payload bytes are not readable by the gateway", http.StatusInternalServerError)
		return err
	}

	filename := "payload-" + safePayloadIDForFilename(payloadID) + ".bin"
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
	w.Header().Set("Content-Length", strconv.FormatUint(length, 10))
	_, err := io.CopyN(w, f, int64(length))
	if err != nil && err != io.EOF {
		return err
	}
	return nil
}

// countingResponseWriter counts the body bytes written through it, for the
// download metric.
type countingResponseWriter struct {
	http.ResponseWriter
	n int64
}

func (c *countingResponseWriter) Write(b []byte) (int, error) {
	n, err := c.ResponseWriter.Write(b)
	c.n += int64(n)
	return n, err
}

// ReadFrom keeps the underlying writer's io.ReaderFrom reachable. Embedding
// http.ResponseWriter hides it, and io.CopyN then copied every download
// through 32 KiB user-space buffers instead of handing the file to the
// kernel's sendfile.
func (c *countingResponseWriter) ReadFrom(r io.Reader) (int64, error) {
	var n int64
	var err error
	if rf, ok := c.ResponseWriter.(io.ReaderFrom); ok {
		n, err = rf.ReadFrom(r)
	} else {
		n, err = io.Copy(struct{ io.Writer }{c.ResponseWriter}, r)
	}
	c.n += n
	return n, err
}

func safePayloadIDForFilename(encodedID string) string {
	idBytes, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(encodedID, "="))
	if err == nil && len(idBytes) == 16 {
		src := fmt.Sprintf("%x", idBytes)
		return src[0:8] + "-" + src[8:12] + "-" + src[12:16] + "-" + src[16:20] + "-" + src[20:32]
	}
	cleaned := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r
		case r >= 'A' && r <= 'Z':
			return r
		case r >= '0' && r <= '9':
			return r
		case r == '-' || r == '_':
			return r
		default:
			return '-'
		}
	}, encodedID)
	return strings.Trim(cleaned, "-")
}
