# payload-manager gateway

A single Go binary that sits in front of payload-manager's gRPC services and:

- exposes them as JSON over HTTP via [gRPC-Gateway](https://github.com/grpc-ecosystem/grpc-gateway) under `/v1/`,
- serves the Svelte web UI (built from `../ui`) embedded at `/`,
- adds a download endpoint, `GET /v1/payloads/{id}/download`, that streams a payload's bytes,
- answers `/healthz` for container health checks.

For the UI and deployment, see the [Gateway and UI section](../README.md#gateway-and-ui) of the top-level README. For TLS and authentication, see [SECURITY.md](../SECURITY.md).

## Layout

| Path | What it is |
|------|------------|
| `main.go` | Flags, the backend connection, routing, the download handler, the HTTP server |
| `middleware/` | Request middleware: UUID path rewrite, CORS, body limit, SPA fallback |
| `api_config.yaml` | HTTP rules mapping each gRPC method to a REST route |
| `gen/` | Generated Go stubs and gateway handlers. **Do not edit**; regenerate them |
| `openapi/` | Generated OpenAPI spec, per service plus merged (`apidocs.swagger.json`) |
| `static/` | The built UI, embedded into the binary. Created by `make build` and not committed |
| `*_test.go`, `fuzz_test.go` | Unit tests and Go fuzz targets |

## Building and running

```bash
make build   # builds ../ui, copies it into static/, then go build -o bin/
make run     # go run . --grpc-addr localhost:50051 --http-addr :8080
```

`main.go` embeds `static/`, so the package will not compile without it. To compile without building the UI (for tests, say), a placeholder is enough:

```bash
mkdir -p static && echo '<!doctype html>' > static/index.html
go build ./...
```

The container image is built by `../docker/Dockerfile.gateway`. To run it against a server, use `docker compose -f docker/docker-compose.gateway.yml up --build` from the repository root.

## Configuration

Every flag also reads from an environment variable. An explicit flag wins.

| Flag | Variable | Default | Meaning |
|------|----------|---------|---------|
| `-grpc-addr` | `GRPC_ADDR` | `localhost:50051` | payload-manager's gRPC address |
| `-http-addr` | `HTTP_ADDR` | `:8080` | Address to listen on |
| `-disk-root` | `DISK_ROOT_PATH` | `/var/lib/payload-manager/payloads` | Disk tier root, for downloads. Must match the server's config and be mounted |
| `-shm-root` | `SHM_ROOT_PATH` | `/dev/shm` | Where the server's RAM segments are visible, for downloads. Needs the server's IPC namespace (`ipc: host`) |
| `-max-body-bytes` | `MAX_BODY_BYTES` | `8388608` (8 MiB) | Largest request body accepted. `0` disables the limit |
| `-cors-origins` | `CORS_ORIGINS` | empty (CORS off) | Comma-separated allowed origins. `*` allows any |
| `-grpc-ca` | `GRPC_CA` | empty (plaintext) | PEM CA bundle for a TLS connection to the server |
| `-grpc-server-name` | `GRPC_SERVER_NAME` | from `-grpc-addr` | Name to verify against the server's certificate |
| `-tls-cert`, `-tls-key` | `TLS_CERT`, `TLS_KEY` | empty (plain HTTP) | Serve HTTPS |
| `-healthcheck` | | | Probe `/healthz` on `-http-addr` and exit 0 or 1. Used by the image's `HEALTHCHECK` |

The gateway holds no credentials of its own. It forwards the caller's `Authorization` header to the server, so on an authenticated deployment every HTTP client, the UI included, supplies a bearer token.

## Telemetry

The gateway continues a caller's W3C trace context, from the `traceparent` and `tracestate` headers, into its call to payload-manager. This always happens: a trace started in a browser or by `curl` reaches the server's spans whether or not the gateway exports anything itself.

To export its own spans and metrics, give it an OTLP/gRPC endpoint through the standard OpenTelemetry variables, as the server takes them:

| Variable | Meaning |
|----------|---------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector address, e.g. `http://alloy:4317`. Export is off when no endpoint variable is set |
| `OTEL_EXPORTER_OTLP_INSECURE` | `true` for a plaintext collector |
| `OTEL_SERVICE_NAME` | Defaults to `payload-gateway` |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes; wins over the defaults |
| `PAYLOAD_DEPLOYMENT_ENV` | `deployment.environment`, default `unknown` |
| `OTEL_SDK_DISABLED` | `true` turns export off even with an endpoint |

With export on, the gateway reports:

- a server span per HTTP request (except `/healthz`), named by method and route, with a client span for each call to payload-manager under it;
- `http.server.request.duration` (Prometheus `http_server_request_duration_seconds`), by method, route and status;
- `rpc.client.call.duration` for its calls to payload-manager;
- `payload.gateway.download.bytes` (`payload_gateway_download_bytes_total`), the payload bytes served by the download endpoint, by `source` (`disk` or `shm`).

## How a request is handled

From the outside in:

1. **UUID path rewrite** (`middleware/uuid.go`). Clients address payloads by canonical UUID (`/v1/payloads/0193f1c2-…`). The gRPC-Gateway routes expect the 16 raw bytes as URL-safe base64, so any path segment that is a UUID is rewritten.
2. **CORS** (`middleware/cors.go`). Off unless `-cors-origins` is set. The embedded UI and the vite dev proxy are both same-origin and need none.
3. **Body limit** (`middleware/bodylimit.go`). A request that declares a body over the limit gets 413. One that streams past it is cut off.
4. **Routing.**
   - `/healthz` reports liveness only. It says the HTTP server is up, not that the backend is reachable.
   - `/v1/payloads/{id}/download` (GET) goes to the download handler.
   - Every other `/v1/` path goes to the generated gRPC-Gateway handlers.
   - Anything else is the UI. Unknown paths fall back to `index.html` so client-side routes work.

The server sets `ReadHeaderTimeout` to 5s, `ReadTimeout` to 30s and `IdleTimeout` to 120s. It deliberately has no `WriteTimeout`, because downloads stream for as long as they take.

### The download endpoint

`GET /v1/payloads/{id}/download` takes a read lease, as the caller, so the payload cannot be evicted mid-stream. It then serves the bytes from where the payload already lives:

- **RAM**: from the shared-memory segment under `-shm-root`.
- **Hot disk**: from the file under `-disk-root`.
- **Cold disk and object storage**: the lease asks for `TIER_DISK_HOT` with a blocking promotion, so the payload is first copied up onto hot disk and served from there. `-disk-root` is the hot root; the gateway never reads the cold one.
- **GPU**: refused with 409. Spill the payload first with `POST /v1/payloads/spill`.

The download never moves a payload down a tier. The lease is released afterwards on a detached context, so a client that disconnects mid-download does not leave the payload pinned until the lease expires. If the segment or file is not visible to the gateway, it returns 503; usually that means `ipc: host` or the data volume mount is missing.

## REST routes

The routes are declared in `api_config.yaml` and described in full in `openapi/apidocs.swagger.json`. A few to get started:

```bash
curl localhost:8080/v1/admin/stats
curl 'localhost:8080/v1/payloads?labelSelector[team]=vision'
curl -X POST localhost:8080/v1/payloads -d '{"sizeBytes": 1024, "preferredTier": "TIER_RAM"}'
curl -OJ localhost:8080/v1/payloads/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5/download
```

## Regenerating code

`gen/` and `openapi/` come from the protos in `../proto` plus `api_config.yaml`:

```bash
make generate   # runs ../scripts/codegen.sh go
```

The script pins the plugin versions and takes the Go toolchain from `go.mod`, because a different Go changes the generated output. CI fails if the committed output disagrees with a fresh generation. After changing a proto or `api_config.yaml`, regenerate and commit `gen/` and `openapi/` together with the change.

## Testing

```bash
go vet ./...
go test -race ./...
go run honnef.co/go/tools/cmd/staticcheck@2026.2.2 . ./middleware/...
go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...
```

`go test` also runs the seed inputs of the fuzz targets. To fuzz one target (`-fuzz` takes one at a time):

```bash
go test ./middleware -run='^$' -fuzz='^FuzzUUIDPathRewrite$' -fuzztime=60s
go test .            -run='^$' -fuzz='^FuzzSafePayloadIDForFilename$' -fuzztime=60s
```

| Target | Property it checks |
|--------|--------------------|
| `FuzzUUIDPathRewrite` | Only UUID segments change, and each becomes that UUID's bytes |
| `FuzzParseOrigins` | Origins come back trimmed, non-empty and comma-free |
| `FuzzSafePayloadIDForFilename` | The download filename is always header-safe (`[A-Za-z0-9_-]`) |
| `FuzzDecodeJSONUint64` | Whatever it accepts reads back as the same uint64 |

CI runs all of the above, plus 20 seconds of fuzzing per target. The end-to-end tests that drive the gateway and UI together live in `../ui/tests` (Playwright) and run via `docker/docker-compose.e2e.yml`.
