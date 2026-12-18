# Changelog

## Unreleased

### Upgrading

- **Disk descriptors carry an absolute path** (`DiskLocation.path`), not
  `<uuid>.bin`. Clients that write or read disk payloads open the service's own
  file, so a client in another container needs the disk tiers' roots mounted at
  the same path, and permission to the files (`storage.data_mode`,
  `storage.data_group`). RAM payloads are not affected.
- **Clients no longer create a disk payload's file.** One that is missing is an
  error from `AllocateWritableBuffer`. Upgrade the service before the clients:
  with an older service, new clients fail on the disk tier.
- **The server's memory limit must cover the RAM tier and the rings.** RAM
  payload segments and ring slots reserve their memory when they are made, not
  when a client first writes them, so it counts as the server's. A container
  limit below `storage.ram.capacity_bytes` plus the rings gets the server
  killed when the tier fills.
- **Payload ids must be 16 bytes everywhere.** The metadata and lineage calls
  took the 36-character text form by accident; they now answer
  `INVALID_ARGUMENT`. `GetLineage` returns its edges' parents as 16 bytes too.
- **Payload metadata must be a JSON document or empty**, on both catalog
  backends; anything else is `INVALID_ARGUMENT`.
- **`AllocatePayload` rejects an `eviction_policy.spill_target` that is not
  below `preferred_tier`.**
- **Stricter auth settings.** `clock_skew_seconds` above 300 and RSA keys under
  2048 bits stop the server at start-up. A bare `tls:` or `auth:` block is a
  present, empty block, not an absent one.
- **Log lines quote values** that hold a space, a quote, `=`, a backslash or a
  control character (`error="payload not found"`), and cap a value at 1024
  bytes.
- **Python ring client:** `RingProducer.acquire()` returns `None` only for a
  full ring and `RingConsumer.lease()` only for a stale generation. Every
  other failed call raises its `grpc.RpcError`, `ensure_mapped()` included.
- **Spill with no `target_tier`** moves a disk payload to the next tier down,
  or reports an error if there is none; it used to report ok and move nothing.

### Added

- A Helm chart, `charts/payload-manager`, published to
  `oci://ghcr.io/hurdad/charts/payload-manager` for tags `chart-v<version>`.
  It has its own version, apart from the server's. It has `containerPort`
  for a server on another port, and `gateway.extraVolumeMounts` and
  `gateway.scheme` for a gateway with TLS.
- `docker/Dockerfile.jp6.l4t-cuda`, an image on JetPack 6 for a Jetson.
- `-DPAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA=ON` registers ring slots for the
  GPU with the CUDA toolkit alone, without Arrow CUDA: the flag for a Jetson.
  `PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA` implies it.
- `ReadablePayload.lease_expires_at` in the C++ and Python clients.
- `payloadctl stats` shows the cold disk tier and bytes per tier.
- The gateway serves the ring routes (`/v1/rings/...`, `/v1/ring-leases/...`),
  which were in its OpenAPI document and answered 404.
- Lifecycle event `lost`, and eviction skip reasons `backoff` and `policy`.
- `PayloadSummary.pinned`: `ListPayloads` says whether a Pin holds a payload.
  Nothing in the API did.
- The gateway sends `Content-Security-Policy`, `X-Frame-Options`,
  `X-Content-Type-Options` and `Referrer-Policy` on every response, so another
  site cannot put the UI in a frame.
- UI: rings on the Admin page; rows and the age sort work from the keyboard.

### Fixed

Server:

- A metadata or lineage request with a payload id that was not 16 bytes could
  later end the tiering thread and with it the server. Such ids are refused,
  and a step of the tiering loop that fails is logged and the loop goes on.
- After a restart with a PostgreSQL catalog, RAM and GPU payloads whose bytes
  did not survive stayed `ACTIVE`: they counted against capacity, were handed
  to readers, and blocked eviction for good. They are removed from the catalog
  at start-up (event `lost`). A spill that fails after marking a payload
  `SPILLING` no longer leaves it so, and start-up removes the copy a crash
  left behind in the middle of a move between local tiers.
- The tiering loop waited for a payload that was being copied, so a slow
  upload stopped all eviction, expiry and lease sweeps. It is skipped as
  `busy`. A payload whose eviction keeps failing is retried after 1 s,
  doubling to 60 s (`backoff`), and no longer holds up the others.
- `eviction_high_water_pct: 100` never evicted; a tier at its cap now does.
- Eviction order was commit order. It is least recently used: a read lease, a
  promotion and a prefetch count as a use.
- Payload and lease ids came from a generator seeded with 32 bits, so two
  threads could mint the same ids, and a duplicate truncated and then removed
  a live RAM payload. Ids come from the operating system's random source, and
  a new segment never opens an existing one.
- A full `/dev/shm` killed the server with SIGBUS on the first write to a RAM
  payload or ring slot. The memory is reserved at creation: a full tmpfs is
  `RESOURCE_EXHAUSTED`, or a start-up error for a ring.
- The start-up sweep of `/dev/shm` removed every name beginning with the
  prefix, another instance's segments and ring slots among them. It removes
  only `<prefix>-<uuid>`.
- PostgreSQL: metadata event data with a backslash or a NUL was refused or
  altered; it is stored byte for byte. Malformed ids and out-of-range offsets
  answered `INTERNAL`. A second instance started against a live database
  stalled the live one behind its schema check before it was refused; the
  refusal now comes first, the check takes no table locks on a current schema
  and gives up after 5 s. A database that still had the `persist` column
  could not be upgraded.
- The in-memory catalog kept metadata, events and lineage of a payload
  deleted while they were being written.
- A force delete or an expiry that failed left the payload's read leases
  invalid although it survived.
- `AllocatePayload` leaked the tier's allocation when its location could not
  be described. A ring with `n_slots` left out was not counted in the
  `/dev/shm` budget.
- Client bytes went into logs and spans as they came, of any length: a huge id
  filled the log and a newline in a stream name forged lines. Values are
  escaped and capped.
- `INTERNAL` and `UNAVAILABLE` carried the exception's text to the caller
  (database host and user, SQL, paths). They carry a fixed sentence; the
  detail is in the server's log.
- An invalid token wrote a flushed warning per call; it is one line per ten
  seconds. A non-numeric `nbf` claim was ignored. Timestamps before 1970 or
  after 2262 overflowed; they are `INVALID_ARGUMENT`.
- The disk tier's sidecar file was not checked or synced when written.

Clients:

- Disk payloads written by a client could be lost, and spilled ones could not
  be read. The client resolved `<uuid>.bin` against its own working directory:
  it wrote a stray file there, `CommitPayload` succeeded, and the service kept
  zeros.
- A lost reply to `ImportPayload` left a `DURABLE` payload with no bytes,
  because the client deleted the object it had uploaded. `CommitPayload` (C++
  and Python) now asks the service, succeeds if the import happened, and
  deletes the object only when it certainly did not.
- `AllocateWritableBuffer` (C++ and Python) left the payload behind, with no id
  returned, when its buffer could not be opened: a producer that retried
  filled the tier. It deletes the payload again.
- `AcquireReadableBuffer` (C++ and Python) releases its lease when the bytes
  cannot be opened or the descriptor has no location.
- Python: object-tier reads ignored the `object_fs` given to the client, so
  with an S3-compatible store a commit succeeded and the read failed. Ring
  `close()` raised `BufferError` while a view of a slot was held, and leaked
  the rest. `Delete` kept the staged upload of an uncommitted object payload.
- C++: `Subscribe` took the unary `rpc_timeout` as the stream's deadline. A
  zero-length or failed mapping leaked a file descriptor. A ring slot stayed
  registered with CUDA when its device pointer could not be had.
- `payloadctl list` showed the first 50 payloads as if they were all; `pin`
  took `-1` and `5s` as durations.

Gateway and UI:

- The UI's download sent no token, so with auth on it answered 401.
- CORS preflights did not allow `Authorization`, `traceparent` or
  `tracestate`, so an allowed origin could not authenticate.
- `GET /v1/payloads/{id}/download` crashed the handler for an id with an
  encoded space, before authentication, and reached another route for
  `spill%3F`. An id that is not a payload id is 400.
- A download held one 30 s lease however long it ran; it holds a lease until
  it ends. A lease id containing `/` was never released.
- A stream or ring named like a UUID could not be read or deleted.
- `/assets` listed the embedded UI's files.
- UI: the Leases column was always 0, a pinned payload never offered Unpin,
  and the lineage tab showed "—" for every id: the UI read fields the API
  does not send. The lineage tab now lists a payload's parents.
- UI: the action buttons sat under the labels, in the same column.
- UI: appending to a stream by UUID was refused as "not 16 bytes".
- UI: an answer to an older request could put the previous filter's rows
  back; the list is no longer polled in a hidden tab.
- UI: a payload made in the last second had no age; a stored stream list that
  did not parse stopped the Streams page; an emptied offset field was an
  error; saving a token did not reload the page.
- UI: the metadata editor refuses text that is not JSON and says that it
  cannot show what is stored; Delete says when readers hold leases; a
  download over 512 MB asks first, because the browser holds it in memory.

### Build, CI and supply chain

- Go 1.27.5 and `golang.org/x/net` 0.64.0 in the gateway, for six
  vulnerabilities reported by govulncheck.
- The images' `apt-get upgrade` came from the build cache and missed fixes
  published since; `APT_REFRESH`, which CI sets to the date, re-runs it. The
  image that is scanned is the one that was pushed.
- Removed `gateway/api_config.yaml`, which nothing read: the routes come from
  the protos.
- UI: svelte 5.61.1, vite 8.4.4, vite-plugin-svelte 7.3.3, svelte-check
  4.8.1, Playwright 1.66.1. Unit tests for `ui/src/lib` (`npm run test:unit`),
  run in CI. An end-to-end test of the spill button had skipped itself since
  the disk tier was split in two.

## 0.3.0

A hardening release: correctness fixes across tiering, leases, streams and the
ring, a security pass, a reworked observability surface, and a much wider CI.
Read **Upgrading** first; a few behaviours that clients or dashboards may rely
on have changed.

### Upgrading

- **Metrics are renamed.** Every instrument is now in one `payload.*`
  namespace with SI units (durations in seconds, not milliseconds).
  `docs/METRICS.md` maps each old Prometheus name to its new one. The bundled
  Grafana dashboard is updated; custom dashboards and alerts need the same
  change.
- **Listing page tokens are cursors.** `ListPayloads` orders by
  `(created_at_ms DESC, id DESC)` and returns a cursor token. An old offset
  token, or any token the server did not issue, is `INVALID_ARGUMENT`.
- **Subscribe ends with `UNAVAILABLE` on server shutdown** (it was `OK`), so a
  client can tell a restart from a finished stream and resubscribe from its
  last offset. Cancellation still ends `OK`; a deleted stream ends `NOT_FOUND`.
- **`GetCommitted` has a `committed` flag.** A group that never committed and
  one that committed offset 0 both return `offset = 0`; check `committed`.
  `Commit` and `GetCommitted` refuse an empty `consumer_group`.
- **Postgres schema** gains `streams.next_offset` and an index on
  `stream_entries(stream_id, append_time)`. Both are added at startup; the
  column is backfilled from existing entries.
- **gRPC thread cap.** `server.max_threads` (default 1024) bounds the
  threads calls run on. Each live `Subscribe` holds one, so a deployment with
  more than about a thousand concurrent subscribers must raise it. Calls past
  the cap fail with `RESOURCE_EXHAUSTED`.
- **Scoped authorization.** Tokens can carry `payload:read`, `payload:write`
  and `payload:admin` scopes. With `server.auth.require_scopes` false (the
  default) a token without scopes still works, with a warning at startup.
- **Stricter input.** Refused now, where they used to be accepted: HS256 keys
  shorter than 256 bits, an unknown `logging.level`, non-UTF-8 stream tags,
  TTLs and pins that would overflow, and invalid object-store options (for
  example `EXPLICIT` S3 credentials without keys, or a compression level the
  codec rejects).
- **Object-store options keep Arrow's defaults** when a field is unset. A
  minimal `s3:` block used to turn TLS verification off; it no longer does.
- **Compose publishes ports on 127.0.0.1.** Set `PAYLOAD_BIND_ADDR` to listen
  elsewhere, after turning authentication on.
- **PostgreSQL 19** in the compose stacks, on a new volume per major version.
  A stack that ran on 16 or 18 starts with an empty catalog; `pg_dump` the old
  volume if it matters.
- **Ring generations** start from a clock-based epoch rather than 1, so a
  `RingSlotRef` minted before a server restart is refused.
- **Gateway downloads** no longer demote RAM or GPU payloads to disk. RAM
  payloads are served from shared memory, which needs the server's IPC
  namespace (`ipc: host`) and `-shm-root`. GPU payloads get 409 until spilled.

### Streams

- On the memory backend, an append could be lost when any other transaction
  committed after it began; stream state now merges per stream on commit.
- On Postgres, offsets were `MAX(offset) + 1`, so they were reused once
  retention had removed the newest entries, and concurrent appends through
  two instances could collide. They now come from a per-stream counter on the
  stream row, which also orders appends across instances.
- Subscribe blocks until an append wakes it instead of querying every 50 ms,
  and stopping the server ends open subscriptions promptly.
- With several instances on one Postgres, a subscriber now sees appends made
  through another instance (within `stream.subscribe_poll_interval_ms`).
- The proto documents backpressure, retention skips and shutdown behaviour.

### Ring

- The C++ and Python ring clients follow a server restart: the next acquire or
  lease remaps the recreated segments, and a lease or slot held across the
  restart stays readable.
- A ring larger than `/dev/shm` is refused at startup instead of crashing a
  producer later.

### Tiering, leases and storage

- Spill, eviction and lease state fixes; a crash mid-spill is recovered at
  startup; a move whose commit landed is kept and one whose commit failed is
  undone.
- Lease expiry uses the monotonic clock.
- Disk tiers honour `fsync` (file and directory).
- The GPU tier no longer copies a payload to learn its size, and frees it on
  delete.
- The RAM tier no longer holds a file descriptor per payload.
- Allocations on a tier the process has no storage for are refused.
- Object compression is real: objects are written in the codec's file format
  (`.zst`, `.lz4`, `.gz`, `.br`, `.bz2`), and reads find every variant.
- `storage.data_mode` / `data_group` for every data file and segment, and
  `server.socket_mode` / `socket_group` for the Unix socket.

### Catalog

- Payload labels and label selectors (server, both clients, `payloadctl`, UI).
- Postgres indexes, foreign keys held on both backends, and a pool that
  recovers from dropped connections and times out
  (`database.postgres.acquire_timeout_ms`) when exhausted.
- `ImportPayload` checks the uploaded object instead of trusting the request.
- Concurrent metadata updates to one payload both survive.
- `GetLineage` is bounded (default depth, depth ceiling, edge cap).
- Starting a second instance on the same database no longer crashes.

### Clients

- C++: deleting an uncommitted object-tier payload releases its staged
  upload buffer.
- Python: `rpc_timeout`, label helpers.

### Observability

- Metrics, traces and logs follow the OpenTelemetry conventions, with new
  instruments for RPCs, spill and promote, eviction skips, tier occupancy,
  leases, the Postgres pool, object-store calls, auth rejections and the
  process. Stream metrics are opt-in (`metrics.stream_metrics_enabled`).
- The gateway carries W3C trace context through to the server and can export
  its own spans and metrics.

### Build, CI and supply chain

- Arrow 26.0.1, CUDA 13.5.0, PostgreSQL 19, Python 3.15 in CI, grpcio-tools
  1.85.
- CI runs ASan+UBSan and TSan, libFuzzer targets, blocking clang-tidy,
  Python lint and type checks, the API suite over TLS, the object-tier suite on
  SeaweedFS, and the Playwright UI suite. Coverage is reported for C++, Python
  and Go.
- Images are scanned with Trivy and carry SPDX SBOMs; CodeQL covers every
  language; actions are pinned to commit SHAs.
- arm64 images are built natively, on hosted runners for pull requests.

### Docs

- `docs/TESTING_STRATEGY.md` describes the suites, labels and CI jobs as they
  are; `docs/DISK_COLD_TIER.md` is a reference page; `DESIGN.md` documents
  stream semantics; `ARCHITECTURE.md`, the configuration guide and the client
  READMEs are corrected against the code.
