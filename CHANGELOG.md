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

### Added

- A Helm chart, `charts/payload-manager`, published to
  `oci://ghcr.io/hurdad/charts/payload-manager` for tags `chart-v<version>`.
  It has its own version, apart from the server's.

### Fixed

- Disk payloads written by a client could be lost, and spilled ones could not
  be read. The client resolved `<uuid>.bin` against its own working directory:
  it wrote a stray file there, `CommitPayload` succeeded, and the service kept
  zeros.
- A lost reply to `ImportPayload` left a `DURABLE` payload with no bytes,
  because the client deleted the object it had uploaded. `CommitPayload` (C++
  and Python) now asks the service, succeeds if the import happened, and
  deletes the object only when it certainly did not.
- C++ client: `AcquireReadableBuffer` releases its lease when the bytes cannot
  be opened, as the Python client does.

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
