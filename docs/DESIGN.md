# Payload Manager Design Notes

This document captures practical design decisions and operating concepts that complement the architecture overview.

## 1. Core design principles

1. **Control-plane/data-plane separation:** avoid byte shuttling through orchestration.
2. **Stable read via leases:** clients can safely read while placement may otherwise evolve.
3. **Backend-agnostic persistence contracts:** same domain behavior across memory/PostgreSQL.
4. **Tier-aware placement:** match payload access patterns and pressure signals to appropriate media.
5. **Composable services:** admin, catalog, data, and stream concerns remain separable but consistent.

## 2. Payload lifecycle model

Typical path:

- **Allocate**: reserve identity and intended placement.
- **Commit**: finalize payload availability metadata.
- **Active**: payload available for lease-based reads.
- **Expire/Delete**: retention and explicit cleanup remove availability.

Design intent:

- Keep transitions explicit and auditable.
- Reject invalid state transitions early.
- Preserve metadata consistency even when payload bytes live externally.

## 3. Descriptor and lease semantics

### Descriptor

A descriptor communicates where/how data can be accessed (tier + location reference). It may be transient if placement changes.

### Read lease

A lease provides a temporary stability guarantee:

- Payload location is held stable while lease is valid.
- Service can enforce relocation constraints during lease lifetime.
- Explicit lease release allows aggressive resource reclamation.

## 4. Placement, tiering, and spill behavior

### Placement goals

- Prefer low-latency tiers (GPU/RAM) for hot payloads.
- Respect capacity and pressure signals.
- Consider policy inputs for durability/performance requirements.

### Tiering and spill

The tier chain is ordered from fastest to most durable:

```
GPU → RAM → DISK_HOT → [DISK_COLD] → (OBJECT | VOID)
```

`DISK_COLD` is present only when `storage.disk_cold` is configured; without it
hot disk demotes straight to object storage. See [Cold Disk Tier](./DISK_COLD_TIER.md).

When pressure rises:

- Lower-priority or colder payloads are candidates for spill.
- Spill scheduler and workers coordinate movement to lower-cost tiers.
- Metadata must remain authoritative during and after relocation.

Pressure is monitored independently for GPU, RAM, hot disk and cold disk. Each tier has a configurable capacity limit; when occupancy reaches its eviction threshold, the tiering manager picks the least-recently-used evictable payload (a commit, a read lease, a promotion and a prefetch each count as a use) from that tier and enqueues a spill task. A payload whose spill fails is passed over for a while (1 s, doubling to 60 s), so one that cannot move does not hold up the rest. It moves at most one victim per tier per tick (100 ms), and skips candidates that are pinned, leased, not yet committed, or whose target tier is full; `payload.eviction.skipped` counts each skip by reason. When a tier stays full, allocations on it fail with `RESOURCE_EXHAUSTED` rather than overcommitting.

`TIER_RAM_RING` is absent from that chain on purpose. Ring slots are pre-allocated
at startup and recycled in place, so there is nothing to spill and nothing to evict:
capacity is fixed at `n_slots × slot_size_bytes` and back-pressure is expressed by
`AcquireRingSlot` failing rather than by moving bytes to a slower tier. A producer
that finds every slot still leased drops the capture, per the ring's exhaustion
policy. See [Architecture](./ARCHITECTURE.md#ring-tier-tier_ram_ring).

### TIER_VOID: discard on eviction

`TIER_VOID` is the terminal tier for ephemeral payloads. When a payload spills to void it is deleted — no bytes are written anywhere.

Set `spill_target = TIER_VOID` in `EvictionPolicy` to mark a payload as ephemeral:

- If the payload is evicted from RAM under RAM pressure, it is deleted immediately rather than moved to disk.
- If the payload is evicted from either disk level under disk pressure, it is deleted rather than moved down.

The void tier is not durable. Setting `require_durable = true` alongside `spill_target = TIER_VOID` is rejected at spill time.

GPU eviction always moves a payload to `TIER_RAM`; `spill_target` applies from
RAM down. For payloads without an explicit `spill_target`:
- RAM eviction target defaults to `TIER_DISK_HOT`.
- Hot-disk eviction target is `TIER_DISK_COLD` when that tier is configured, otherwise `TIER_OBJECT`.
- Cold-disk eviction target is `TIER_OBJECT`.

## 5. Repository and transaction design

The repository (`internal/db`) centralizes consistency boundaries:

- Services depend on the contracts in `internal/db/api`, not on concrete engines.
- Two implementations satisfy them: `internal/db/memory` and `internal/db/postgres`.
  The in-memory one is the default when no `database` backend is configured, and is
  a full implementation rather than a test double. It does not survive a restart,
  and each transaction starts from a copy of the whole catalog, so it suits
  development, tests and small single-node deployments rather than large catalogs.
- Concurrent transactions on different keys never conflict. The memory backend
  merges each commit per key (payload, metadata entry, stream, consumer offset),
  which mirrors Postgres row-level locking.
- Transactions wrap multi-step state updates (payload, metadata, lineage, offsets).
- `tests/integration/repository_parity_test.cpp` runs both implementations through
  the same assertions, which is what keeps their semantics honest. The Postgres
  schema both the service and that suite create lives in one place,
  `db::postgres::BootstrapSchema`.

## 6. Metadata and lineage

- Metadata supports both direct lookup and historical context.
- Immutable metadata event patterns reduce ambiguity in audit trails.
- Lineage graph tracks derivation relationships for dependency-aware operations.

## 7. Streams and consumer offsets

A stream is an ordered log of payload references, named by `(namespace, name)`.
It never holds payload bytes; consumers resolve each entry's `payload_id`.

- **Offsets** are assigned by the server, start at 0, are contiguous per stream
  and are never reused, including after retention has removed every entry.
  Postgres keeps the next offset on the stream row (`streams.next_offset`), and
  the `UPDATE` that reserves it also serializes appends across connections. (One server instance runs per database: a second one is refused at start-up.)
- **Retention** (`retention_max_entries`, `retention_max_age_sec`) is applied
  inside each Append. A stream that receives no appends keeps its entries.
- **Read / GetRange** return at most 10,000 entries per call. Replays should be
  recorded as offset ranges, not timestamps.
- **Subscribe** streams existing entries and then blocks until an append to that
  stream wakes it; there is no polling query. It ends with `NOT_FOUND` when the
  stream is deleted and `UNAVAILABLE` when the server shuts down. A subscriber
  whose position was trimmed resumes at the oldest retained entry; the gap in
  offsets is how it can tell. `max_inflight` is not used yet.
- **Consumer groups** are checkpoints only: `Commit` stores a group's last
  processed offset and `GetCommitted` returns it with a `committed` flag. The
  server does not assign work or track membership, so delivery is
  at-least-once from the last commit.
- Append does not check that the payload exists, and entries may outlive their
  payloads (TTL, delete). Consumers handle `NOT_FOUND` on resolve.

## 8. Operational considerations

- **Observability-first:** metrics + traces should expose lease pressure, spill latency, tier occupancy, and backend health.
- **Migration safety:** schema versioning and migration ordering must remain deterministic.
- **Config clarity:** runtime behavior should be explicit through validated config.

## 9. Testing implications

Design choices imply testing needs:

- State machine tests for lifecycle transitions.
- Lease stability and expiry behavior tests.
- Backend contract parity tests.
- Integration tests for migration, gRPC status mapping, and stream ordering.

See [Testing](./TESTING_STRATEGY.md) for the suites, labels and CI jobs.
