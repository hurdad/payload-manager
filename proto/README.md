# Protobuf definitions

Every `.proto` in this project lives under this one root, so there is a single
`--proto_path`, a single protoc invocation and a single generated directory.

| Subtree | Package | Audience |
|---|---|---|
| `payload/manager/**` | `payload.manager.*` | **Public.** The network contract; clients link `payload_manager::proto`. |
| `config/**` | `payload.runtime.config` | **Node-local.** Runtime configuration; compiled into `payload_manager::config_proto`. |
| `arrow/**` | `pb.arrow.*` | Mirrors Arrow's own FileSystem options; `payload_manager::arrow_proto`. Not specific to this service, hence beside `config/` rather than inside it. The `pb.` prefix keeps the generated C++ types out of the real `arrow::` namespace. |
| `google/api/**` | `google.api` | Vendored googleapis, for the `google.api.http` method annotations. |

The public/private split is enforced by the **link graph**, not by directory
naming: the C++ and Python clients link `payload_manager::proto` and never
`payload_manager::config_proto`, so a client cannot reach runtime configuration
even by including a header. A folder name could not make that guarantee.

All three libraries are produced by the same codegen target (`generate_protos`);
only the compilation is separated.

---

## The public API

`payload/manager/**` is the **public network contract** for the Payload Manager.

It defines:

* the storage lifecycle protocol
* placement and leasing guarantees
* metadata catalog interfaces
* administrative inspection APIs

This API is versioned and backward-compatibility matters.
Anything outside `payload/manager/**` is internal and may change freely.

---

## Design Goals

The API is designed as a **storage runtime protocol**, not a file service.

Key principles:

1. Payload bytes never travel over gRPC
2. Payloads are immutable after commit
3. Readers must acquire a lease before accessing data
4. Placement may change at any time without a lease
5. Metadata is opaque to the storage engine

---

## Conceptual Model

| Layer | Service | Responsibility |
|---|---|---|
| Data plane | `PayloadDataService` | Safe reading of payloads |
| Catalog plane | `PayloadCatalogService` | Lifecycle and metadata |
| Ring | `PayloadRingService` | Fixed-slot shared-memory rings for high-rate producers |
| Streams | `PayloadStreamService` | Ordered logs of payload references |
| Admin plane | `PayloadAdminService` | Node inspection |

---

## Services

### PayloadDataService
High-frequency runtime operations used by compute workers.

Safe reading workflow:

```
ResolveSnapshot → advisory only
AcquireReadLease → stable location
read bytes
ReleaseLease
```

This service must be extremely fast and does not perform persistence operations.

---

### PayloadCatalogService
Persistent state modifications.

Responsible for:

* allocating payload IDs
* committing completed writes
* promotion and spilling
* deletion
* lineage tracking
* metadata storage

This is the authoritative state controller.

---

### PayloadRingService
A pre-allocated ring of fixed-size shared-memory slots (`TIER_RAM_RING`), for
producers that write faster than per-payload allocation allows. A producer
acquires a slot, writes it and commits; a consumer leases a committed slot by
its `RingSlotRef`, which carries a generation, so a reference to a slot that
has since been rewritten is refused rather than read. Slots are recycled,
never spilled. See `docs/ARCHITECTURE.md` (ring tier).

---

### PayloadStreamService
Ordered, append-only logs of payload IDs: Append, Read, GetRange, a live
Subscribe, and consumer-group checkpoints (Commit / GetCommitted). Entries
carry references only. Semantics, retention and delivery guarantees are in
`docs/DESIGN.md` §7 and in `runtime/v1/stream.proto`.

---

### PayloadAdminService
Operational inspection only.

Provides instantaneous node state and capacity information.

This is not a monitoring system — metrics belong in OpenTelemetry.

---

## Core Guarantees

### Immutability
After `CommitPayload`, payload bytes never change.

Any transformation produces a new `PayloadID`.

---

### Snapshot vs Lease

```
ResolveSnapshot → location may immediately change
AcquireReadLease → location guaranteed stable
```

Never read from a snapshot descriptor.

---

### Lease Semantics

A read lease guarantees:

* placement stability
* immutable bytes
* minimum requested tier

After lease expiration the payload may move instantly.

---

### Blocking Operations

Operations using `BLOCKING` policies return only when:

* the requested durability/tier condition is satisfied, or
* the operation definitively fails

---

### Delete Behavior

`force = true` immediately invalidates all active leases.

Clients must treat previously acquired descriptors as unusable.

---

## File Layout

```
proto/payload/manager/

core/v1/
  id.proto
  placement.proto
  policy.proto
  ring_slot.proto
  types.proto

runtime/v1/
  lease.proto
  lifecycle.proto
  ring.proto
  stream.proto
  tiering.proto

catalog/v1/
  archive_metadata.proto
  catalog.proto
  lineage.proto
  metadata.proto

admin/v1/
  stats.proto

services/v1/
  payload_admin_service.proto
  payload_catalog_service.proto
  payload_data_service.proto
  payload_ring_service.proto
  payload_stream_service.proto
```

---

## C++ Usage

Link only schema (no networking):

```
target_link_libraries(my_tool PRIVATE payload_manager::proto)
```

Link full gRPC server/client:

```
target_link_libraries(my_server PRIVATE payload_manager::grpc)
```

---

## Versioning Policy

* `/v1` is backward compatible
* fields may be added but not removed
* semantic guarantees must not change
* internal config is not part of API

---

## What This API Is Not

This is not:

* a file transfer protocol
* an object storage API
* a general message broker: streams carry payload references with
  at-least-once checkpoints, but there are no per-message acks, redelivery or
  work distribution between consumers

It is a **runtime memory/storage coordination protocol** for high-performance data pipelines.

---

## Future Compatibility

The API is designed to support:

* multi-tier memory (GPU / RAM / hot and cold disk / object / void)
* distributed execution engines
* external metadata indexers
* alternative transports (REST / IPC)

Without breaking clients.


