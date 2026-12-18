# Metrics Reference

This document describes the metrics Payload Manager emits when it is built with OpenTelemetry (OTEL) support and runtime metrics are turned on, and the traces and log levels that go with them.

## 1. Prerequisites

Metrics are emitted only when all of the following are true:

1. Payload Manager is built with OTEL support (`-DPAYLOAD_MANAGER_ENABLE_OTEL=ON`).
2. Runtime config sets `observability.metrics_enabled: true`.
3. An OTLP exporter endpoint is reachable.

When metrics are disabled at runtime, the metrics pipeline is shut down and no instruments are recorded.

## 2. Export pipeline behavior

### OTLP transport

`observability.transport` controls protocol selection:

- `OTLP_TRANSPORT_GRPC` (default): OTLP gRPC exporter.
- `OTLP_TRANSPORT_HTTP`: OTLP HTTP/protobuf exporter.

### Endpoint resolution order

If `observability.otlp_endpoint` is set, that value wins. Otherwise Payload Manager checks:

1. `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` for traces)
2. `OTEL_EXPORTER_OTLP_ENDPOINT`

If none are provided, the runtime default is:

- HTTP/protobuf: `http://localhost:4318/v1/metrics`
- gRPC: `localhost:4317`

### Resource attributes

Metrics and traces carry the same resource:

| Attribute | Value |
|---|---|
| `service.name` | `payload-manager` |
| `service.version` | The CMake project version, plus `+<commit>` for images CI builds (`PAYLOAD_MANAGER_GIT_SHA`). `PAYLOAD_SERVICE_VERSION` overrides it. |
| `deployment.environment` | `PAYLOAD_DEPLOYMENT_ENV`, or `unknown` when unset. |
| `host.name` | The host name. |

The standard variables win over all of these: `OTEL_SERVICE_NAME` sets `service.name`, and any key named in `OTEL_RESOURCE_ATTRIBUTES` (for example `deployment.environment=staging,k8s.pod.name=...`) is taken as given. Before this, every build reported `service.version` `0.1.0` and every stack, dev and CI included, reported `deployment.environment` `production`, and the OTEL variables were overridden.

## 3. Naming

Names follow the OpenTelemetry semantic conventions: durations are histograms in seconds (`s`), sizes are in bytes (`By`), and counts carry an annotation in braces (`{request}`, `{payload}`). Exported to Prometheus through the collector, the unit becomes a suffix and counters gain `_total`; the **Prometheus** column below gives the name to query.

Every duration histogram uses the same buckets, in seconds:

`0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60`

Tier labels use the short names `ram`, `gpu`, `disk_hot`, `disk_cold`, `object`, `void` and `ram_ring`.

## 4. Metrics catalog

### RPCs

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.requests` | Counter | `{request}` | `payload_requests_total` | `route`¹, `rpc.grpc.status_code` | `request_metrics_enabled` |
| `payload.request.duration` | Histogram | `s` | `payload_request_duration_seconds` | `route`¹, `rpc.grpc.status_code` | `request_metrics_enabled` and `request_latency_histograms_enabled` |
| `rpc.server.active_requests` | UpDownCounter | `{request}` | `rpc_server_active_requests` | `rpc.service`, `rpc.method`¹ | `request_metrics_enabled` |
| `payload.auth.rejections` | Counter | `{request}` | `payload_auth_rejections_total` | `reason` | none |

¹ Only when `route_labels_enabled` (the default).

- `route` is `<Service>.<Method>`, for example `CatalogService.Spill`. Every RPC is counted, the ring RPCs (`RingService.*`) and `AdminService.Stats` included.
- `rpc.grpc.status_code` is the canonical code name the client received: `OK`, `NOT_FOUND`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `ABORTED`, `RESOURCE_EXHAUSTED`, `UNAVAILABLE` or `INTERNAL`. It replaces the old `success` label, which put a caller's unknown id and a database outage in the same bucket. Error rate is `sum(rate(payload_requests_total{rpc_grpc_status_code!="OK"}[5m])) / sum(rate(payload_requests_total[5m]))`. For the service's own failures alone, select `INTERNAL|UNAVAILABLE|RESOURCE_EXHAUSTED`.
- `payload.auth.rejections` counts RPCs refused before they reach a handler, so they appear in no other request metric. `reason` is one of `missing`, `malformed_header`, `malformed`, `too_large`, `wrong_algorithm`, `bad_signature`, `missing_exp`, `expired`, `not_yet_valid`, `wrong_issuer`, `wrong_audience`, `insufficient_scope`. It is only emitted when `server.auth` is enabled, and is deliberately not gated on `request_metrics_enabled`: a deployment that turned request metrics off to reduce cardinality still needs to see a spike in rejected calls.

### Data movement

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.spill.bytes` | Counter | `By` | `payload_spill_bytes_total` | `op`, `from_tier`, `to_tier` | `spill_metrics_enabled` |
| `payload.spill.duration` | Histogram | `s` | `payload_spill_duration_seconds` | `op`, `from_tier`, `to_tier` | `spill_metrics_enabled` |
| `payload.spill.failures` | Counter | `{spill}` | `payload_spill_failures_total` | `op`, `reason` | `spill_metrics_enabled` |
| `payload.spill.queue_depth` | Gauge | `{payload}` | `payload_spill_queue_depth` | — | `spill_metrics_enabled` |
| `payload.promote.bytes` | Counter | `By` | `payload_promote_bytes_total` | `trigger`, `from_tier`, `to_tier` | `spill_metrics_enabled` |
| `payload.promote.duration` | Histogram | `s` | `payload_promote_duration_seconds` | `trigger`, `from_tier`, `to_tier` | `spill_metrics_enabled` |
| `payload.eviction.skipped` | Counter | `{candidate}` | `payload_eviction_skipped_total` | `tier`, `reason` | `spill_metrics_enabled` |

- `op` is `background` for the spill workers the tiering loop feeds, `rpc` for a blocking `Spill` call.
- Only spills and promotes that moved data are counted. A spill to `void` discards the payload instead, and is counted as a `voided` lifecycle event.
- Spill failure `reason` is the class of the error, from the same table that picks the gRPC status: `not_found`, `invalid_state`, `lease_conflict`, `resource_exhausted` (the target tier is full), `unavailable` (the database), `invalid_argument` or `internal`. The full message is in the `spill failed` log line.
- Promote `trigger` is `rpc` (`Promote`), `lease` (a read lease with a `min_tier`, which includes gateway downloads of cold payloads) or `prefetch`.
- `payload.eviction.skipped` counts each least-recently-used candidate the tiering loop passed over because it could not move now. `reason` is `exempt` (no-evict), `gone`, `busy` (not committed, or being moved or read under lock right now), `backoff` (its last spill failed; it is retried after 1 s, doubling to 60 s), `policy` (its stored spill target is not below its tier), `pinned`, `leased`, `policy` (its eviction policy keeps it on this tier), `target_unavailable` or `target_full`. A tier that stays over its threshold while this climbs is one eviction cannot relieve, and the reason says why.

### Payload lifecycle

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.lifecycle.transitions` | Counter | `{payload}` | `payload_lifecycle_transitions_total` | `event`, `tier` | none |
| `payload.allocation.failures` | Counter | `{allocation}` | `payload_allocation_failures_total` | `tier` | `request_metrics_enabled` |
| `payload.storage.orphaned` | Counter | `{payload}` | `payload_storage_orphaned_total` | `tier` | none |

- `event` is `allocated`, `committed`, `imported`, `deleted`, `expired` (removed by its TTL), `voided` (spilled to `void`) or `lost` (a RAM or GPU payload whose bytes did not survive a restart, removed from the catalog at start-up). `allocated - committed - imported` over a window is payloads that were allocated and never finished.
- `payload.allocation.failures` counts allocations refused because the tier was full.
- `payload.storage.orphaned` counts payloads whose bytes could not be removed from a tier after the catalog had moved on: after a delete, a promote or spill, or a failed spill's target copy. The bytes stay on the medium until removed by hand. Any increase is worth a look.

### Tiers and media

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.tier.occupancy_bytes` | Gauge | `By` | `payload_tier_occupancy_bytes` | `tier`² | `tier_occupancy_metrics_enabled` |
| `payload.tier.capacity_bytes` | Gauge | `By` | `payload_tier_capacity_bytes` | `tier`² | `tier_occupancy_metrics_enabled` |
| `payload.tier.payload_count` | Gauge | `{payload}` | `payload_tier_payload_count` | `tier`² | `tier_occupancy_metrics_enabled` |
| `payload.shm.size` | Gauge | `By` | `payload_shm_size_bytes` | — | `tier_occupancy_metrics_enabled` |
| `payload.shm.free` | Gauge | `By` | `payload_shm_free_bytes` | — | `tier_occupancy_metrics_enabled` |

² Only when `tier_labels_enabled` (the default).

- `payload.tier.capacity_bytes` is the configured cap, reported only for capped tiers, so `occupancy_bytes / capacity_bytes` is the fill ratio admission control works against.
- The shm gauges report the tmpfs backing `/dev/shm` itself. Tier occupancy only covers what this process handed out, so consumption from outside the service shows here before it causes a refusal. In a container the tmpfs is Docker's 64 MB default unless the deployment sets `--shm-size` or shares the host IPC namespace (`ipc: host`, which every service Compose stack here does).

### Leases

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.lease.active` | Gauge | `{lease}` | `payload_lease_active` | — | none |
| `payload.lease.expired_unreleased` | Counter | `{lease}` | `payload_lease_expired_unreleased_total` | — | none |

Both are sampled once a second, when the tiering loop sweeps expired leases. A lease that runs out without `ReleaseLease` is a reader that crashed or forgot to release; until it expires, it pins its payload against eviction and delete.

### Database

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.db.pool.connections` | Gauge | `{connection}` | `payload_db_pool_connections` | `state` (`idle`, `in_use`) | none |
| `payload.db.pool.wait.duration` | Histogram | `s` | `payload_db_pool_wait_duration_seconds` | — | none |
| `payload.db.errors` | Counter | `{error}` | `payload_db_errors_total` | `kind` | none |

Postgres only; the memory backend reports none of these.

- `in_use` reaching `database.postgres.max_connections` with the wait histogram climbing means the pool is the bottleneck.
- `kind` is `pool_timeout` (no connection came free within `acquire_timeout_ms`, and the request failed with `UNAVAILABLE`) or `broken_connection` (a pooled connection was found dead and the transaction retried on a new one, as after a Postgres restart).

### Object store

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.object.request.duration` | Histogram | `s` | `payload_object_request_duration_seconds` | `op` (`read`, `write`, `stat`, `delete`), `outcome` (`ok`, `error`) | none |

The object tier is the one remote dependency on the data path. Without this a slow or failing bucket showed up only as slow spills and promotes.

### Streams

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.stream.entries_appended` | Counter | `{entry}` | `payload_stream_entries_appended_total` | `stream` | `stream_metrics_enabled` |
| `payload.stream.consumer_lag` | Gauge | `{entry}` | `payload_stream_consumer_lag` | `stream`, `consumer_group` | `stream_metrics_enabled` |

**Off by default.** `stream` is `<namespace>/<name>`, and stream names come from clients, so the series count grows with the number of streams (times consumer groups, for lag). Enable it where streams are few and named in advance.

Lag is the number of entries appended after the group's last committed offset. It is computed from what this process has seen: the stream's head is learned from appends it served, so lag appears once a stream has had an append since startup and a group has committed since. Deleting a stream drops its series.

### Rings

| Instrument | Type | Unit | Prometheus | Attributes | Toggle |
|---|---|---|---|---|---|
| `payload.ring.slots_total` | Gauge | `{slot}` | `payload_ring_slots_total` | `ring_id` | `ring_metrics_enabled` |
| `payload.ring.slots_available` | Gauge | `{slot}` | `payload_ring_slots_available` | `ring_id` | `ring_metrics_enabled` |
| `payload.ring.slots_writing` | Gauge | `{slot}` | `payload_ring_slots_writing` | `ring_id` | `ring_metrics_enabled` |
| `payload.ring.slots_leased` | Gauge | `{slot}` | `payload_ring_slots_leased` | `ring_id` | `ring_metrics_enabled` |
| `payload.ring.leases_active` | Gauge | `{lease}` | `payload_ring_leases_active` | `ring_id` | `ring_metrics_enabled` |
| `payload.ring.slots_reclaimed` | Counter (observable) | `{slot}` | `payload_ring_slots_reclaimed_total` | `ring_id` | `ring_metrics_enabled` |

- `slots_total` is the number of slots configured, the denominator for the rest. The name ends in `_total` although it is a gauge; it predates the conventions here.
- `slots_available` is what `AcquireRingSlot` could take right now: slots neither being written nor pinned by a read lease. **This is the ring's headroom.** At `0`, the next `AcquireRingSlot` fails with `RESOURCE_EXHAUSTED` and the producer drops that capture, so a sustained `0` means data loss rather than back-pressure.
- `slots_writing` counts slots acquired by a producer that has not yet committed. It is briefly non-zero in normal operation. A slot that stays here belongs to a producer that died mid-capture, and is reclaimed after `slot_write_timeout_ms`.
- `slots_leased` counts slots pinned by at least one consumer read lease. Rising toward `slots_total` means consumers are falling behind the producer.
- `leases_active` is the sum of per-slot lease refcounts. It exceeds `slots_leased` whenever several consumers read the same capture, so `leases_active / slots_leased` is the effective fan-out.
- `slots_reclaimed` counts slots taken back from a producer that never committed. **Any increase means a producer died mid-capture**, or that `slot_write_timeout_ms` is below the producer's honest worst case. Either is worth an alert. It is an observable counter because the ring owns the running count; it used to be a gauge.

### Process

| Instrument | Type | Unit | Prometheus | Attributes |
|---|---|---|---|---|
| `process.cpu.time` | Counter (observable) | `s` | `process_cpu_time_seconds_total` | `cpu.mode` (`user`, `system`) |
| `process.memory.usage` | Gauge | `By` | `process_memory_usage_bytes` | — |
| `process.unix.file_descriptor.count` | Gauge | `{file_descriptor}` | `process_unix_file_descriptor_count` | — |

These are always on: the C++ SDK has no runtime instrumentation of its own. Memory is the resident set size. It includes the `/dev/shm` pages this process has touched, so it is not a measure of heap.

## 5. Renamed metrics

Most instruments were renamed to the conventions above in the same release, and the Prometheus names of the rest changed with their units. Dashboards and alerts written against the old Prometheus names need the new ones; `observability/dashboards/payload-manager.json` has been updated.

| Old Prometheus name | New Prometheus name | Also changed |
|---|---|---|
| `payload_request_count_total` | `payload_requests_total` | `success` label → `rpc_grpc_status_code` |
| `payload_request_latency_ms_milliseconds` | `payload_request_duration_seconds` | seconds; buckets to 60 s (they stopped at 1 s) |
| `payload_spill_duration_ms_milliseconds` | `payload_spill_duration_seconds` | seconds; adds `from_tier`, `to_tier` |
| `payload_spill_bytes_total` | `payload_spill_bytes_total` | adds `op` from the RPC path, and `from_tier`, `to_tier` |
| `payload_spill_failures_total` | `payload_spill_failures_total` | adds `op`; new `reason` values |
| `payload_spill_queue_depth_ratio` | `payload_spill_queue_depth` | |
| `payload_allocation_failure_count_total` | `payload_allocation_failures_total` | |
| `payload_tier_payload_count_ratio` | `payload_tier_payload_count` | |
| `payload_auth_rejections_total` | `payload_auth_rejections_total` | |
| `payload_shm_bytes_total` | `payload_shm_size_bytes` | |
| `payload_shm_bytes_free` | `payload_shm_free_bytes` | |
| `payload_ring_*_ratio` | `payload_ring_*` | |
| `payload_ring_slots_reclaimed_total_ratio` | `payload_ring_slots_reclaimed_total` | now a counter |

## 6. Runtime configuration knobs

`observability.metrics` supports the following controls.

**Every toggle below except `stream_metrics_enabled` is enabled when absent.** They are declared `optional` in the proto, so an unset field keeps its default rather than reading as an explicit `false`. Set one to `false` to turn it off. You do not need to enumerate them to get metrics: `observability.metrics_enabled: true` is enough, and that flag still gates the whole pipeline regardless of what this block says.

- **Instrument toggles**
  - `request_metrics_enabled`
  - `spill_metrics_enabled`
  - `tier_occupancy_metrics_enabled`
  - `ring_metrics_enabled`
  - `stream_metrics_enabled` (**off** unless set; see Streams)
- **Cardinality/cost controls**
  - `request_latency_histograms_enabled`
  - `route_labels_enabled`
  - `tier_labels_enabled`
- **Collection/export timing** (unlike the toggles, `0` here means "use the default")
  - `min_collection_interval_ms`
  - `collection_interval_ms`
  - `export_timeout_ms`

Export interval behavior:

- Effective interval = `max(min_collection_interval_ms, collection_interval_ms)`
- If `collection_interval_ms` is unset (`0`), a default of `1000 ms` is used before applying the minimum bound.
- `export_timeout_ms` defaults to half the interval, and is clamped to that if set at or above the interval: the SDK otherwise discards both and falls back to a 60 s interval.

## 7. Traces

Every RPC handled through the service layer gets a span named for its route, of kind `SERVER`, with:

- `rpc.system` `grpc`, `rpc.service` and `rpc.method` (from the route);
- `rpc.grpc.status_code`, the numeric code returned;
- `payload.id`, `stream.namespace` and `stream.name` where the request names one;
- on failure, an `exception` event and an error status.

Blocking spills add an internal `CatalogService.SpillItem` span per payload. The ring RPCs get request metrics but no span, because they run at capture rate. The service continues a trace from an incoming `traceparent`, so a client that propagates W3C trace context sees its call and the server's work in one trace.

## 8. Logging

A failed RPC logs one `RPC failed` line with the route, the error, the gRPC code and the payload or stream it concerned. A caller's mistake (`NOT_FOUND`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `ALREADY_EXISTS`, `ABORTED`) is logged at INFO. Failures that are the service's own (`INTERNAL`, `UNAVAILABLE`, `RESOURCE_EXHAUSTED`) are logged at ERROR, so an alert on ERROR lines fires on those alone. A failed ring RPC is not logged, because ring rejections after a slow consumer are routine at capture rate.

## 9. Operational guidance

- Disable `route_labels_enabled` if route-level cardinality becomes expensive.
- Disable `request_latency_histograms_enabled` for very constrained environments.
- Use `tier_labels_enabled` only when per-tier occupancy breakdown is needed.
- Ring gauges carry `ring_id` unconditionally. The numbers are meaningless pooled across rings, and the label set is bounded by static config rather than by traffic (one series per ring per gauge), so there is no traffic-driven cardinality to cap.
- Worth alerting on:
  - `payload_ring_slots_available == 0` sustained: captures are being dropped.
  - any increase in `payload_ring_slots_reclaimed_total`: a producer died.
  - any increase in `payload_storage_orphaned_total`: bytes leaked on a tier.
  - `payload_db_errors_total{kind="pool_timeout"}` rising: the pool is exhausted.
  - a tier's occupancy over its eviction threshold while `payload_eviction_skipped_total` climbs: eviction cannot relieve it.
- Keep export intervals at or above 1s unless you have a specific low-latency observability requirement.

## 10. Notes and caveats

- Metrics code is compiled behind `ENABLE_OTEL` and is inactive in non-OTEL builds.
- Before the instrument toggles were declared `optional`, each was read as a bare proto3 bool, so a config that enabled metrics without enumerating every toggle disabled all of them. If you carry a config that lists them explicitly, it keeps behaving exactly as before. If you were relying on the old behaviour to keep instruments off, set the ones you want off to `false`.
- Gauges are reported through observable callbacks, so backends show the value at each collection.
- Ring gauges are sampled on a 1 s timer by `RingMetricsPublisher` and read at collection time, so a value can be up to one sampling interval plus one collection interval stale. They are deliberately not pushed from the ring hot path, which runs at capture rate (up to 1 kHz per ring).
- The same ring numbers are available as an instantaneous, unsampled snapshot from the admin `Stats` RPC (`StatsResponse.rings`), which does not require OTEL.
