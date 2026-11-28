#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace payload::runtime::config {
class RuntimeConfig;
}

namespace payload::observability {

enum class OtlpTransport {
  kGrpc,
  kHttpProtobuf,
};

struct OtlpConfig {
  std::string   service_name{"payload-manager"};
  std::string   endpoint{};
  OtlpTransport transport{OtlpTransport::kGrpc};
  bool          insecure{true};
};

bool InitializeTracing(const OtlpConfig& config = {});
bool InitializeMetrics(const OtlpConfig& config = {});
bool InitializeTracing(const payload::runtime::config::RuntimeConfig& config);
bool InitializeMetrics(const payload::runtime::config::RuntimeConfig& config);
void ShutdownTracing();
void ShutdownMetrics();

// What a span stands for, as OpenTelemetry's SpanKind. kServer marks the span
// that represents an incoming RPC, which is what trace backends build service
// graphs and RED metrics from; everything else inside it is kInternal.
enum class SpanKind {
  kInternal,
  kServer,
};

class SpanScope {
 public:
  explicit SpanScope(std::string_view name, SpanKind kind = SpanKind::kInternal);
  ~SpanScope();

  SpanScope(const SpanScope&)            = delete;
  SpanScope& operator=(const SpanScope&) = delete;

  SpanScope(SpanScope&&) noexcept;
  SpanScope& operator=(SpanScope&&) noexcept;

  void SetAttribute(std::string_view key, std::string_view value);
  void SetAttribute(std::string_view key, std::int64_t value);
  void SetAttribute(std::string_view key, double value);
  void AddEvent(std::string_view name);
  // Records the exception as an event and marks the span as failed.
  void RecordException(std::string_view description);

 private:
#ifdef ENABLE_OTEL
  struct Impl;
  std::unique_ptr<Impl> impl_;
#endif
};

// Per-ring slot accounting, pushed into the ring gauges. Mirrors
// payload::ring::Ring::Stats, restated here so observability does not
// depend on internal/ring.
struct RingMetrics {
  std::uint64_t slots_total     = 0;
  std::uint64_t slots_available = 0;
  std::uint64_t slots_writing   = 0;
  std::uint64_t slots_leased    = 0;
  std::uint64_t leases_active   = 0;
  std::uint64_t slots_reclaimed = 0;
};

// Every instrument the service emits. docs/METRICS.md is the reference for
// names, units and attributes; every attribute here takes a bounded set of
// values, except the opt-in stream metrics, whose stream names are chosen by
// clients.
class Metrics {
 public:
  static Metrics& Instance();

  // --- RPCs --------------------------------------------------------------
  // A request began: raises rpc.server.active_requests.
  void RequestStarted(std::string_view route);
  // The request RequestStarted began has ended with gRPC status `code` (its
  // canonical name, "OK", "NOT_FOUND", ...) after `seconds`.
  void RecordRequest(std::string_view route, std::string_view code, double seconds);

  // --- data movement -------------------------------------------------------
  // op: rpc | background. Tiers by their short names: ram, disk_hot, ...
  void RecordSpill(std::string_view op, std::string_view from_tier, std::string_view to_tier, std::uint64_t bytes, double seconds);
  // reason: not_found | invalid_state | lease_conflict | resource_exhausted |
  //         unavailable | invalid_argument | internal
  void RecordSpillFailure(std::string_view op, std::string_view reason);
  // trigger: rpc | lease | prefetch
  void RecordPromote(std::string_view trigger, std::string_view from_tier, std::string_view to_tier, std::uint64_t bytes, double seconds);
  // A candidate the tiering loop could not evict; reason as
  // PayloadManager::EvictionSkipReason.
  void RecordEvictionSkip(std::string_view tier, std::string_view reason);
  void SetSpillQueueDepth(std::size_t depth);

  // --- payload lifecycle -----------------------------------------------------
  // event: allocated | committed | imported | deleted | expired | voided
  void RecordLifecycle(std::string_view event, std::string_view tier);
  // Bytes left behind on a tier because removing them failed after the
  // catalog had already moved on.
  void RecordStorageOrphan(std::string_view tier);
  void RecordAllocationFailure(std::string_view tier);

  // --- tiers and media ---------------------------------------------------------
  void SetTierOccupancyBytes(std::string_view tier, std::uint64_t bytes);
  void SetTierPayloadCount(std::string_view tier, std::uint64_t count);
  // The configured cap; not reported for an uncapped tier.
  void SetTierCapacityBytes(std::string_view tier, std::uint64_t bytes);
  // Live size and free space of the tmpfs backing /dev/shm. Distinct from tier
  // occupancy: the configured cap only covers what this process handed out,
  // while anything else on the same tmpfs consumes it invisibly.
  void SetShmBytes(std::uint64_t total, std::uint64_t free_bytes);

  // --- leases --------------------------------------------------------------------
  void SetLeasesActive(std::uint64_t count);
  // Leases that ran out without being released: readers that crashed or
  // forgot ReleaseLease.
  void RecordLeasesExpiredUnreleased(std::uint64_t count);

  // --- database --------------------------------------------------------------------
  void SetDbPoolConnections(std::uint64_t idle, std::uint64_t in_use);
  void ObserveDbPoolWait(double seconds);
  // kind: broken_connection | pool_timeout
  void RecordDbError(std::string_view kind);

  // --- object store ----------------------------------------------------------------
  // op: read | write | stat | delete
  void ObserveObjectRequest(std::string_view op, bool ok, double seconds);

  // --- streams (observability.metrics.stream_metrics_enabled, off by default) ------
  // `stream` is "namespace/name".
  void RecordStreamAppend(std::string_view stream, std::uint64_t entries, std::uint64_t last_offset);
  void SetStreamCommitted(std::string_view stream, std::string_view consumer_group, std::uint64_t offset);
  void ForgetStream(std::string_view stream);

  // --- auth and rings ------------------------------------------------------------------
  // Rejected RPCs, by a bounded reason label:
  //   missing | malformed_header | malformed | too_large | wrong_algorithm |
  //   bad_signature | missing_exp | expired | not_yet_valid | wrong_issuer |
  //   wrong_audience | insufficient_scope
  //
  // Needed because an authentication failure is invisible to every other
  // metric here: requests are counted only once they reach a handler, and a
  // rejected one never does.
  void RecordAuthRejection(std::string_view reason);
  // Latest slot accounting for one ring, labelled by ring_id. Pushed on a
  // timer rather than on state change: ring state moves at capture rate
  // (up to 1 kHz), and every gauge here is a level, not an event.
  void SetRingStats(std::string_view ring_id, const RingMetrics& stats);

 private:
  Metrics();
#ifdef ENABLE_OTEL
  struct Impl;
  std::unique_ptr<Impl> impl_;
#endif
};

#ifndef ENABLE_OTEL
inline bool InitializeTracing(const OtlpConfig&) {
  return false;
}
inline bool InitializeMetrics(const OtlpConfig&) {
  return false;
}
inline bool InitializeTracing(const payload::runtime::config::RuntimeConfig&) {
  return false;
}
inline bool InitializeMetrics(const payload::runtime::config::RuntimeConfig&) {
  return false;
}
inline void ShutdownTracing() {
}
inline void ShutdownMetrics() {
}

inline SpanScope::SpanScope(std::string_view, SpanKind) {
}
inline SpanScope::~SpanScope() {
}
inline SpanScope::SpanScope(SpanScope&&) noexcept            = default;
inline SpanScope& SpanScope::operator=(SpanScope&&) noexcept = default;
inline void       SpanScope::SetAttribute(std::string_view, std::string_view) {
}
inline void SpanScope::SetAttribute(std::string_view, std::int64_t) {
}
inline void SpanScope::SetAttribute(std::string_view, double) {
}
inline void SpanScope::AddEvent(std::string_view) {
}
inline void SpanScope::RecordException(std::string_view) {
}

inline Metrics::Metrics() {
}
inline Metrics& Metrics::Instance() {
  static Metrics instance;
  return instance;
}
inline void Metrics::RequestStarted(std::string_view) {
}
inline void Metrics::RecordRequest(std::string_view, std::string_view, double) {
}
inline void Metrics::RecordSpill(std::string_view, std::string_view, std::string_view, std::uint64_t, double) {
}
inline void Metrics::RecordSpillFailure(std::string_view, std::string_view) {
}
inline void Metrics::RecordPromote(std::string_view, std::string_view, std::string_view, std::uint64_t, double) {
}
inline void Metrics::RecordEvictionSkip(std::string_view, std::string_view) {
}
inline void Metrics::SetSpillQueueDepth(std::size_t) {
}
inline void Metrics::RecordLifecycle(std::string_view, std::string_view) {
}
inline void Metrics::RecordStorageOrphan(std::string_view) {
}
inline void Metrics::RecordAllocationFailure(std::string_view) {
}
inline void Metrics::SetTierOccupancyBytes(std::string_view, std::uint64_t) {
}
inline void Metrics::SetTierPayloadCount(std::string_view, std::uint64_t) {
}
inline void Metrics::SetTierCapacityBytes(std::string_view, std::uint64_t) {
}
inline void Metrics::SetShmBytes(std::uint64_t, std::uint64_t) {
}
inline void Metrics::SetLeasesActive(std::uint64_t) {
}
inline void Metrics::RecordLeasesExpiredUnreleased(std::uint64_t) {
}
inline void Metrics::SetDbPoolConnections(std::uint64_t, std::uint64_t) {
}
inline void Metrics::ObserveDbPoolWait(double) {
}
inline void Metrics::RecordDbError(std::string_view) {
}
inline void Metrics::ObserveObjectRequest(std::string_view, bool, double) {
}
inline void Metrics::RecordStreamAppend(std::string_view, std::uint64_t, std::uint64_t) {
}
inline void Metrics::SetStreamCommitted(std::string_view, std::string_view, std::uint64_t) {
}
inline void Metrics::ForgetStream(std::string_view) {
}
inline void Metrics::RecordAuthRejection(std::string_view) {
}
inline void Metrics::SetRingStats(std::string_view, const RingMetrics&) {
}
#endif

} // namespace payload::observability
