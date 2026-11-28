#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"

#ifdef ENABLE_OTEL

#include <dirent.h>
#include <opentelemetry/common/attribute_value.h>
#include <opentelemetry/context/context.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_metric_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_metric_exporter_options.h>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_options.h>
#include <opentelemetry/metrics/provider.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>
#if __has_include(<opentelemetry/sdk/metrics/periodic_exporting_metric_reader_factory.h>)
#define PAYLOAD_OTEL_METRIC_READER_FACTORY 1
#include <opentelemetry/sdk/metrics/periodic_exporting_metric_reader_factory.h>
#elif __has_include(<opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader_factory.h>)
#define PAYLOAD_OTEL_METRIC_READER_FACTORY 1
#include <opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader_factory.h>
#elif __has_include(<opentelemetry/sdk/metrics/periodic_exporting_metric_reader.h>)
#include <opentelemetry/sdk/metrics/periodic_exporting_metric_reader.h>
#else
#include <opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader.h>
#endif
#include <opentelemetry/sdk/metrics/aggregation/aggregation_config.h>
#include <opentelemetry/sdk/metrics/instruments.h>
#include <opentelemetry/sdk/metrics/view/instrument_selector.h>
#include <opentelemetry/sdk/metrics/view/meter_selector.h>
#include <opentelemetry/sdk/metrics/view/view.h>
#include <opentelemetry/sdk/resource/resource.h>

#include "config/config.pb.h"
#include "internal/observability/metrics_options.hpp"
#include "internal/observability/resource.hpp"
#include "internal/observability/version.hpp"

namespace payload::observability {
namespace otlp        = opentelemetry::exporter::otlp;
namespace metrics_api = opentelemetry::metrics;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace nostd       = opentelemetry::nostd;

namespace {
using AttributePair = std::pair<nostd::string_view, opentelemetry::common::AttributeValue>;
std::shared_ptr<sdkmetrics::MeterProvider> g_provider;

MetricsOptions g_metrics_options;

std::string ResolveEndpoint(const OtlpConfig& config) {
  std::string endpoint;
  if (!config.endpoint.empty()) {
    endpoint = config.endpoint;
  } else if (const char* signal_env = std::getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")) {
    return signal_env;
  } else if (const char* shared_env = std::getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) {
    endpoint = shared_env;
  }

  if (endpoint.empty()) {
    const bool  http     = config.transport == OtlpTransport::kHttpProtobuf;
    const char* fallback = http ? "http://localhost:4318/v1/metrics" : "localhost:4317";
    // Reached only when the operator switched this on, so silence would be
    // the wrong default: metrics_enabled is true and no endpoint was given,
    // and a collector on localhost is a guess. Without this line the export
    // fails on a loop with nothing in the log tying it back to config.
    LogWarn("observability.metrics_enabled is set but no OTLP endpoint is configured; assuming a local collector",
            {{"signal", "metrics"}, {"assumed_endpoint", fallback}, {"hint", "set observability.otlp_endpoint or OTEL_EXPORTER_OTLP_ENDPOINT"}});
    return fallback;
  }

  if (config.transport == OtlpTransport::kHttpProtobuf && endpoint.find("/v1/") == std::string::npos) {
    if (endpoint.back() == '/') endpoint.pop_back();
    endpoint += "/v1/metrics";
  }
  return endpoint;
}

template <typename Provider>
void ConfigureResource(Provider& provider, const opentelemetry::sdk::resource::Resource& res) {
  if constexpr (requires { provider.SetResource(res); }) {
    provider.SetResource(res);
  }
}

template <typename Provider>
void AddMetricReaderCompat(const std::shared_ptr<Provider>& provider, std::unique_ptr<sdkmetrics::MetricReader> reader) {
  if constexpr (requires { provider->AddMetricReader(std::move(reader)); }) {
    provider->AddMetricReader(std::move(reader));
  } else {
    provider->AddMetricReader(std::shared_ptr<sdkmetrics::MetricReader>(std::move(reader)));
  }
}

template <typename Instrument, typename Value, typename Attributes>
void AddWithAttributes(const nostd::shared_ptr<Instrument>& instrument, Value value, Attributes&& attributes) {
  if constexpr (requires { instrument->Add(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{}); }) {
    instrument->Add(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{});
  } else {
    instrument->Add(value, std::forward<Attributes>(attributes));
  }
}

template <typename Instrument, typename Value, typename Attributes>
void RecordWithAttributes(const nostd::shared_ptr<Instrument>& instrument, Value value, Attributes&& attributes) {
  if constexpr (requires { instrument->Record(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{}); }) {
    instrument->Record(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{});
  } else {
    instrument->Record(value, std::forward<Attributes>(attributes));
  }
}

nostd::string_view Sv(std::string_view s) {
  return {s.data(), s.size()};
}

// Every duration histogram is in seconds, with buckets from 0.5 ms to 60 s.
// They used to stop at 1 s, so any spill or promote of a few hundred MB, and
// any slow request, landed in the overflow bucket and every p99 above a
// second read the same.
constexpr std::array<double, 16> kSecondsBuckets = {0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60};

constexpr const char* kDurationHistograms[] = {
    "payload.request.duration",      "payload.spill.duration",          "payload.promote.duration",
    "payload.db.pool.wait.duration", "payload.object.request.duration",
};

std::unique_ptr<sdkmetrics::ViewRegistry> MakeViewRegistry() {
  auto view_registry = std::make_unique<sdkmetrics::ViewRegistry>();
  for (const char* name : kDurationHistograms) {
    auto agg_cfg = std::make_shared<sdkmetrics::HistogramAggregationConfig>();
    agg_cfg->boundaries_.assign(kSecondsBuckets.begin(), kSecondsBuckets.end());
    view_registry->AddView(std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, name, "s"),
                           std::make_unique<sdkmetrics::MeterSelector>("payload-manager", kInstrumentationVersion, ""),
                           std::make_unique<sdkmetrics::View>(name, "", sdkmetrics::AggregationType::kHistogram, agg_cfg));
  }
  return view_registry;
}

void Install(const OtlpConfig& config, uint32_t interval_ms, uint32_t timeout_ms) {
  const auto endpoint = ResolveEndpoint(config);

  std::unique_ptr<sdkmetrics::PushMetricExporter> exporter;
  if (config.transport == OtlpTransport::kHttpProtobuf) {
    otlp::OtlpHttpMetricExporterOptions options;
    options.url = endpoint;
    exporter    = otlp::OtlpHttpMetricExporterFactory::Create(options);
  } else {
    otlp::OtlpGrpcMetricExporterOptions options;
    options.endpoint            = endpoint;
    options.use_ssl_credentials = !config.insecure;
    exporter                    = otlp::OtlpGrpcMetricExporterFactory::Create(options);
  }

  sdkmetrics::PeriodicExportingMetricReaderOptions reader_options;
  reader_options.export_interval_millis = std::chrono::milliseconds(interval_ms);
  reader_options.export_timeout_millis  = std::chrono::milliseconds(std::max(1u, timeout_ms));
#ifdef PAYLOAD_OTEL_METRIC_READER_FACTORY
  auto reader = sdkmetrics::PeriodicExportingMetricReaderFactory::Create(std::move(exporter), reader_options);
#else
  auto reader = std::make_unique<sdkmetrics::PeriodicExportingMetricReader>(std::move(exporter), reader_options);
#endif

  auto resource = BuildServiceResource(config.service_name);
  g_provider    = std::make_shared<sdkmetrics::MeterProvider>(MakeViewRegistry(), resource);
  ConfigureResource(*g_provider, resource);
  AddMetricReaderCompat(g_provider, std::move(reader));

  metrics_api::Provider::SetMeterProvider(nostd::shared_ptr<metrics_api::MeterProvider>(g_provider));
}

// A level reported through an observable instrument, one value per label
// set. Shared by every gauge (and the observable counters) below.
struct Observed {
  using Labels = std::vector<std::pair<std::string, std::string>>;

  nostd::shared_ptr<metrics_api::ObservableInstrument> instrument;
  std::mutex                                           mutex;
  std::map<Labels, std::int64_t>                       values;

  void Set(Labels labels, std::uint64_t value) {
    const auto      clamped = static_cast<std::int64_t>(std::min<std::uint64_t>(value, std::numeric_limits<std::int64_t>::max()));
    std::lock_guard lock(mutex);
    values[std::move(labels)] = clamped;
  }

  static void Callback(metrics_api::ObserverResult result, void* state) {
    auto*           self = static_cast<Observed*>(state);
    std::lock_guard lock(self->mutex);
    auto            out = nostd::get<nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
    for (const auto& [labels, value] : self->values) {
      std::vector<AttributePair> attributes;
      attributes.reserve(labels.size());
      for (const auto& [k, v] : labels) attributes.emplace_back(nostd::string_view(k), nostd::string_view(v));
      out->Observe(value, attributes);
    }
  }

  void Bind(nostd::shared_ptr<metrics_api::ObservableInstrument> created) {
    instrument = std::move(created);
    instrument->AddCallback(&Observed::Callback, this);
  }
};

// Process-level gauges the C++ SDK has no runtime instrumentation for.
void ObserveCpuTime(metrics_api::ObserverResult result, void*) {
  rusage usage{};
  if (getrusage(RUSAGE_SELF, &usage) != 0) return;
  const double user   = static_cast<double>(usage.ru_utime.tv_sec) + static_cast<double>(usage.ru_utime.tv_usec) / 1e6;
  const double system = static_cast<double>(usage.ru_stime.tv_sec) + static_cast<double>(usage.ru_stime.tv_usec) / 1e6;
  auto         out    = nostd::get<nostd::shared_ptr<metrics_api::ObserverResultT<double>>>(result);
  out->Observe(user, std::initializer_list<AttributePair>{{"cpu.mode", "user"}});
  out->Observe(system, std::initializer_list<AttributePair>{{"cpu.mode", "system"}});
}

void ObserveMemoryUsage(metrics_api::ObserverResult result, void*) {
  // statm: total program size, then resident set size, both in pages.
  std::ifstream statm("/proc/self/statm");
  long long     size = 0, resident = 0;
  if (!(statm >> size >> resident)) return;
  auto out = nostd::get<nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
  out->Observe(static_cast<std::int64_t>(resident) * sysconf(_SC_PAGESIZE));
}

void ObserveOpenFds(metrics_api::ObserverResult result, void*) {
  DIR* dir = opendir("/proc/self/fd");
  if (dir == nullptr) return;
  std::int64_t count = 0;
  while (const dirent* entry = readdir(dir)) {
    if (entry->d_name[0] != '.') ++count;
  }
  closedir(dir);
  auto out = nostd::get<nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
  out->Observe(count - 1); // the directory stream's own descriptor
}

} // namespace

struct Metrics::Impl {
  nostd::shared_ptr<metrics_api::Meter> meter;

  // RPCs
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>>      requests;
  nostd::shared_ptr<metrics_api::Histogram<double>>           request_duration;
  nostd::shared_ptr<metrics_api::UpDownCounter<std::int64_t>> requests_active;

  // Data movement
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> spill_bytes;
  nostd::shared_ptr<metrics_api::Histogram<double>>      spill_duration;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> spill_failures;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> promote_bytes;
  nostd::shared_ptr<metrics_api::Histogram<double>>      promote_duration;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> eviction_skipped;
  Observed                                               spill_queue_depth;

  // Lifecycle
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> lifecycle;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> storage_orphaned;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> allocation_failures;

  // Tiers and media
  Observed tier_occupancy;
  Observed tier_count;
  Observed tier_capacity;
  Observed shm_size;
  Observed shm_free;

  // Leases
  Observed                                               leases_active;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> leases_expired;

  // Database
  Observed                                               db_pool_connections;
  nostd::shared_ptr<metrics_api::Histogram<double>>      db_pool_wait;
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> db_errors;

  // Object store
  nostd::shared_ptr<metrics_api::Histogram<double>> object_request_duration;

  // Streams
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> stream_appended;
  Observed                                               stream_lag;
  std::mutex                                             stream_mutex;
  struct StreamState {
    std::uint64_t                        head = 0; // last offset appended, +1 (0 = empty)
    std::map<std::string, std::uint64_t> committed;
  };
  std::map<std::string, StreamState, std::less<>> streams;

  // Auth and rings
  nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> auth_rejections;
  static constexpr std::size_t                           kRingGauges = 5;
  std::array<Observed, kRingGauges>                      ring_gauges;
  Observed                                               ring_reclaimed;

  // Process
  nostd::shared_ptr<metrics_api::ObservableInstrument> process_cpu;
  nostd::shared_ptr<metrics_api::ObservableInstrument> process_memory;
  nostd::shared_ptr<metrics_api::ObservableInstrument> process_fds;

  void RefreshStreamLag(const std::string& stream, const StreamState& state) {
    // The head is learned from appends this process has served, so until the
    // first one there is nothing to measure against; reporting 0 would read
    // as "caught up".
    if (state.head == 0) return;
    for (const auto& [group, offset] : state.committed) {
      // A group commits the last offset it has fully processed (stream.proto),
      // so lag is what has been appended after it.
      const std::uint64_t next = offset + 1;
      const std::uint64_t lag  = state.head > next ? state.head - next : 0;
      stream_lag.Set({{"stream", stream}, {"consumer_group", group}}, lag);
    }
  }
};

bool InitializeMetrics(const OtlpConfig& config) {
  // The SDK rejects a timeout that is not shorter than the interval, and on
  // rejection it discards *both* and reverts to its own 60s/30s defaults.
  Install(config, 1000, 500);
  return true;
}

bool InitializeMetrics(const payload::runtime::config::RuntimeConfig& config) {
  const auto& observability = config.observability();
  if (!observability.metrics_enabled()) {
    ShutdownMetrics();
    return false;
  }

  OtlpConfig otlp_config;
  otlp_config.endpoint = observability.otlp_endpoint();
  otlp_config.transport =
      observability.transport() == payload::runtime::config::OTLP_TRANSPORT_HTTP ? OtlpTransport::kHttpProtobuf : OtlpTransport::kGrpc;

  // Absent means keep the long-standing plaintext default; present means the
  // operator has said what they want.
  if (observability.has_otlp_insecure()) {
    otlp_config.insecure = observability.otlp_insecure();
  }

  const auto& metric_config          = observability.metrics();
  const auto  min_interval_ms        = metric_config.min_collection_interval_ms();
  const auto  configured_interval_ms = metric_config.collection_interval_ms() > 0 ? metric_config.collection_interval_ms() : 1000;
  const auto  effective_interval_ms  = std::max(min_interval_ms, configured_interval_ms);

  // A timeout that is not shorter than the interval makes the SDK discard both
  // and revert to its own 60s/30s defaults, so an unset timeout — whose SDK
  // default is 30s — silently turned the documented 1s interval into 60s.
  // Default it to half the interval, and clamp an operator value that would
  // trip the same rejection rather than letting it take the export interval
  // with it.
  auto timeout_ms = metric_config.export_timeout_ms() > 0 ? metric_config.export_timeout_ms() : effective_interval_ms / 2;
  if (timeout_ms >= effective_interval_ms) {
    LogWarn("observability.metrics.export_timeout_ms must be shorter than the collection interval; clamping",
            {{"requested_timeout_ms", std::to_string(timeout_ms)}, {"interval_ms", std::to_string(effective_interval_ms)}});
    timeout_ms = effective_interval_ms / 2;
  }

  Install(otlp_config, effective_interval_ms, timeout_ms);

  // Absent toggles keep their default — see metrics_options.hpp.
  g_metrics_options = ResolveMetricsOptions(metric_config);
  return true;
}

void ShutdownMetrics() {
  if (g_provider) {
    g_provider->ForceFlush();
    g_provider->Shutdown();
  }
  g_provider.reset();
}

Metrics::Metrics() : impl_(std::make_unique<Impl>()) {
  auto  provider = metrics_api::Provider::GetMeterProvider();
  auto& m        = *impl_;
  m.meter        = provider->GetMeter("payload-manager", kInstrumentationVersion);
  auto& meter    = *m.meter;

  // Units follow the OpenTelemetry conventions: "s" and "By" for real units,
  // and annotations in braces ("{request}") for counts. A bare "1" turned
  // into a _ratio suffix in Prometheus, and names ending in _ms picked up a
  // second _milliseconds.
  m.requests         = meter.CreateUInt64Counter("payload.requests", "RPCs handled, by route and gRPC status code", "{request}");
  m.request_duration = meter.CreateDoubleHistogram("payload.request.duration", "RPC duration, by route and gRPC status code", "s");
  m.requests_active  = meter.CreateInt64UpDownCounter("rpc.server.active_requests", "RPCs in progress", "{request}");

  m.spill_bytes      = meter.CreateUInt64Counter("payload.spill.bytes", "Bytes moved down a tier by spills", "By");
  m.spill_duration   = meter.CreateDoubleHistogram("payload.spill.duration", "Duration of successful spills", "s");
  m.spill_failures   = meter.CreateUInt64Counter("payload.spill.failures", "Spills that failed, by origin and reason", "{spill}");
  m.promote_bytes    = meter.CreateUInt64Counter("payload.promote.bytes", "Bytes moved up a tier by promotions", "By");
  m.promote_duration = meter.CreateDoubleHistogram("payload.promote.duration", "Duration of promotions that moved data, by trigger and tiers", "s");
  m.eviction_skipped =
      meter.CreateUInt64Counter("payload.eviction.skipped", "Eviction candidates passed over because they could not move", "{candidate}");
  m.spill_queue_depth.Bind(meter.CreateInt64ObservableGauge("payload.spill.queue_depth", "Payloads queued or being spilled", "{payload}"));

  m.lifecycle           = meter.CreateUInt64Counter("payload.lifecycle.transitions", "Payload lifecycle events, by event and tier", "{payload}");
  m.storage_orphaned    = meter.CreateUInt64Counter("payload.storage.orphaned",
                                                    "Payloads whose bytes could not be removed from a tier after the catalog moved on", "{payload}");
  m.allocation_failures = meter.CreateUInt64Counter("payload.allocation.failures", "Allocations refused for want of capacity", "{allocation}");

  m.tier_occupancy.Bind(meter.CreateInt64ObservableGauge("payload.tier.occupancy_bytes", "Bytes held on each tier", "By"));
  m.tier_count.Bind(meter.CreateInt64ObservableGauge("payload.tier.payload_count", "Payloads on each tier", "{payload}"));
  m.tier_capacity.Bind(meter.CreateInt64ObservableGauge("payload.tier.capacity_bytes", "Configured capacity of each capped tier", "By"));
  m.shm_size.Bind(meter.CreateInt64ObservableGauge("payload.shm.size", "Size of the tmpfs backing /dev/shm", "By"));
  m.shm_free.Bind(meter.CreateInt64ObservableGauge("payload.shm.free", "Free space on the tmpfs backing /dev/shm", "By"));

  m.leases_active.Bind(meter.CreateInt64ObservableGauge("payload.lease.active", "Read leases held", "{lease}"));
  m.leases_expired = meter.CreateUInt64Counter("payload.lease.expired_unreleased", "Read leases that ran out without being released", "{lease}");

  m.db_pool_connections.Bind(meter.CreateInt64ObservableGauge("payload.db.pool.connections", "Postgres pool connections, by state", "{connection}"));
  m.db_pool_wait = meter.CreateDoubleHistogram("payload.db.pool.wait.duration", "Time spent waiting for a pooled Postgres connection", "s");
  m.db_errors    = meter.CreateUInt64Counter("payload.db.errors", "Postgres connection failures, by kind", "{error}");

  m.object_request_duration =
      meter.CreateDoubleHistogram("payload.object.request.duration", "Object store operations, by operation and outcome", "s");

  m.stream_appended = meter.CreateUInt64Counter("payload.stream.entries_appended", "Stream entries appended", "{entry}");
  m.stream_lag.Bind(meter.CreateInt64ObservableGauge("payload.stream.consumer_lag",
                                                     "Entries appended to a stream past a consumer group's committed offset", "{entry}"));

  m.auth_rejections = meter.CreateUInt64Counter("payload.auth.rejections", "RPCs rejected for an invalid or absent token", "{request}");

  struct RingSpec {
    const char* name;
    const char* description;
    const char* unit;
  };
  static constexpr RingSpec kRing[Impl::kRingGauges] = {
      {"payload.ring.slots_total", "Configured slots in the ring", "{slot}"},
      {"payload.ring.slots_available", "Slots AcquireRingSlot could take right now", "{slot}"},
      {"payload.ring.slots_writing", "Slots held by a producer that has not committed", "{slot}"},
      {"payload.ring.slots_leased", "Slots pinned by at least one consumer read lease", "{slot}"},
      {"payload.ring.leases_active", "Sum of per-slot read-lease refcounts", "{lease}"},
  };
  for (std::size_t i = 0; i < Impl::kRingGauges; ++i) {
    m.ring_gauges[i].Bind(meter.CreateInt64ObservableGauge(kRing[i].name, kRing[i].description, kRing[i].unit));
  }
  // A running count the ring owns, so an observable counter: backends take
  // its rate. It used to be a gauge named _total.
  m.ring_reclaimed.Bind(
      meter.CreateInt64ObservableCounter("payload.ring.slots_reclaimed", "Slots taken back from a producer that never committed", "{slot}"));

  m.process_cpu = meter.CreateDoubleObservableCounter("process.cpu.time", "CPU time used by the process, by mode", "s");
  m.process_cpu->AddCallback(&ObserveCpuTime, nullptr);
  m.process_memory = meter.CreateInt64ObservableGauge("process.memory.usage", "Resident set size", "By");
  m.process_memory->AddCallback(&ObserveMemoryUsage, nullptr);
  m.process_fds = meter.CreateInt64ObservableGauge("process.unix.file_descriptor.count", "Open file descriptors", "{file_descriptor}");
  m.process_fds->AddCallback(&ObserveOpenFds, nullptr);
}

Metrics& Metrics::Instance() {
  static Metrics instance;
  return instance;
}

// --- RPCs ----------------------------------------------------------------------

namespace {
// rpc.server.active_requests follows the RPC semantic conventions, which name
// the method by rpc.service and rpc.method rather than one route string.
void AddActive(const nostd::shared_ptr<metrics_api::UpDownCounter<std::int64_t>>& active, std::string_view route, std::int64_t delta) {
  if (!g_metrics_options.route_labels_enabled) {
    AddWithAttributes(active, delta, std::initializer_list<AttributePair>{});
    return;
  }
  const auto       dot     = route.find('.');
  std::string_view service = dot == std::string_view::npos ? route : route.substr(0, dot);
  std::string_view method  = dot == std::string_view::npos ? std::string_view{} : route.substr(dot + 1);
  AddWithAttributes(active, delta, std::initializer_list<AttributePair>{{"rpc.service", Sv(service)}, {"rpc.method", Sv(method)}});
}
} // namespace

void Metrics::RequestStarted(std::string_view route) {
  if (!impl_ || !g_metrics_options.request_metrics_enabled) return;
  AddActive(impl_->requests_active, route, 1);
}

void Metrics::RecordRequest(std::string_view route, std::string_view code, double seconds) {
  if (!impl_ || !g_metrics_options.request_metrics_enabled) return;
  const bool                                 routes = g_metrics_options.route_labels_enabled;
  const std::initializer_list<AttributePair> with_route{{"route", Sv(route)}, {"rpc.grpc.status_code", Sv(code)}};
  const std::initializer_list<AttributePair> without_route{{"rpc.grpc.status_code", Sv(code)}};
  const auto&                                attributes = routes ? with_route : without_route;

  AddWithAttributes(impl_->requests, std::uint64_t{1}, attributes);
  if (g_metrics_options.request_latency_histograms_enabled) {
    RecordWithAttributes(impl_->request_duration, seconds, attributes);
  }
  AddActive(impl_->requests_active, route, -1);
}

// --- data movement -------------------------------------------------------------

void Metrics::RecordSpill(std::string_view op, std::string_view from_tier, std::string_view to_tier, std::uint64_t bytes, double seconds) {
  if (!impl_ || !g_metrics_options.spill_metrics_enabled) return;
  const std::initializer_list<AttributePair> attributes{{"op", Sv(op)}, {"from_tier", Sv(from_tier)}, {"to_tier", Sv(to_tier)}};
  AddWithAttributes(impl_->spill_bytes, bytes, attributes);
  RecordWithAttributes(impl_->spill_duration, seconds, attributes);
}

void Metrics::RecordSpillFailure(std::string_view op, std::string_view reason) {
  if (!impl_ || !g_metrics_options.spill_metrics_enabled) return;
  AddWithAttributes(impl_->spill_failures, std::uint64_t{1}, std::initializer_list<AttributePair>{{"op", Sv(op)}, {"reason", Sv(reason)}});
}

void Metrics::RecordPromote(std::string_view trigger, std::string_view from_tier, std::string_view to_tier, std::uint64_t bytes, double seconds) {
  if (!impl_ || !g_metrics_options.spill_metrics_enabled) return;
  const std::initializer_list<AttributePair> attributes{{"trigger", Sv(trigger)}, {"from_tier", Sv(from_tier)}, {"to_tier", Sv(to_tier)}};
  AddWithAttributes(impl_->promote_bytes, bytes, attributes);
  RecordWithAttributes(impl_->promote_duration, seconds, attributes);
}

void Metrics::RecordEvictionSkip(std::string_view tier, std::string_view reason) {
  if (!impl_ || !g_metrics_options.spill_metrics_enabled) return;
  AddWithAttributes(impl_->eviction_skipped, std::uint64_t{1}, std::initializer_list<AttributePair>{{"tier", Sv(tier)}, {"reason", Sv(reason)}});
}

void Metrics::SetSpillQueueDepth(std::size_t depth) {
  if (!impl_ || !g_metrics_options.spill_metrics_enabled) return;
  impl_->spill_queue_depth.Set({}, depth);
}

// --- lifecycle -------------------------------------------------------------------

void Metrics::RecordLifecycle(std::string_view event, std::string_view tier) {
  if (!impl_) return;
  AddWithAttributes(impl_->lifecycle, std::uint64_t{1}, std::initializer_list<AttributePair>{{"event", Sv(event)}, {"tier", Sv(tier)}});
}

void Metrics::RecordStorageOrphan(std::string_view tier) {
  if (!impl_) return;
  AddWithAttributes(impl_->storage_orphaned, std::uint64_t{1}, std::initializer_list<AttributePair>{{"tier", Sv(tier)}});
}

void Metrics::RecordAllocationFailure(std::string_view tier) {
  if (!impl_ || !g_metrics_options.request_metrics_enabled) return;
  AddWithAttributes(impl_->allocation_failures, std::uint64_t{1}, std::initializer_list<AttributePair>{{"tier", Sv(tier)}});
}

// --- tiers and media ---------------------------------------------------------------

namespace {
Observed::Labels TierLabels(std::string_view tier) {
  if (!g_metrics_options.tier_labels_enabled) return {};
  return {{"tier", std::string(tier)}};
}
} // namespace

void Metrics::SetTierOccupancyBytes(std::string_view tier, std::uint64_t bytes) {
  if (!impl_ || !g_metrics_options.tier_occupancy_metrics_enabled) return;
  impl_->tier_occupancy.Set(TierLabels(tier), bytes);
}

void Metrics::SetTierPayloadCount(std::string_view tier, std::uint64_t count) {
  if (!impl_ || !g_metrics_options.tier_occupancy_metrics_enabled) return;
  impl_->tier_count.Set(TierLabels(tier), count);
}

void Metrics::SetTierCapacityBytes(std::string_view tier, std::uint64_t bytes) {
  if (!impl_ || !g_metrics_options.tier_occupancy_metrics_enabled) return;
  impl_->tier_capacity.Set(TierLabels(tier), bytes);
}

void Metrics::SetShmBytes(std::uint64_t total, std::uint64_t free_bytes) {
  if (!impl_ || !g_metrics_options.tier_occupancy_metrics_enabled) return;
  impl_->shm_size.Set({}, total);
  impl_->shm_free.Set({}, free_bytes);
}

// --- leases ------------------------------------------------------------------------

void Metrics::SetLeasesActive(std::uint64_t count) {
  if (!impl_) return;
  impl_->leases_active.Set({}, count);
}

void Metrics::RecordLeasesExpiredUnreleased(std::uint64_t count) {
  if (!impl_ || count == 0) return;
  AddWithAttributes(impl_->leases_expired, count, std::initializer_list<AttributePair>{});
}

// --- database ------------------------------------------------------------------------

void Metrics::SetDbPoolConnections(std::uint64_t idle, std::uint64_t in_use) {
  if (!impl_) return;
  impl_->db_pool_connections.Set({{"state", "idle"}}, idle);
  impl_->db_pool_connections.Set({{"state", "in_use"}}, in_use);
}

void Metrics::ObserveDbPoolWait(double seconds) {
  if (!impl_) return;
  RecordWithAttributes(impl_->db_pool_wait, seconds, std::initializer_list<AttributePair>{});
}

void Metrics::RecordDbError(std::string_view kind) {
  if (!impl_) return;
  AddWithAttributes(impl_->db_errors, std::uint64_t{1}, std::initializer_list<AttributePair>{{"kind", Sv(kind)}});
}

// --- object store ----------------------------------------------------------------------

void Metrics::ObserveObjectRequest(std::string_view op, bool ok, double seconds) {
  if (!impl_) return;
  RecordWithAttributes(impl_->object_request_duration, seconds,
                       std::initializer_list<AttributePair>{{"op", Sv(op)}, {"outcome", ok ? "ok" : "error"}});
}

// --- streams -------------------------------------------------------------------------------

void Metrics::RecordStreamAppend(std::string_view stream, std::uint64_t entries, std::uint64_t last_offset) {
  if (!impl_ || !g_metrics_options.stream_metrics_enabled) return;
  AddWithAttributes(impl_->stream_appended, entries, std::initializer_list<AttributePair>{{"stream", Sv(stream)}});
  std::lock_guard lock(impl_->stream_mutex);
  auto [it, inserted] = impl_->streams.try_emplace(std::string(stream));
  it->second.head     = std::max(it->second.head, last_offset + 1);
  impl_->RefreshStreamLag(it->first, it->second);
}

void Metrics::SetStreamCommitted(std::string_view stream, std::string_view consumer_group, std::uint64_t offset) {
  if (!impl_ || !g_metrics_options.stream_metrics_enabled) return;
  std::lock_guard lock(impl_->stream_mutex);
  auto [it, inserted]                               = impl_->streams.try_emplace(std::string(stream));
  it->second.committed[std::string(consumer_group)] = offset;
  impl_->RefreshStreamLag(it->first, it->second);
}

void Metrics::ForgetStream(std::string_view stream) {
  if (!impl_) return;
  {
    std::lock_guard lock(impl_->stream_mutex);
    if (auto it = impl_->streams.find(stream); it != impl_->streams.end()) impl_->streams.erase(it);
  }
  std::lock_guard lock(impl_->stream_lag.mutex);
  std::erase_if(impl_->stream_lag.values, [&](const auto& entry) {
    return std::any_of(entry.first.begin(), entry.first.end(), [&](const auto& kv) { return kv.first == "stream" && kv.second == stream; });
  });
}

// --- auth and rings --------------------------------------------------------------------------

void Metrics::RecordAuthRejection(std::string_view reason) {
  // Deliberately not gated on request_metrics_enabled. Every other counter here
  // describes work the service did; this one describes work it refused, and a
  // deployment that turned request metrics off to reduce cardinality still
  // needs to see a spike in rejected calls.
  if (!impl_) return;
  AddWithAttributes(impl_->auth_rejections, std::uint64_t{1}, std::initializer_list<AttributePair>{{"reason", Sv(reason)}});
}

void Metrics::SetRingStats(std::string_view ring_id, const RingMetrics& stats) {
  if (!impl_ || !g_metrics_options.ring_metrics_enabled) return;
  // ring_id is always attached: these numbers mean nothing pooled across
  // rings, and rings are named in static config, so the label set is bounded.
  const Observed::Labels labels{{"ring_id", std::string(ring_id)}};
  const std::uint64_t    values[Impl::kRingGauges] = {stats.slots_total, stats.slots_available, stats.slots_writing, stats.slots_leased,
                                                      stats.leases_active};
  for (std::size_t i = 0; i < Impl::kRingGauges; ++i) impl_->ring_gauges[i].Set(labels, values[i]);
  impl_->ring_reclaimed.Set(labels, stats.slots_reclaimed);
}

} // namespace payload::observability

#endif
