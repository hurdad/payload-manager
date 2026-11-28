#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"

#ifdef ENABLE_OTEL

#include <opentelemetry/common/attribute_value.h>
#include <opentelemetry/context/context.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_metric_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_metric_exporter_options.h>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_options.h>
#include <opentelemetry/metrics/provider.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>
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

namespace payload::observability {
namespace otlp        = opentelemetry::exporter::otlp;
namespace metrics_api = opentelemetry::metrics;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace resource    = opentelemetry::sdk::resource;

namespace {
using AttributePair = std::pair<opentelemetry::nostd::string_view, opentelemetry::common::AttributeValue>;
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

resource::Resource BuildResource(const OtlpConfig& config) {
  char hostname[256] = {};
  gethostname(hostname, sizeof(hostname) - 1);

  const char* env_version = std::getenv("PAYLOAD_SERVICE_VERSION");
  const char* env_deploy  = std::getenv("PAYLOAD_DEPLOYMENT_ENV");

  resource::ResourceAttributes attrs = {
      {"service.name", config.service_name},
      {"service.version", std::string(env_version ? env_version : "0.1.0")},
      {"deployment.environment", std::string(env_deploy ? env_deploy : "production")},
      {"host.name", std::string(hostname)},
  };
  return resource::Resource::Create(attrs);
}

template <typename Provider>
void ConfigureResource(Provider& provider, const resource::Resource& res) {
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
void AddWithAttributes(const opentelemetry::nostd::shared_ptr<Instrument>& instrument, Value value, Attributes&& attributes) {
  if constexpr (requires { instrument->Add(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{}); }) {
    instrument->Add(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{});
  } else {
    instrument->Add(value, std::forward<Attributes>(attributes));
  }
}

template <typename Instrument, typename Value, typename Attributes>
void RecordWithAttributes(const opentelemetry::nostd::shared_ptr<Instrument>& instrument, Value value, Attributes&& attributes) {
  if constexpr (requires { instrument->Record(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{}); }) {
    instrument->Record(value, std::forward<Attributes>(attributes), opentelemetry::context::Context{});
  } else {
    instrument->Record(value, std::forward<Attributes>(attributes));
  }
}

// Histogram bucket boundaries capped at 1 s (1000 ms) for request-latency
// and spill-duration metrics.  Prometheus heatmap panels in Grafana reflect
// these boundaries as the y-axis range.
std::unique_ptr<sdkmetrics::ViewRegistry> MakeViewRegistry() {
  auto view_registry = std::make_unique<sdkmetrics::ViewRegistry>();

  // Sub-millisecond through 1 s, logarithmically spaced.
  const std::vector<double> kMsBuckets = {0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000};

  auto add_hist_view = [&](const std::string& instrument_name) {
    auto agg_cfg         = std::make_shared<sdkmetrics::HistogramAggregationConfig>();
    agg_cfg->boundaries_ = kMsBuckets;
    view_registry->AddView(std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, instrument_name, "ms"),
                           std::make_unique<sdkmetrics::MeterSelector>("payload-manager", "0.1.0", ""),
                           std::make_unique<sdkmetrics::View>(instrument_name, "", sdkmetrics::AggregationType::kHistogram, agg_cfg));
  };

  add_hist_view("payload.request.latency_ms");
  add_hist_view("payload.spill.duration_ms");
  return view_registry;
}

} // namespace

struct Metrics::Impl {
  opentelemetry::nostd::shared_ptr<metrics_api::Meter> meter;

  opentelemetry::nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> request_count;
  opentelemetry::nostd::shared_ptr<metrics_api::Histogram<double>>      request_latency_ms;
  opentelemetry::nostd::shared_ptr<metrics_api::Histogram<double>>      spill_duration_ms;
  opentelemetry::nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> spill_bytes_total;
  opentelemetry::nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> spill_failures_total;
  opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>   tier_occupancy_gauge;
  opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>   tier_count_gauge;
  opentelemetry::nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> allocation_failure_count;
  opentelemetry::nostd::shared_ptr<metrics_api::Counter<std::uint64_t>> auth_rejections_total;
  opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>   spill_queue_depth_gauge;
  opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>   shm_bytes_total_gauge;
  opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>   shm_bytes_free_gauge;

  // One observable gauge per RingMetrics field, each labelled by ring_id.
  // The callbacks all walk the same map, so they need to know which field
  // to read; that is what the binding carries, and the bindings live here
  // because AddCallback keeps the void* for the instrument's lifetime.
  static constexpr std::size_t                                                                     kRingGaugeCount = 6;
  std::array<opentelemetry::nostd::shared_ptr<metrics_api::ObservableInstrument>, kRingGaugeCount> ring_gauges;
  struct RingGaugeBinding {
    Impl*         impl                 = nullptr;
    std::uint64_t RingMetrics::* field = nullptr;
  };
  std::array<RingGaugeBinding, kRingGaugeCount> ring_gauge_bindings;
  std::mutex                                    ring_mutex;
  std::unordered_map<std::string, RingMetrics>  ring_values;

  std::mutex                                    tier_occupancy_mutex;
  std::unordered_map<std::string, std::int64_t> tier_occupancy_values;
  std::mutex                                    tier_count_mutex;
  std::unordered_map<std::string, std::int64_t> tier_count_values;
  std::atomic<std::int64_t>                     spill_queue_depth{0};
  std::atomic<std::int64_t>                     shm_bytes_total{0};
  std::atomic<std::int64_t>                     shm_bytes_free{0};
};

bool InitializeMetrics(const OtlpConfig& config) {
  auto endpoint = ResolveEndpoint(config);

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
  reader_options.export_interval_millis = std::chrono::milliseconds(1000);
  // The SDK rejects a timeout that is not shorter than the interval, and on
  // rejection it discards *both* and reverts to its own 60s/30s defaults. Its
  // default timeout is 30s, so setting only the interval turned this 1s export
  // into a 60s one, warning once on stderr and otherwise silently.
  reader_options.export_timeout_millis = std::chrono::milliseconds(500);
#ifdef PAYLOAD_OTEL_METRIC_READER_FACTORY
  auto reader = sdkmetrics::PeriodicExportingMetricReaderFactory::Create(std::move(exporter), reader_options);
#else
  auto reader = std::make_unique<sdkmetrics::PeriodicExportingMetricReader>(std::move(exporter), reader_options);
#endif

  auto resource = BuildResource(config);
  g_provider    = std::make_shared<sdkmetrics::MeterProvider>(MakeViewRegistry(), resource);
  ConfigureResource(*g_provider, resource);
  AddMetricReaderCompat(g_provider, std::move(reader));

  metrics_api::Provider::SetMeterProvider(opentelemetry::nostd::shared_ptr<metrics_api::MeterProvider>(g_provider));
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

  auto endpoint = ResolveEndpoint(otlp_config);

  std::unique_ptr<sdkmetrics::PushMetricExporter> exporter;
  if (otlp_config.transport == OtlpTransport::kHttpProtobuf) {
    otlp::OtlpHttpMetricExporterOptions options;
    options.url = endpoint;
    exporter    = otlp::OtlpHttpMetricExporterFactory::Create(options);
  } else {
    otlp::OtlpGrpcMetricExporterOptions options;
    options.endpoint            = endpoint;
    options.use_ssl_credentials = !otlp_config.insecure;
    exporter                    = otlp::OtlpGrpcMetricExporterFactory::Create(options);
  }

  const auto&                                      metric_config = observability.metrics();
  sdkmetrics::PeriodicExportingMetricReaderOptions reader_options;
  const auto                                       min_interval_ms = metric_config.min_collection_interval_ms();
  const auto configured_interval_ms     = metric_config.collection_interval_ms() > 0 ? metric_config.collection_interval_ms() : 1000;
  const auto effective_interval_ms      = std::max(min_interval_ms, configured_interval_ms);
  reader_options.export_interval_millis = std::chrono::milliseconds(effective_interval_ms);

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
  reader_options.export_timeout_millis = std::chrono::milliseconds(std::max(1u, timeout_ms));

#ifdef PAYLOAD_OTEL_METRIC_READER_FACTORY
  auto reader = sdkmetrics::PeriodicExportingMetricReaderFactory::Create(std::move(exporter), reader_options);
#else
  auto reader = std::make_unique<sdkmetrics::PeriodicExportingMetricReader>(std::move(exporter), reader_options);
#endif

  auto resource = BuildResource(otlp_config);
  g_provider    = std::make_shared<sdkmetrics::MeterProvider>(MakeViewRegistry(), resource);
  ConfigureResource(*g_provider, resource);
  AddMetricReaderCompat(g_provider, std::move(reader));

  metrics_api::Provider::SetMeterProvider(opentelemetry::nostd::shared_ptr<metrics_api::MeterProvider>(g_provider));

  // Absent toggles keep their default (on) rather than reading as an
  // explicit false — see metrics_options.hpp.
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
  auto provider = metrics_api::Provider::GetMeterProvider();
  impl_->meter  = provider->GetMeter("payload-manager", "0.1.0");

  impl_->request_count        = impl_->meter->CreateUInt64Counter("payload.request.count", "Total number of service requests", "1");
  impl_->request_latency_ms   = impl_->meter->CreateDoubleHistogram("payload.request.latency_ms", "End-to-end request latency in milliseconds", "ms");
  impl_->spill_failures_total = impl_->meter->CreateUInt64Counter(
      "payload.spill.failures_total", "Spill operations that failed; reason in {tier_unavailable, not_found, invalid_state, other}", "1");
  impl_->spill_duration_ms = impl_->meter->CreateDoubleHistogram("payload.spill.duration_ms", "Spill operation duration in milliseconds", "ms");
  impl_->spill_bytes_total = impl_->meter->CreateUInt64Counter("payload.spill.bytes_total", "Total bytes moved by spill operations", "By");
  impl_->allocation_failure_count =
      impl_->meter->CreateUInt64Counter("payload.allocation.failure_count", "Total number of allocation failures due to tier capacity", "1");
  impl_->auth_rejections_total =
      impl_->meter->CreateUInt64Counter("payload.auth.rejections_total", "Total number of RPCs rejected for an invalid or absent token", "1");
  impl_->tier_occupancy_gauge    = impl_->meter->CreateInt64ObservableGauge("payload.tier.occupancy_bytes", "Current tier occupancy in bytes", "By");
  impl_->tier_count_gauge        = impl_->meter->CreateInt64ObservableGauge("payload.tier.payload_count", "Number of payloads per tier", "1");
  impl_->spill_queue_depth_gauge = impl_->meter->CreateInt64ObservableGauge("payload.spill.queue_depth", "Number of payloads queued for spill", "1");
  impl_->spill_queue_depth_gauge->AddCallback(
      [](metrics_api::ObserverResult result, void* state) {
        auto* impl       = static_cast<Impl*>(state);
        auto  int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
        int_result->Observe(impl->spill_queue_depth.load());
      },
      impl_.get());
  // Live tmpfs size and free space. The tier occupancy gauges only report what
  // this process has handed out; these report the medium itself, so an operator
  // can see consumption from outside the service before it causes a refusal.
  impl_->shm_bytes_total_gauge = impl_->meter->CreateInt64ObservableGauge("payload.shm.bytes_total", "Size of the tmpfs backing /dev/shm", "By");
  impl_->shm_bytes_free_gauge  = impl_->meter->CreateInt64ObservableGauge("payload.shm.bytes_free", "Free space on the tmpfs backing /dev/shm", "By");
  impl_->shm_bytes_total_gauge->AddCallback(
      [](metrics_api::ObserverResult result, void* state) {
        auto* impl       = static_cast<Impl*>(state);
        auto  int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
        int_result->Observe(impl->shm_bytes_total.load());
      },
      impl_.get());
  impl_->shm_bytes_free_gauge->AddCallback(
      [](metrics_api::ObserverResult result, void* state) {
        auto* impl       = static_cast<Impl*>(state);
        auto  int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
        int_result->Observe(impl->shm_bytes_free.load());
      },
      impl_.get());

  // Ring gauges. Every one is a level rather than an event, including
  // slots_reclaimed_total: the ring owns the running count, so reporting
  // it as a gauge keeps the client side of this stateless. Backends that
  // want a rate can difference it.
  struct RingGaugeSpec {
    const char*   name;
    const char*   description;
    std::uint64_t RingMetrics::* field;
  };
  static constexpr RingGaugeSpec kRingGaugeSpecs[Impl::kRingGaugeCount] = {
      {"payload.ring.slots_total", "Configured slots in the ring", &RingMetrics::slots_total},
      {"payload.ring.slots_available", "Slots AcquireRingSlot could take right now", &RingMetrics::slots_available},
      {"payload.ring.slots_writing", "Slots held by a producer that has not committed", &RingMetrics::slots_writing},
      {"payload.ring.slots_leased", "Slots pinned by at least one consumer read lease", &RingMetrics::slots_leased},
      {"payload.ring.leases_active", "Sum of per-slot read-lease refcounts", &RingMetrics::leases_active},
      {"payload.ring.slots_reclaimed_total", "Slots taken back from a producer that never committed", &RingMetrics::slots_reclaimed},
  };
  for (std::size_t i = 0; i < Impl::kRingGaugeCount; ++i) {
    impl_->ring_gauges[i]         = impl_->meter->CreateInt64ObservableGauge(kRingGaugeSpecs[i].name, kRingGaugeSpecs[i].description, "1");
    impl_->ring_gauge_bindings[i] = Impl::RingGaugeBinding{impl_.get(), kRingGaugeSpecs[i].field};
    impl_->ring_gauges[i]->AddCallback(
        [](metrics_api::ObserverResult result, void* state) {
          auto*                       binding = static_cast<Impl::RingGaugeBinding*>(state);
          std::lock_guard<std::mutex> lock(binding->impl->ring_mutex);
          auto int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
          for (const auto& [ring_id, stats] : binding->impl->ring_values) {
            // ring_id is always attached: these numbers mean nothing
            // pooled across rings, and the label set is bounded by static
            // config rather than by traffic.
            const std::initializer_list<AttributePair> attributes = {{"ring_id", ring_id}};
            int_result->Observe(static_cast<std::int64_t>(stats.*(binding->field)), attributes);
          }
        },
        &impl_->ring_gauge_bindings[i]);
  }

  impl_->tier_occupancy_gauge->AddCallback(
      [](metrics_api::ObserverResult result, void* state) {
        auto*                       impl = static_cast<Impl*>(state);
        std::lock_guard<std::mutex> lock(impl->tier_occupancy_mutex);
        auto int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
        for (const auto& [tier, bytes] : impl->tier_occupancy_values) {
          if (g_metrics_options.tier_labels_enabled) {
            const std::initializer_list<AttributePair> attributes = {{"tier", tier}};
            int_result->Observe(bytes, attributes);
          } else {
            int_result->Observe(bytes);
          }
        }
      },
      impl_.get());
  impl_->tier_count_gauge->AddCallback(
      [](metrics_api::ObserverResult result, void* state) {
        auto*                       impl = static_cast<Impl*>(state);
        std::lock_guard<std::mutex> lock(impl->tier_count_mutex);
        auto int_result = opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<metrics_api::ObserverResultT<std::int64_t>>>(result);
        for (const auto& [tier, count] : impl->tier_count_values) {
          if (g_metrics_options.tier_labels_enabled) {
            const std::initializer_list<AttributePair> attributes = {{"tier", tier}};
            int_result->Observe(count, attributes);
          } else {
            int_result->Observe(count);
          }
        }
      },
      impl_.get());
}

Metrics& Metrics::Instance() {
  static Metrics instance;
  return instance;
}

void Metrics::RecordRequest(std::string_view route, bool success) {
  if (!impl_ || !impl_->request_count || !g_metrics_options.request_metrics_enabled) {
    return;
  }

  if (g_metrics_options.route_labels_enabled) {
    const opentelemetry::nostd::string_view    route_sv(route.data(), route.size());
    const std::initializer_list<AttributePair> attributes = {{"route", route_sv}, {"success", success}};
    AddWithAttributes(impl_->request_count, static_cast<std::uint64_t>(1), attributes);
    return;
  }

  const std::initializer_list<AttributePair> attributes = {{"success", success}};
  AddWithAttributes(impl_->request_count, static_cast<std::uint64_t>(1), attributes);
}

void Metrics::ObserveRequestLatencyMs(std::string_view route, double latency_ms) {
  if (!impl_ || !impl_->request_latency_ms || !g_metrics_options.request_metrics_enabled || !g_metrics_options.request_latency_histograms_enabled) {
    return;
  }

  if (g_metrics_options.route_labels_enabled) {
    const opentelemetry::nostd::string_view    route_sv(route.data(), route.size());
    const std::initializer_list<AttributePair> attributes = {{"route", route_sv}};
    RecordWithAttributes(impl_->request_latency_ms, latency_ms, attributes);
    return;
  }

  RecordWithAttributes(impl_->request_latency_ms, latency_ms, std::initializer_list<AttributePair>{});
}

void Metrics::ObserveSpillDurationMs(std::string_view op, double duration_ms) {
  if (!impl_ || !impl_->spill_duration_ms || !g_metrics_options.spill_metrics_enabled) {
    return;
  }

  const opentelemetry::nostd::string_view    op_sv(op.data(), op.size());
  const std::initializer_list<AttributePair> attributes = {{"op", op_sv}};
  RecordWithAttributes(impl_->spill_duration_ms, duration_ms, attributes);
}

void Metrics::RecordSpillBytes(std::string_view op, std::uint64_t bytes) {
  if (!impl_ || !impl_->spill_bytes_total || !g_metrics_options.spill_metrics_enabled) {
    return;
  }

  const opentelemetry::nostd::string_view    op_sv(op.data(), op.size());
  const std::initializer_list<AttributePair> attributes = {{"op", op_sv}};
  AddWithAttributes(impl_->spill_bytes_total, bytes, attributes);
}

void Metrics::SetShmBytes(std::uint64_t total, std::uint64_t free_bytes) {
  if (!impl_ || !impl_->shm_bytes_total_gauge || !g_metrics_options.tier_labels_enabled) {
    return;
  }

  impl_->shm_bytes_total.store(static_cast<std::int64_t>(total));
  impl_->shm_bytes_free.store(static_cast<std::int64_t>(free_bytes));
}

void Metrics::RecordSpillFailure(std::string_view reason) {
  if (!impl_ || !impl_->spill_failures_total || !g_metrics_options.spill_metrics_enabled) {
    return;
  }

  const opentelemetry::nostd::string_view    reason_sv(reason.data(), reason.size());
  const std::initializer_list<AttributePair> attributes = {{"reason", reason_sv}};
  AddWithAttributes(impl_->spill_failures_total, static_cast<std::uint64_t>(1), attributes);
}

void Metrics::RecordAllocationFailure(std::string_view tier) {
  if (!impl_ || !impl_->allocation_failure_count || !g_metrics_options.request_metrics_enabled) {
    return;
  }

  const opentelemetry::nostd::string_view    tier_sv(tier.data(), tier.size());
  const std::initializer_list<AttributePair> attributes = {{"tier", tier_sv}};
  AddWithAttributes(impl_->allocation_failure_count, static_cast<std::uint64_t>(1), attributes);
}

void Metrics::RecordAuthRejection(std::string_view reason) {
  // Deliberately not gated on request_metrics_enabled. Every other counter here
  // describes work the service did; this one describes work it refused, and a
  // deployment that turned request metrics off to reduce cardinality still
  // needs to see a spike in rejected calls.
  if (!impl_ || !impl_->auth_rejections_total) {
    return;
  }

  const opentelemetry::nostd::string_view    reason_sv(reason.data(), reason.size());
  const std::initializer_list<AttributePair> attributes = {{"reason", reason_sv}};
  AddWithAttributes(impl_->auth_rejections_total, static_cast<std::uint64_t>(1), attributes);
}

void Metrics::SetSpillQueueDepth(std::size_t depth) {
  if (!impl_ || !impl_->spill_queue_depth_gauge || !g_metrics_options.spill_metrics_enabled) {
    return;
  }

  impl_->spill_queue_depth.store(static_cast<std::int64_t>(depth));
}

void Metrics::SetRingStats(std::string_view ring_id, const RingMetrics& stats) {
  if (!impl_ || !impl_->ring_gauges[0] || !g_metrics_options.ring_metrics_enabled) {
    return;
  }
  std::lock_guard<std::mutex> lock(impl_->ring_mutex);
  impl_->ring_values[std::string(ring_id)] = stats;
}

void Metrics::SetTierOccupancyBytes(std::string_view tier, std::uint64_t bytes) {
  if (!impl_ || !impl_->tier_occupancy_gauge || !g_metrics_options.tier_occupancy_metrics_enabled) {
    return;
  }

  std::lock_guard<std::mutex> lock(impl_->tier_occupancy_mutex);
  impl_->tier_occupancy_values[std::string(tier)] = bytes <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())
                                                        ? static_cast<std::int64_t>(bytes)
                                                        : std::numeric_limits<std::int64_t>::max();
}

void Metrics::SetTierPayloadCount(std::string_view tier, std::uint64_t count) {
  if (!impl_ || !impl_->tier_count_gauge || !g_metrics_options.tier_occupancy_metrics_enabled) {
    return;
  }

  std::lock_guard<std::mutex> lock(impl_->tier_count_mutex);
  impl_->tier_count_values[std::string(tier)] =
      static_cast<std::int64_t>(std::min(count, static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())));
}

} // namespace payload::observability

#endif
