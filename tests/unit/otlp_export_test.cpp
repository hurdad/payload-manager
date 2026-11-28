// What the service exports actually arrives, with the names dashboards query.
//
// observability_init_test checks the providers wire up with no collector
// present. That leaves untested the part an operator sees: spans and metrics
// leaving the process. The observable gauges (tier occupancy, ring stats,
// shm, spill queue depth) only run their callbacks on collection, so without
// an export they never ran at all. Here a minimal OTLP/HTTP receiver on
// loopback collects each request, and the tests look for the instrument,
// span, attribute and event names in the protobuf bodies; protobuf stores
// strings verbatim, so no decoding is needed.

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "config/config.pb.h"
#include "internal/observability/spans.hpp"
#include "internal/service/observe_rpc.hpp"
#include "internal/util/errors.hpp"

namespace {

namespace obs = payload::observability;
namespace cfg = payload::runtime::config;

// The SDK reads OTEL_RESOURCE_ATTRIBUTES once per process, at the first
// Resource::Create, so it is set before main as a deployment would set it
// before start. Every signal here then carries it, which is what the metrics
// test checks for: the service must not overwrite what the operator set.
const bool kResourceEnvSet = [] {
  ::setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=pm-test-env", 1);
  return true;
}();

// Accepts one HTTP/1.1 request per connection and answers 200 with an empty
// body, which OTLP/HTTP treats as a full success.
class OtlpHttpSink {
 public:
  OtlpHttpSink() {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port        = 0;
    if (::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 || ::listen(fd_, 16) != 0) std::abort();
    socklen_t len = sizeof(addr);
    ::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len);
    port_   = ntohs(addr.sin_port);
    thread_ = std::thread([this] { Serve(); });
  }
  ~OtlpHttpSink() {
    stop_ = true;
    ::shutdown(fd_, SHUT_RDWR);
    ::close(fd_);
    thread_.join();
  }

  std::string Url() const {
    return "http://127.0.0.1:" + std::to_string(port_);
  }

  // Every body posted to `path` so far, concatenated.
  std::string Bodies(const std::string& path) {
    std::lock_guard<std::mutex> lock(mu_);
    std::string                 all;
    for (const auto& [p, body] : requests_) {
      if (p == path) all += body;
    }
    return all;
  }

  // Waits until the bodies posted to `path` contain every one of `needles`.
  bool WaitFor(const std::string& path, const std::vector<std::string>& needles, std::chrono::seconds timeout = std::chrono::seconds(15)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      const auto all = Bodies(path);
      bool       ok  = true;
      for (const auto& n : needles) ok = ok && all.find(n) != std::string::npos;
      if (ok) return true;
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return false;
  }

  std::string Missing(const std::string& path, const std::vector<std::string>& needles) {
    const auto  all = Bodies(path);
    std::string out;
    for (const auto& n : needles) {
      if (all.find(n) == std::string::npos) out += " " + n;
    }
    return out;
  }

 private:
  void Serve() {
    while (!stop_) {
      const int c = ::accept(fd_, nullptr, nullptr);
      if (c < 0) continue;
      Handle(c);
      ::close(c);
    }
  }

  static bool ReadMore(int c, std::string& buf) {
    char       chunk[16384];
    const auto n = ::recv(c, chunk, sizeof(chunk), 0);
    if (n <= 0) return false;
    buf.append(chunk, static_cast<size_t>(n));
    return true;
  }

  void Handle(int c) {
    std::string buf;
    size_t      header_end = std::string::npos;
    while ((header_end = buf.find("\r\n\r\n")) == std::string::npos) {
      if (!ReadMore(c, buf)) return;
    }
    const std::string headers = buf.substr(0, header_end);
    const auto        sp1     = headers.find(' ');
    const auto        sp2     = headers.find(' ', sp1 + 1);
    const std::string path    = headers.substr(sp1 + 1, sp2 - sp1 - 1);
    size_t            length  = 0;
    for (const char* key : {"Content-Length: ", "content-length: "}) {
      if (const auto at = headers.find(key); at != std::string::npos) length = std::strtoul(headers.c_str() + at + std::strlen(key), nullptr, 10);
    }
    if (headers.find("100-continue") != std::string::npos) {
      constexpr char kContinue[] = "HTTP/1.1 100 Continue\r\n\r\n";
      (void)::send(c, kContinue, sizeof(kContinue) - 1, MSG_NOSIGNAL);
    }
    std::string body = buf.substr(header_end + 4);
    while (body.size() < length) {
      if (!ReadMore(c, body)) return;
    }
    {
      std::lock_guard<std::mutex> lock(mu_);
      requests_.emplace_back(path, std::move(body));
    }
    constexpr char kOk[] = "HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    (void)::send(c, kOk, sizeof(kOk) - 1, MSG_NOSIGNAL);
  }

  int                                              fd_   = -1;
  int                                              port_ = 0;
  std::atomic<bool>                                stop_{false};
  std::thread                                      thread_;
  std::mutex                                       mu_;
  std::vector<std::pair<std::string, std::string>> requests_;
};

cfg::RuntimeConfig HttpObservability(const OtlpHttpSink& sink) {
  cfg::RuntimeConfig config;
  auto*              o = config.mutable_observability();
  o->set_otlp_endpoint(sink.Url());
  o->set_transport(cfg::OTLP_TRANSPORT_HTTP);
  return config;
}

} // namespace

TEST(OtlpExport, ASpanArrivesWithItsAttributesEventsAndError) {
  OtlpHttpSink    sink;
  obs::OtlpConfig otlp;
  otlp.endpoint  = sink.Url(); // the /v1/traces suffix is added for HTTP
  otlp.transport = obs::OtlpTransport::kHttpProtobuf;
  ASSERT_TRUE(obs::InitializeTracing(otlp));
  {
    obs::SpanScope outer("pm.test.outer");
    outer.SetAttribute("pm.attr.str", std::string_view("v"));
    outer.SetAttribute("pm.attr.int", std::int64_t{7});
    outer.SetAttribute("pm.attr.double", 1.5);
    outer.AddEvent("pm.event.checkpoint");
    outer.RecordException("pm-test-failure");
    obs::SpanScope moved(std::move(outer));
    moved.SetAttribute("pm.attr.after_move", std::string_view("still-recording"));
  }
  obs::ShutdownTracing(); // flushes the batch processor
  const std::vector<std::string> want = {"/v1/traces",          "pm.test.outer",     "pm.attr.str",     "pm.attr.int",        "pm.attr.double",
                                         "pm.event.checkpoint", "exception.message", "pm-test-failure", "pm.attr.after_move", "payload-manager"};
  std::vector<std::string>       in_body(want.begin() + 1, want.end());
  EXPECT_TRUE(sink.WaitFor("/v1/traces", in_body)) << "missing:" << sink.Missing("/v1/traces", in_body);
}

TEST(OtlpExport, ConfiguredTracingHonoursTheSamplerAndProcessor) {
  OtlpHttpSink sink;
  auto         config = HttpObservability(sink);
  config.mutable_observability()->set_tracing_enabled(true);
  auto* tracing = config.mutable_observability()->mutable_tracing();

  // NEVER: nothing is exported, even after a flush.
  tracing->set_trace_hint(cfg::ObservabilityConfig_TracingConfig_TraceHint_TRACE_HINT_NEVER);
  tracing->set_processor(cfg::ObservabilityConfig_TracingConfig_TraceProcessorType_TRACE_PROCESSOR_SIMPLE);
  ASSERT_TRUE(obs::InitializeTracing(config));
  {
    obs::SpanScope s("pm.test.unsampled");
  }
  obs::ShutdownTracing();

  // ALWAYS through a tuned batch processor: exported.
  tracing->set_trace_hint(cfg::ObservabilityConfig_TracingConfig_TraceHint_TRACE_HINT_ALWAYS);
  tracing->set_processor(cfg::ObservabilityConfig_TracingConfig_TraceProcessorType_TRACE_PROCESSOR_BATCH);
  tracing->mutable_batch()->set_max_queue_size(64);
  tracing->mutable_batch()->set_max_export_batch_size(8);
  tracing->mutable_batch()->set_schedule_delay_ms(50);
  ASSERT_TRUE(obs::InitializeTracing(config));
  {
    obs::SpanScope s("pm.test.sampled");
  }
  EXPECT_TRUE(sink.WaitFor("/v1/traces", {"pm.test.sampled"})) << "the batch delay, not shutdown, should export it";
  obs::ShutdownTracing();
  EXPECT_EQ(sink.Bodies("/v1/traces").find("pm.test.unsampled"), std::string::npos) << "TRACE_HINT_NEVER exported a span";

  // Disabled: nothing is set up, and spans are inert.
  config.mutable_observability()->set_tracing_enabled(false);
  EXPECT_FALSE(obs::InitializeTracing(config));
}

TEST(OtlpExport, EveryInstrumentArrivesUnderTheNameTheDashboardsUse) {
  OtlpHttpSink sink;
  auto         config = HttpObservability(sink);
  config.mutable_observability()->set_metrics_enabled(true);
  auto* m = config.mutable_observability()->mutable_metrics();
  m->set_stream_metrics_enabled(true); // the one instrument that is off by default
  m->set_collection_interval_ms(200);
  m->set_export_timeout_ms(500); // not shorter than the interval: clamped, not fatal
  ASSERT_TRUE(obs::InitializeMetrics(config));

  // Instance() binds its instruments to the provider current at first use,
  // so it has to follow InitializeMetrics.
  auto& metrics = obs::Metrics::Instance();
  metrics.RequestStarted("CatalogService.ListPayloads");
  metrics.RecordRequest("CatalogService.ListPayloads", "OK", 0.0035);
  metrics.RequestStarted("CatalogService.Delete");
  metrics.RecordRequest("CatalogService.Delete", "NOT_FOUND", 0.001);
  metrics.RecordSpill("background", "ram", "disk_hot", 4096, 0.012);
  metrics.RecordSpillFailure("rpc", "resource_exhausted");
  metrics.RecordPromote("lease", "disk_cold", "ram", 4096, 0.02);
  metrics.RecordEvictionSkip("ram", "pinned");
  metrics.SetSpillQueueDepth(2);
  metrics.RecordLifecycle("committed", "ram");
  metrics.RecordStorageOrphan("disk_hot");
  metrics.RecordAllocationFailure("ram");
  metrics.SetTierOccupancyBytes("ram", 1 << 20);
  metrics.SetTierPayloadCount("ram", 3);
  metrics.SetTierCapacityBytes("ram", 8 << 20);
  metrics.SetShmBytes(64 << 20, 32 << 20);
  metrics.SetLeasesActive(4);
  metrics.RecordLeasesExpiredUnreleased(1);
  metrics.SetDbPoolConnections(2, 3);
  metrics.ObserveDbPoolWait(0.0001);
  metrics.RecordDbError("broken_connection");
  metrics.ObserveObjectRequest("write", true, 0.05);
  metrics.RecordStreamAppend("ns/frames-stream", 10, 9);
  metrics.SetStreamCommitted("ns/frames-stream", "pm-test-group", 4);
  metrics.RecordAuthRejection("expired");
  obs::RingMetrics ring;
  ring.slots_total     = 8;
  ring.slots_available = 5;
  ring.slots_reclaimed = 1;
  metrics.SetRingStats("frames", ring);

  const std::vector<std::string> names = {
      "payload.requests",
      "payload.request.duration",
      "rpc.server.active_requests",
      "payload.spill.bytes",
      "payload.spill.duration",
      "payload.spill.failures",
      "payload.spill.queue_depth",
      "payload.promote.bytes",
      "payload.promote.duration",
      "payload.eviction.skipped",
      "payload.lifecycle.transitions",
      "payload.storage.orphaned",
      "payload.allocation.failures",
      "payload.tier.occupancy_bytes",
      "payload.tier.payload_count",
      "payload.tier.capacity_bytes",
      "payload.shm.size",
      "payload.shm.free",
      "payload.lease.active",
      "payload.lease.expired_unreleased",
      "payload.db.pool.connections",
      "payload.db.pool.wait.duration",
      "payload.db.errors",
      "payload.object.request.duration",
      "payload.stream.entries_appended",
      "payload.stream.consumer_lag",
      "payload.auth.rejections",
      "payload.ring.slots_total",
      "payload.ring.slots_reclaimed",
      "process.cpu.time",
      "process.memory.usage",
      "process.unix.file_descriptor.count",
      // and the attributes that split them
      "rpc.grpc.status_code",
      "NOT_FOUND",
      "CatalogService.ListPayloads",
      "resource_exhausted",
      "pm-test-group",
      "frames",
      // and the resource: the environment's attribute wins, and the version
      // is the CMake project's rather than a constant
      "pm-test-env",
      PAYLOAD_MANAGER_TEST_PROJECT_VERSION,
  };
  EXPECT_TRUE(sink.WaitFor("/v1/metrics", names)) << "missing:" << sink.Missing("/v1/metrics", names);
  obs::ShutdownMetrics();

  config.mutable_observability()->set_metrics_enabled(false);
  EXPECT_FALSE(obs::InitializeMetrics(config));
}

// Last in the file: ObserveRpc touches Metrics::Instance(), which binds its
// instruments to whatever provider is current at first use, and the test
// above needs that to be its own.
TEST(OtlpExport, AnRpcSpanCarriesTheRpcConventions) {
  OtlpHttpSink    sink;
  obs::OtlpConfig otlp;
  otlp.endpoint  = sink.Url();
  otlp.transport = obs::OtlpTransport::kHttpProtobuf;
  ASSERT_TRUE(obs::InitializeTracing(otlp));
  EXPECT_THROW(payload::service::ObserveRpc("CatalogService.PmProbe", static_cast<const payload::manager::v1::PayloadID*>(nullptr),
                                            [] { throw payload::util::NotFound("pm-probe-missing"); }),
               payload::util::NotFound);
  obs::ShutdownTracing();
  const std::vector<std::string> want = {"CatalogService.PmProbe", "rpc.system",      "grpc", "rpc.service", "rpc.method", "PmProbe",
                                         "rpc.grpc.status_code",   "pm-probe-missing"};
  EXPECT_TRUE(sink.WaitFor("/v1/traces", want)) << "missing:" << sink.Missing("/v1/traces", want);
}
