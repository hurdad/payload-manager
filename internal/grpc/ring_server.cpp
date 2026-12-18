#include "internal/grpc/ring_server.hpp"

#include <chrono>
#include <string_view>
#include <utility>

#include "internal/grpc/grpc_error.hpp"
#include "internal/observability/spans.hpp"
#include "internal/util/error_class.hpp"

namespace payload::grpc {

namespace runtimev1 = payload::manager::runtime::v1;

namespace {

// Request count, duration and in-flight gauge, as every other RPC gets, but
// no span and no log line per call: ring RPCs run at capture rate (up to
// 1 kHz per ring), and a rejected lease after a slow consumer is routine.
// The handlers' own warnings cover what is not routine.
template <typename Fn>
::grpc::Status Observed(std::string_view route, Fn&& fn) {
  auto&      metrics    = payload::observability::Metrics::Instance();
  const auto started_at = std::chrono::steady_clock::now();
  const auto seconds    = [&] { return std::chrono::duration<double>(std::chrono::steady_clock::now() - started_at).count(); };
  metrics.RequestStarted(route);
  try {
    std::forward<Fn>(fn)();
    metrics.RecordRequest(route, payload::util::kOk.code_name, seconds());
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    metrics.RecordRequest(route, payload::util::Classify(e).code_name, seconds());
    return ToStatusLogged(route, e); // nothing below this logs the failure
  }
}

} // namespace

RingServer::RingServer(std::shared_ptr<payload::service::RingService> svc) : service_(std::move(svc)) {
}

::grpc::Status RingServer::AcquireRingSlot(::grpc::ServerContext*, const runtimev1::AcquireRingSlotRequest* req,
                                           runtimev1::AcquireRingSlotResponse* resp) {
  return Observed("RingService.AcquireRingSlot", [&] { *resp = service_->AcquireRingSlot(*req); });
}

::grpc::Status RingServer::CommitRingSlot(::grpc::ServerContext*, const runtimev1::CommitRingSlotRequest* req,
                                          runtimev1::CommitRingSlotResponse* resp) {
  return Observed("RingService.CommitRingSlot", [&] { *resp = service_->CommitRingSlot(*req); });
}

::grpc::Status RingServer::MapRing(::grpc::ServerContext*, const runtimev1::MapRingRequest* req, runtimev1::MapRingResponse* resp) {
  return Observed("RingService.MapRing", [&] { *resp = service_->MapRing(*req); });
}

::grpc::Status RingServer::LeaseRingSlot(::grpc::ServerContext*, const runtimev1::LeaseRingSlotRequest* req, runtimev1::LeaseRingSlotResponse* resp) {
  return Observed("RingService.LeaseRingSlot", [&] { *resp = service_->LeaseRingSlot(*req); });
}

::grpc::Status RingServer::ReleaseRingSlot(::grpc::ServerContext*, const runtimev1::ReleaseRingSlotRequest* req, google::protobuf::Empty*) {
  return Observed("RingService.ReleaseRingSlot", [&] { service_->ReleaseRingSlot(*req); });
}

} // namespace payload::grpc
