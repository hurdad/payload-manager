#include "grpc_error.hpp"

#include "internal/observability/logging.hpp"
#include "internal/util/error_class.hpp"

namespace payload::grpc {

// The exception-to-status table lives in util::Classify, which request
// metrics and logging read too, so a status code on the wire and the
// rpc.grpc.status_code label on its metric cannot disagree.
//
// A caller's own mistake (NOT_FOUND, INVALID_ARGUMENT, a lost lease race) and
// a full tier (RESOURCE_EXHAUSTED) go back with their text: the caller needs
// it to act. INTERNAL and UNAVAILABLE do not. Their text is whatever the
// failing layer said -- a libpq message naming the database host and user, a
// statement, a shm segment name, a path on the server -- which is of no use
// to a client and of some use to someone mapping the deployment. The caller
// gets a fixed sentence; the detail is in the server's log, on the "RPC
// failed" line the service layer writes for the same exception.
::grpc::Status ToStatus(const std::exception& e) {
  const auto code = static_cast<::grpc::StatusCode>(payload::util::Classify(e).code);
  switch (code) {
    case ::grpc::StatusCode::INTERNAL:
      return {code, kInternalErrorMessage};
    case ::grpc::StatusCode::UNAVAILABLE:
      return {code, kUnavailableMessage};
    default:
      return {code, e.what()};
  }
}

::grpc::Status ToStatusLogged(std::string_view route, const std::exception& e) {
  const auto classified = payload::util::Classify(e);
  if (classified.code == ::grpc::StatusCode::INTERNAL || classified.code == ::grpc::StatusCode::UNAVAILABLE) {
    PAYLOAD_LOG_ERROR("RPC failed", {payload::observability::StringField("route", route), payload::observability::StringField("error", e.what()),
                                     payload::observability::StringField("grpc_code", classified.code_name)});
  }
  return ToStatus(e);
}

} // namespace payload::grpc
