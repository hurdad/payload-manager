#include "grpc_error.hpp"

#include "internal/util/error_class.hpp"

namespace payload::grpc {

// The exception-to-status table lives in util::Classify, which request
// metrics and logging read too, so a status code on the wire and the
// rpc.grpc.status_code label on its metric cannot disagree.
::grpc::Status ToStatus(const std::exception& e) {
  return {static_cast<::grpc::StatusCode>(payload::util::Classify(e).code), e.what()};
}

} // namespace payload::grpc
