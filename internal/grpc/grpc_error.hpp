#pragma once

#include <grpcpp/grpcpp.h>

#include <exception>
#include <string_view>

namespace payload::grpc {

// What a client is told for a failure that is the server's own; see ToStatus.
inline constexpr char kInternalErrorMessage[] = "internal error; see the payload-manager log for details";
inline constexpr char kUnavailableMessage[]   = "service temporarily unavailable; retry later";

// The status a handler returns for an exception from the service layer. The
// code comes from util::Classify. The message is the exception's text, except
// for INTERNAL and UNAVAILABLE, which get the fixed sentences above.
::grpc::Status ToStatus(const std::exception& e);

// ToStatus, for a handler whose failure nothing else logs (most go through
// service::ObserveRpc, which does): an INTERNAL or UNAVAILABLE failure's text
// is written to the log here, since the caller no longer receives it.
::grpc::Status ToStatusLogged(std::string_view route, const std::exception& e);

} // namespace payload::grpc
