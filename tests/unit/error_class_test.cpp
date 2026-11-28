// util::Classify is the one table that turns a service exception into a gRPC
// status, a metric label and a log level. These pin each row, and check that
// the wire status grpc::ToStatus sends agrees with it.

#include "internal/util/error_class.hpp"

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <stdexcept>

#include "internal/grpc/grpc_error.hpp"

namespace {

using payload::util::Classify;

template <typename E>
void ExpectRow(::grpc::StatusCode code, std::string_view name, std::string_view reason, bool server_fault) {
  const E    e("boom");
  const auto c = Classify(e);
  EXPECT_EQ(c.code, static_cast<int>(code)) << name;
  EXPECT_EQ(c.code_name, name);
  EXPECT_EQ(c.reason, reason);
  EXPECT_EQ(c.server_fault, server_fault) << name;
  const auto status = payload::grpc::ToStatus(e);
  EXPECT_EQ(status.error_code(), code) << name;
  EXPECT_EQ(status.error_message(), "boom");
}

TEST(ErrorClass, EveryServiceErrorHasItsRow) {
  using namespace payload::util;
  ExpectRow<NotFound>(::grpc::StatusCode::NOT_FOUND, "NOT_FOUND", "not_found", false);
  ExpectRow<AlreadyExists>(::grpc::StatusCode::ALREADY_EXISTS, "ALREADY_EXISTS", "already_exists", false);
  ExpectRow<InvalidState>(::grpc::StatusCode::FAILED_PRECONDITION, "FAILED_PRECONDITION", "invalid_state", false);
  ExpectRow<LeaseConflict>(::grpc::StatusCode::ABORTED, "ABORTED", "lease_conflict", false);
  ExpectRow<ResourceExhausted>(::grpc::StatusCode::RESOURCE_EXHAUSTED, "RESOURCE_EXHAUSTED", "resource_exhausted", true);
  ExpectRow<InvalidArgument>(::grpc::StatusCode::INVALID_ARGUMENT, "INVALID_ARGUMENT", "invalid_argument", false);
  ExpectRow<Unavailable>(::grpc::StatusCode::UNAVAILABLE, "UNAVAILABLE", "unavailable", true);
}

TEST(ErrorClass, AnythingElseIsInternal) {
  ExpectRow<std::runtime_error>(::grpc::StatusCode::INTERNAL, "INTERNAL", "internal", true);
  ExpectRow<std::logic_error>(::grpc::StatusCode::INTERNAL, "INTERNAL", "internal", true);
}

} // namespace
