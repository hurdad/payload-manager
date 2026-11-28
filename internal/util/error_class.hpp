#pragma once

#include <exception>
#include <string_view>

#include "internal/util/errors.hpp"

namespace payload::util {

// What an exception from the service layer means, in the terms telemetry and
// logging need. Kept beside errors.hpp so every place that classifies a
// failure (the gRPC status mapping, request metrics, spill failure reasons,
// log levels) reads the same table. grpc_error.cpp builds its Status from
// `code`; a unit test holds the two to the same answers.
struct ErrorClass {
  int              code;         // gRPC status code number
  std::string_view code_name;    // its canonical name, e.g. "NOT_FOUND"
  std::string_view reason;       // a short label, e.g. "not_found"
  bool             server_fault; // the service's problem rather than the caller's
};

inline ErrorClass Classify(const std::exception& e) {
  if (dynamic_cast<const NotFound*>(&e)) return {5, "NOT_FOUND", "not_found", false};
  if (dynamic_cast<const AlreadyExists*>(&e)) return {6, "ALREADY_EXISTS", "already_exists", false};
  if (dynamic_cast<const InvalidState*>(&e)) return {9, "FAILED_PRECONDITION", "invalid_state", false};
  if (dynamic_cast<const LeaseConflict*>(&e)) return {10, "ABORTED", "lease_conflict", false};
  if (dynamic_cast<const ResourceExhausted*>(&e)) return {8, "RESOURCE_EXHAUSTED", "resource_exhausted", true};
  if (dynamic_cast<const InvalidArgument*>(&e)) return {3, "INVALID_ARGUMENT", "invalid_argument", false};
  if (dynamic_cast<const Unavailable*>(&e)) return {14, "UNAVAILABLE", "unavailable", true};
  return {13, "INTERNAL", "internal", true};
}

inline constexpr ErrorClass kOk{0, "OK", "ok", false};

} // namespace payload::util
