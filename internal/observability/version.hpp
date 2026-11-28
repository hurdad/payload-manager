#pragma once

#include <string>

// Set by internal/CMakeLists.txt from the CMake project version and, when the
// tree is a git checkout, the short commit at configure time.
#ifndef PAYLOAD_MANAGER_VERSION
#define PAYLOAD_MANAGER_VERSION "0.0.0"
#endif
#ifndef PAYLOAD_MANAGER_GIT_SHA
#define PAYLOAD_MANAGER_GIT_SHA ""
#endif

namespace payload::observability {

// Instrumentation scope version for the meter and tracer: the release only.
inline constexpr const char* kInstrumentationVersion = PAYLOAD_MANAGER_VERSION;

// service.version: the release, plus "+<sha>" for a build from git, so
// telemetry from before and after a deploy can be told apart.
inline std::string ServiceVersion() {
  std::string       version = PAYLOAD_MANAGER_VERSION;
  const std::string sha     = PAYLOAD_MANAGER_GIT_SHA;
  if (!sha.empty()) version += "+" + sha;
  return version;
}

} // namespace payload::observability
