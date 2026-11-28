// Logging after ShutdownLogging is a no-op, not a crash.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "config/config.pb.h"
#include "internal/observability/logging.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(LoggingShutdown, LoggingAfterShutdownIsANoOp) {
  payload::runtime::config::RuntimeConfig cfg;
  payload::observability::InitializeLogging(cfg);
  payload::observability::ShutdownLogging();
  payload::observability::LogWarn("a tiering-loop warning after shutdown"); // used to dereference null
  SUCCEED();
}

} // namespace
