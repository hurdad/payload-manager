// Leases that expire without being released are swept.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "internal/lease/lease_manager.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(LeaseExpirySweep, ExpiredUnreleasedLeasesAreSwept) {
  payload::lease::LeaseManager leases(20'000, 120'000);
  PayloadID                    id;
  id.set_value(std::string(16, 'b'));
  PayloadDescriptor desc;
  (void)leases.Acquire(id, desc, 1);
  (void)leases.Acquire(id, desc, 60'000);
  leases.InvalidateAll(id);
  std::this_thread::sleep_for(20ms);
  const auto swept = leases.SweepExpired();
  EXPECT_EQ(swept.expired, 1u);
  EXPECT_EQ(swept.remaining, 1u);
}

} // namespace
