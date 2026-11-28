// ExecuteSpill: target accounting, direction, a full target, and a commit
// that fails (or is reported failed after it landed) between the copy and
// the source's removal.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "internal/tiering/pressure_state.hpp"
#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(PayloadManagerSpill, TargetFullIsASkipAndSpillRespectsTheCap) {
  Env  env;
  auto pressure            = std::make_shared<payload::tiering::PressureState>();
  pressure->ram_limit      = 1 << 20;
  pressure->disk_hot_limit = 100;
  env.manager->SetPressureState(pressure);
  const auto big = env.Committed(128);
  EXPECT_EQ(env.manager->EvictionSkipReason(big, TIER_RAM), "target_full");
  // The spill itself is refused, and nothing changes.
  EXPECT_THROW(env.manager->ExecuteSpill(big, TIER_DISK_HOT, false), payload::util::ResourceExhausted);
  EXPECT_EQ(env.manager->ResolveSnapshot(big).tier(), TIER_RAM);
  EXPECT_FALSE(env.disk->Has(big));
  EXPECT_EQ(env.manager->GetTierBytes()[static_cast<int>(TIER_DISK_HOT)], 0u);
}

TEST(PayloadManagerSpill, SpillCountsTargetBytesOnce) {
  Env        env;
  const auto id = env.Committed(64);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, false);
  auto bytes = env.manager->GetTierBytes();
  EXPECT_EQ(bytes[static_cast<int>(TIER_RAM)], 0u);
  EXPECT_EQ(bytes[static_cast<int>(TIER_DISK_HOT)], 64u);
}

TEST(PayloadManagerSpill, FailedSpillCommitRevertsAndRemovesTheTargetCopy) {
  Env        env;
  const auto id         = env.Committed(64);
  env.repo->fail_update = [](const payload::db::model::PayloadRecord& r) { return r.tier == TIER_DISK_HOT; };
  EXPECT_ANY_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, false));
  env.repo->fail_update = nullptr;

  const auto now = env.manager->ResolveSnapshot(id);
  EXPECT_EQ(now.tier(), TIER_RAM);
  EXPECT_EQ(now.state(), PAYLOAD_STATE_ACTIVE);
  EXPECT_TRUE(env.ram->Has(id));
  EXPECT_FALSE(env.disk->Has(id));
  EXPECT_EQ(env.manager->GetTierBytes()[static_cast<int>(TIER_DISK_HOT)], 0u);
  // And it can be spilled once the database is back.
  EXPECT_NO_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, false));
  EXPECT_EQ(env.manager->ResolveSnapshot(id).tier(), TIER_DISK_HOT);
}

} // namespace
