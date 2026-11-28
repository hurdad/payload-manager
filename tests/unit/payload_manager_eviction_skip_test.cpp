// Why eviction skips a payload, and that a skipped one does not block the tier.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "internal/tiering/pressure_state.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(PayloadManagerEvictionSkip, EvictionSkipReasons) {
  Env        env;
  const auto plain = env.Committed();
  EXPECT_EQ(env.manager->EvictionSkipReason(plain, TIER_RAM), "");
  EXPECT_EQ(env.manager->EvictionSkipReason(plain, TIER_DISK_HOT), "wrong_tier");

  const auto uncommitted = env.manager->Allocate(64, TIER_RAM).payload_id();
  EXPECT_EQ(env.manager->EvictionSkipReason(uncommitted, TIER_RAM), "busy");

  const auto pinned = env.Committed();
  env.manager->Pin(pinned, 0);
  EXPECT_EQ(env.manager->EvictionSkipReason(pinned, TIER_RAM), "pinned");

  const auto leased = env.Committed();
  const auto lease  = env.manager->AcquireReadLease(leased, TIER_UNSPECIFIED, 60'000);
  EXPECT_EQ(env.manager->EvictionSkipReason(leased, TIER_RAM), "leased");
  env.manager->ReleaseLease(lease.lease_id());
  EXPECT_EQ(env.manager->EvictionSkipReason(leased, TIER_RAM), "");

  payload::manager::core::v1::EvictionPolicy stay_in_ram;
  stay_in_ram.set_min_residency_tier(TIER_RAM);
  const auto resident = env.Committed(64, stay_in_ram);
  EXPECT_EQ(env.manager->EvictionSkipReason(resident, TIER_RAM), "policy");

  const auto exempt = env.manager->Allocate(64, TIER_RAM, 0, /*no_evict=*/true).payload_id();
  env.manager->Commit(exempt);
  EXPECT_EQ(env.manager->EvictionSkipReason(exempt, TIER_RAM), "exempt");
}

TEST(PayloadManagerEvictionSkip, APinnedLruHeadNoLongerBlocksTheRestOfTheTier) {
  Env        env;
  const auto head = env.Committed(); // least recently used
  const auto next = env.Committed();
  env.manager->Pin(head, 0);
  const auto victim = env.cache->GetLeastRecentlyUsedId([&](const PayloadID& id) { return env.manager->EvictionSkipReason(id, TIER_RAM).empty(); });
  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), next.value());
}

} // namespace
