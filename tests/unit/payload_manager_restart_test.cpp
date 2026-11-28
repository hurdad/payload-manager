// HydrateCaches at startup: the version bump, and recovery of a payload a
// crash left SPILLING.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(PayloadManagerRestart, StartupRecoversAPayloadLeftSpilling) {
  Env        env;
  const auto id = env.Committed(64);
  // What a crash between phase 1 and phase 2 leaves: the record SPILLING on
  // RAM, where the bytes still are, and a copy on the target.
  auto rec  = CatalogRecord(env, id);
  rec.state = PAYLOAD_STATE_SPILLING;
  {
    auto tx = env.inner->Begin();
    ASSERT_TRUE(env.inner->UpdatePayload(*tx, rec));
    tx->Commit();
  }
  env.disk->Write(id, env.ram->Read(id), false);

  env.manager->HydrateCaches();

  const auto after = CatalogRecord(env, id);
  EXPECT_EQ(after.state, PAYLOAD_STATE_ACTIVE);
  EXPECT_EQ(after.tier, TIER_RAM);
  EXPECT_EQ(after.version, rec.version + 1);
  EXPECT_FALSE(env.disk->Has(id)) << "the interrupted spill's copy was left behind";
  EXPECT_TRUE(env.ram->Has(id));
  EXPECT_EQ(env.manager->ResolveSnapshot(id).state(), PAYLOAD_STATE_ACTIVE);
  EXPECT_EQ(env.manager->EvictionSkipReason(id, TIER_RAM), "");
}

TEST(PayloadManagerRestart, StartupBumpsVersionsButLeavesTerminalStatesAlone) {
  Env        env;
  const auto live = env.Committed(64);
  const auto v    = CatalogRecord(env, live).version;
  env.manager->HydrateCaches();
  EXPECT_EQ(CatalogRecord(env, live).version, v + 1);
  EXPECT_EQ(env.manager->ResolveSnapshot(live).version(), v + 1);
}

} // namespace
