// Promote: the target copy fails with its commit, unless the commit landed.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(PayloadManagerPromote, AFailedPromoteRemovesItsCopy) {
  Env        env;
  const auto id = env.Committed(64);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, false);
  ASSERT_FALSE(env.ram->Has(id));

  env.repo->fail_update = [](const payload::db::model::PayloadRecord& r) { return r.tier == TIER_RAM; };
  EXPECT_ANY_THROW(env.manager->Promote(id, TIER_RAM));
  env.repo->fail_update = nullptr;

  EXPECT_EQ(CatalogRecord(env, id).tier, TIER_DISK_HOT);
  EXPECT_FALSE(env.ram->Has(id)) << "the target copy was left behind";
  EXPECT_TRUE(env.disk->Has(id));
  EXPECT_EQ(env.manager->GetTierBytes()[TIER_RAM], 0u);
}

TEST(PayloadManagerPromote, APromoteWhoseCommitLandedSucceeds) {
  Env        env;
  const auto id = env.Committed(64);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, false);

  env.repo->throw_after_commit = 1;
  const auto d                 = env.manager->Promote(id, TIER_RAM);
  EXPECT_EQ(d.tier(), TIER_RAM);
  EXPECT_EQ(CatalogRecord(env, id).tier, TIER_RAM);
  EXPECT_TRUE(env.ram->Has(id));
  EXPECT_FALSE(env.disk->Has(id));
}

} // namespace
