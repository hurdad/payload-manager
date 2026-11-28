// Payloads refused a transition their state does not allow.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(PayloadManagerStateGuard, SpillOfAnUncommittedPayloadIsRefused) {
  Env        env;
  const auto d = env.manager->Allocate(64, TIER_RAM);
  EXPECT_THROW(env.manager->ExecuteSpill(d.payload_id(), TIER_DISK_HOT, false), payload::util::InvalidState);
  const auto now = env.manager->ResolveSnapshot(d.payload_id());
  EXPECT_EQ(now.tier(), TIER_RAM);
  EXPECT_EQ(now.state(), PAYLOAD_STATE_ALLOCATED);
  EXPECT_TRUE(env.ram->Has(d.payload_id()));
  EXPECT_FALSE(env.disk->Has(d.payload_id()));
}

TEST(PayloadManagerStateGuard, CommitOfAnObjectPayloadIsRefused) {
  auto                                      repo = std::make_shared<payload::db::memory::MemoryRepository>();
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_OBJECT] = std::make_shared<MemStore>(TIER_OBJECT);
  PayloadManager manager(storage, std::make_shared<payload::lease::LeaseManager>(), repo);
  const auto     d = manager.Allocate(64, TIER_OBJECT);
  EXPECT_THROW(manager.Commit(d.payload_id()), payload::util::InvalidState);
  EXPECT_EQ(manager.ResolveSnapshot(d.payload_id()).state(), PAYLOAD_STATE_ALLOCATED);
}

} // namespace
