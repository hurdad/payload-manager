// ListExpiredPayloads returns a bounded batch, soonest expired first.

#include <gtest/gtest.h>

#include <cstdint>

#include "internal/db/memory/memory_repository.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace {

using namespace payload::manager::v1;

TEST(MemoryRepositoryExpiry, ExpiredPayloadsComeInBatchesSoonestFirst) {
  payload::db::memory::MemoryRepository repo;
  auto                                  tx = repo.Begin();
  for (uint64_t i = 0; i < 5; ++i) {
    payload::db::model::PayloadRecord r;
    r.id            = payload::util::GenerateUUID();
    r.tier          = TIER_RAM;
    r.state         = PAYLOAD_STATE_ACTIVE;
    r.version       = 1;
    r.expires_at_ms = 100 - i; // inserted latest-expiring first
    ASSERT_TRUE(repo.InsertPayload(*tx, r));
  }
  const auto batch = repo.ListExpiredPayloads(*tx, 1000, 2);
  ASSERT_EQ(batch.size(), 2u);
  EXPECT_EQ(batch[0].expires_at_ms, 96u);
  EXPECT_EQ(batch[1].expires_at_ms, 97u);
  EXPECT_EQ(repo.ListExpiredPayloads(*tx, 1000).size(), 5u);
  tx->Commit();
}

} // namespace
