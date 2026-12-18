// What the catalog says against what the stores hold: payloads whose RAM
// bytes did not survive a restart, second copies a crash left behind, a
// spill that fails after it has marked the record, and a delete that fails
// after it has invalidated the payload's leases.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

uint64_t BytesOn(Env& env, Tier tier) {
  const auto bytes = env.manager->GetTierBytes();
  const auto it    = bytes.find(static_cast<int>(tier));
  return it == bytes.end() ? 0 : it->second;
}

bool InCatalog(Env& env, const PayloadID& id) {
  auto tx  = env.inner->Begin();
  auto rec = env.inner->GetPayload(*tx, payload::util::FromProto(id));
  tx->Commit();
  return rec.has_value();
}

// ---------------------------------------------------------------------------
// Startup: RAM payloads whose bytes are gone
// ---------------------------------------------------------------------------

// A restarted container has a new /dev/shm, and with Postgres the catalog
// still lists every RAM payload as ACTIVE.
TEST(PayloadManagerReconcile, StartupRemovesRamPayloadsWhoseBytesAreGone) {
  Env        env;
  const auto lost      = env.Committed(100);
  const auto unwritten = env.manager->Allocate(50, TIER_RAM).payload_id(); // allocated, never committed
  const auto kept      = env.Committed(30);
  const auto on_disk   = env.Committed(20);
  env.manager->ExecuteSpill(on_disk, TIER_DISK_HOT, /*fsync=*/false);
  env.ram->Remove(lost);
  env.ram->Remove(unwritten);

  env.manager->HydrateCaches();

  EXPECT_FALSE(InCatalog(env, lost));
  EXPECT_FALSE(InCatalog(env, unwritten));
  EXPECT_TRUE(InCatalog(env, kept));
  EXPECT_TRUE(InCatalog(env, on_disk));

  // Not served, not counted, not a candidate.
  EXPECT_THROW((void)env.manager->ResolveSnapshot(lost), payload::util::NotFound);
  EXPECT_THROW((void)env.manager->AcquireReadLease(lost, TIER_UNSPECIFIED, 1'000), payload::util::NotFound);
  EXPECT_EQ(BytesOn(env, TIER_RAM), 30u) << "a lost payload must not count against the tier's capacity";
  EXPECT_EQ(BytesOn(env, TIER_DISK_HOT), 20u);
  for (const auto& id : env.cache->ListIds()) {
    EXPECT_NE(id.value(), lost.value()) << "a lost payload must not be an eviction candidate";
  }

  EXPECT_EQ(env.manager->ResolveSnapshot(kept).state(), PAYLOAD_STATE_ACTIVE);
  EXPECT_EQ(env.manager->ResolveSnapshot(on_disk).tier(), TIER_DISK_HOT);
}

// A tier this process has no store for says nothing about its payloads.
TEST(PayloadManagerReconcile, StartupKeepsPayloadsOnATierWithNoStore) {
  auto                              repo = std::make_shared<payload::db::memory::MemoryRepository>();
  payload::db::model::PayloadRecord r;
  r.id         = payload::util::GenerateUUID();
  r.tier       = TIER_RAM;
  r.state      = PAYLOAD_STATE_ACTIVE;
  r.size_bytes = 8;
  r.version    = 1;
  {
    auto tx = repo->Begin();
    ASSERT_TRUE(repo->InsertPayload(*tx, r));
    tx->Commit();
  }
  PayloadManager manager(/*storage=*/{}, std::make_shared<payload::lease::LeaseManager>(), repo);
  manager.HydrateCaches();

  auto tx = repo->Begin();
  EXPECT_TRUE(repo->GetPayload(*tx, r.id).has_value());
}

// The interrupted spill's half-written target is not something to bring a
// lost payload back from.
TEST(PayloadManagerReconcile, StartupRemovesALostPayloadsStrayCopyToo) {
  Env        env;
  const auto id = env.Committed(64);
  env.disk->Write(id, env.ram->Read(id), false);
  env.ram->Remove(id);

  env.manager->HydrateCaches();

  EXPECT_FALSE(InCatalog(env, id));
  EXPECT_FALSE(env.disk->Has(id));
  EXPECT_EQ(BytesOn(env, TIER_DISK_HOT), 0u);
}

// ---------------------------------------------------------------------------
// Startup: a second copy on another tier
// ---------------------------------------------------------------------------

// A crash between a move's commit and the removal of its source: the record
// names the target, and the source copy was left for good.
TEST(PayloadManagerReconcile, StartupRemovesTheSourceCopyAMoveLeftBehind) {
  Env        env;
  const auto id    = env.Committed(64);
  const auto bytes = env.ram->Read(id);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, /*fsync=*/false);
  env.ram->Write(id, bytes, false); // as if the source had never been removed
  ASSERT_TRUE(env.ram->Has(id));

  env.manager->HydrateCaches();

  EXPECT_FALSE(env.ram->Has(id)) << "the copy the record no longer names must go";
  EXPECT_TRUE(env.disk->Has(id));
  EXPECT_EQ(CatalogRecord(env, id).tier, TIER_DISK_HOT);
  EXPECT_EQ(env.manager->ResolveSnapshot(id).tier(), TIER_DISK_HOT);
}

// With the copy the record names missing, the other one is all there is.
TEST(PayloadManagerReconcile, StartupKeepsASecondCopyWhenTheRecordsOwnIsMissing) {
  Env        env;
  const auto id    = env.Committed(64);
  const auto bytes = env.ram->Read(id);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, /*fsync=*/false);
  env.ram->Write(id, bytes, false);
  env.disk->Remove(id);

  env.manager->HydrateCaches();

  EXPECT_TRUE(env.ram->Has(id)) << "the only remaining copy must not be removed";
  EXPECT_TRUE(InCatalog(env, id)) << "a durable-tier record is not removed on a missing file";
}

// ---------------------------------------------------------------------------
// ExecuteSpill: anything failing after phase 1 reverts the record
// ---------------------------------------------------------------------------

TEST(PayloadManagerReconcile, ASpillWhoseSourceBytesAreGoneLeavesTheRecordAsItWas) {
  Env        env;
  const auto id = env.Committed(64);
  env.ram->Remove(id); // the bytes are gone; the catalog does not know

  // The first thing after phase 1 asks the source store about the payload.
  // That used to be outside the revert: the record stayed SPILLING, and
  // eviction picked the same payload on every tick from then on.
  EXPECT_ANY_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, /*fsync=*/false));

  const auto rec = CatalogRecord(env, id);
  EXPECT_EQ(rec.state, PAYLOAD_STATE_ACTIVE) << "the record was left SPILLING";
  EXPECT_EQ(rec.tier, TIER_RAM);
  EXPECT_FALSE(env.disk->Has(id));
  EXPECT_EQ(BytesOn(env, TIER_DISK_HOT), 0u) << "the target's reservation must be released";
  EXPECT_EQ(env.manager->TrackedPayloadMutexCount(), 0u);
}

// ---------------------------------------------------------------------------
// Allocate: a location that cannot be described gives the bytes back
// ---------------------------------------------------------------------------

class UnsizedStore final : public payload::storage::StorageBackend {
 public:
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t n) override {
    return inner_.Allocate(id, n);
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return inner_.Read(id);
  }
  uint64_t Size(const PayloadID&) override {
    throw std::runtime_error("injected: size unavailable");
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& b, bool fsync) override {
    inner_.Write(id, b, fsync);
  }
  void Remove(const PayloadID& id) override {
    inner_.Remove(id);
    ++removes;
  }
  Tier TierType() const override {
    return TIER_RAM;
  }
  int removes = 0;

 private:
  MemStore inner_{TIER_RAM};
};

TEST(PayloadManagerReconcile, AllocateGivesTheBytesBackWhenTheLocationCannotBeDescribed) {
  auto                                      repo  = std::make_shared<payload::db::memory::MemoryRepository>();
  auto                                      store = std::make_shared<UnsizedStore>();
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_RAM] = store;
  PayloadManager manager(storage, std::make_shared<payload::lease::LeaseManager>(), repo);

  EXPECT_ANY_THROW(manager.Allocate(64, TIER_RAM));

  EXPECT_EQ(store->removes, 1) << "the store's allocation was leaked";
  auto tx = repo->Begin();
  EXPECT_TRUE(repo->ListPayloads(*tx).empty());
  const auto bytes = manager.GetTierBytes();
  const auto it    = bytes.find(static_cast<int>(TIER_RAM));
  EXPECT_TRUE(it == bytes.end() || it->second == 0u);
}

// ---------------------------------------------------------------------------
// Delete: a failed delete gives the readers their leases back
// ---------------------------------------------------------------------------

TEST(PayloadManagerReconcile, AFailedForceDeleteRestoresTheLeasesItInvalidated) {
  Env env;
  env.manager->SetForceDeleteLeaseWaitMs(0);
  const auto id    = env.Committed(64);
  const auto lease = env.manager->AcquireReadLease(id, TIER_UNSPECIFIED, 60'000);
  ASSERT_TRUE(env.leases->HasActiveLeases(id));

  env.repo->fail_delete = true;
  EXPECT_ANY_THROW(env.manager->Delete(id, /*force=*/true));

  EXPECT_TRUE(InCatalog(env, id));
  EXPECT_TRUE(env.leases->HasActiveLeases(id)) << "the payload survived, so its reader's lease must still hold";
  EXPECT_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, false), payload::util::LeaseConflict) << "and still keep the bytes where they are";

  env.repo->fail_delete = false;
  env.manager->ReleaseLease(lease.lease_id());
  EXPECT_NO_THROW(env.manager->Delete(id, /*force=*/true));
}

TEST(PayloadManagerReconcile, AFailedExpiryRestoresTheLeasesItInvalidated) {
  Env env;
  env.manager->SetForceDeleteLeaseWaitMs(0);
  const auto id = env.manager->Allocate(64, TIER_RAM, /*ttl_ms=*/1).payload_id();
  env.manager->Commit(id);
  const auto lease = env.manager->AcquireReadLease(id, TIER_UNSPECIFIED, 60'000);
  std::this_thread::sleep_for(10ms);

  env.repo->fail_delete = true;
  env.manager->ExpireStale(); // logs the failure and carries on

  EXPECT_TRUE(InCatalog(env, id));
  EXPECT_TRUE(env.leases->HasActiveLeases(id));

  env.repo->fail_delete = false;
  env.manager->ExpireStale();
  EXPECT_FALSE(InCatalog(env, id));
  env.manager->ReleaseLease(lease.lease_id());
}

// A delete of a payload that is not there has nobody to give a lease back to,
// and must not leave anything behind either.
TEST(PayloadManagerReconcile, DeletingAMissingPayloadIsStillNotFound) {
  Env        env;
  const auto id = payload::util::ToProto(payload::util::GenerateUUID());
  EXPECT_THROW(env.manager->Delete(id, /*force=*/true), payload::util::NotFound);
  EXPECT_EQ(env.manager->TrackedPayloadMutexCount(), 0u);
}

} // namespace
