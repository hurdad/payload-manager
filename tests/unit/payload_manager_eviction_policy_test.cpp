/*
  Unit tests for no_evict and eviction_policy fields introduced in AllocatePayloadRequest.
*/

#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <stdexcept>
#include <thread>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/tiering/pressure_state.hpp"
#include "internal/tiering/tiering_policy.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/core/v1/policy.pb.h"

namespace {

using payload::core::PayloadManager;
using payload::lease::LeaseManager;
using payload::manager::core::v1::EVICTION_PRIORITY_HIGH;
using payload::manager::core::v1::EVICTION_PRIORITY_NEVER;
using payload::manager::core::v1::EVICTION_PRIORITY_UNSPECIFIED;
using payload::manager::core::v1::EvictionPolicy;
using payload::manager::v1::PayloadID;
using payload::manager::v1::PayloadMetadata;
using payload::manager::v1::Tier;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_GPU;
using payload::manager::v1::TIER_OBJECT;
using payload::manager::v1::TIER_RAM;
using payload::manager::v1::TIER_RAM_RING;
using payload::manager::v1::TIER_VOID;
using payload::metadata::MetadataCache;
using payload::tiering::PressureState;
using payload::tiering::TieringPolicy;

// ---------------------------------------------------------------------------
// Minimal in-process storage backend
// ---------------------------------------------------------------------------

class SimpleStorageBackend final : public payload::storage::StorageBackend {
 public:
  explicit SimpleStorageBackend(payload::manager::v1::Tier tier) : tier_(tier) {
  }

  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t size_bytes) override {
    auto result = arrow::AllocateBuffer(size_bytes);
    if (!result.ok()) throw std::runtime_error(result.status().ToString());
    std::shared_ptr<arrow::Buffer> buf(std::move(*result));
    if (size_bytes > 0) std::memset(buf->mutable_data(), 0, static_cast<size_t>(size_bytes));
    buffers_[id.value()] = buf;
    return buf;
  }

  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return buffers_.at(id.value());
  }

  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buf, bool) override {
    buffers_[id.value()] = buf;
  }

  void Remove(const PayloadID& id) override {
    buffers_.erase(id.value());
  }

  bool Has(const PayloadID& id) const {
    return buffers_.count(id.value()) > 0;
  }

  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

// ---------------------------------------------------------------------------
// Common test fixture
// ---------------------------------------------------------------------------

struct Fixture {
  std::shared_ptr<LeaseManager>                          lease_mgr = std::make_shared<LeaseManager>();
  std::shared_ptr<SimpleStorageBackend>                  ram       = std::make_shared<SimpleStorageBackend>(TIER_RAM);
  std::shared_ptr<SimpleStorageBackend>                  disk      = std::make_shared<SimpleStorageBackend>(TIER_DISK_HOT);
  std::shared_ptr<SimpleStorageBackend>                  object    = std::make_shared<SimpleStorageBackend>(TIER_OBJECT);
  std::shared_ptr<payload::db::memory::MemoryRepository> repo      = std::make_shared<payload::db::memory::MemoryRepository>();
  PayloadManager                                         manager{[&] {
                           payload::storage::StorageFactory::TierMap storage;
                           storage[TIER_RAM]      = ram;
                           storage[TIER_DISK_HOT] = disk;
                           storage[TIER_OBJECT]   = object;
                           return storage;
                         }(),
                         lease_mgr, repo};
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

PayloadID MakeID(const std::string& v) {
  PayloadID id;
  id.set_value(v);
  return id;
}

void PutCacheEntry(MetadataCache& cache, const std::string& v) {
  auto            id = MakeID(v);
  PayloadMetadata m;
  *m.mutable_id() = id;
  cache.Put(id, m);
}

void SetPressure(PressureState& s) {
  s.ram_limit = 0;
  s.gpu_limit = 0;
  s.ram_bytes.store(1);
  s.gpu_bytes.store(1);
}

} // namespace

// no_evict=true — TTL is ignored; payload survives ExpireStale.
TEST(PayloadManagerEvictionPolicy, NoEvictSuppressesTTL) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM, /*ttl_ms=*/1, /*no_evict=*/true).payload_id());
  EXPECT_TRUE(f.ram->Has(desc.payload_id()));

  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  f.manager.ExpireStale();

  // Must still exist despite TTL.
  EXPECT_TRUE(f.ram->Has(desc.payload_id()));
  const auto snap = f.manager.ResolveSnapshot(desc.payload_id());
  EXPECT_EQ(snap.payload_id().value(), desc.payload_id().value());
}

// no_evict=true marks payload as eviction-exempt immediately after Allocate.
TEST(PayloadManagerEvictionPolicy, NoEvictMarksEvictionExempt) {
  Fixture f;

  const auto desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/0, /*no_evict=*/true);
  EXPECT_TRUE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// Payload without no_evict is not eviction-exempt.
TEST(PayloadManagerEvictionPolicy, DefaultIsNotEvictionExempt) {
  Fixture f;

  const auto desc = f.manager.Allocate(64, TIER_RAM);
  EXPECT_FALSE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// eviction_policy.priority = NEVER marks payload as eviction-exempt.
TEST(PayloadManagerEvictionPolicy, EvictionPriorityNeverMarksExempt) {
  Fixture f;

  EvictionPolicy policy;
  policy.set_priority(EVICTION_PRIORITY_NEVER);

  const auto desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/0, /*no_evict=*/false, policy);
  EXPECT_TRUE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// eviction_policy.priority != NEVER does not mark as exempt.
TEST(PayloadManagerEvictionPolicy, EvictionPriorityHighIsNotExempt) {
  Fixture f;

  EvictionPolicy policy;
  policy.set_priority(EVICTION_PRIORITY_HIGH);

  const auto desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/0, /*no_evict=*/false, policy);
  EXPECT_FALSE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// eviction_policy.spill_target is returned by GetSpillTarget.
TEST(PayloadManagerEvictionPolicy, SpillTargetIsRespected) {
  Fixture f;

  EvictionPolicy policy;
  policy.set_spill_target(TIER_OBJECT);

  const auto desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/0, /*no_evict=*/false, policy);
  EXPECT_EQ(f.manager.GetSpillTarget(desc.payload_id()), TIER_OBJECT);
}

// Allocate refuses any tier without a store behind it. Each of these used to
// succeed with a fabricated RAM descriptor and the bogus tier in the catalog.
TEST(PayloadManagerEvictionPolicy, AllocateRefusesUnconfiguredTiers) {
  Fixture f;
  for (const Tier tier : {TIER_VOID, TIER_RAM_RING, TIER_GPU, static_cast<Tier>(99)}) {
    EXPECT_THROW(f.manager.Allocate(64, tier), payload::util::InvalidArgument) << "tier " << static_cast<int>(tier);
  }
  auto tx = f.repo->Begin();
  EXPECT_TRUE(f.repo->ListPayloads(*tx).empty()) << "a refused allocation must not reach the catalog";
}

TEST(PayloadManagerEvictionPolicy, AllocateRefusesUnconfiguredSpillTargetAndMinResidency) {
  Fixture        f;
  EvictionPolicy spill;
  spill.set_spill_target(TIER_GPU);
  EXPECT_THROW(f.manager.Allocate(64, TIER_RAM, 0, false, spill), payload::util::InvalidArgument);

  EvictionPolicy residency;
  residency.set_min_residency_tier(static_cast<Tier>(99));
  EXPECT_THROW(f.manager.Allocate(64, TIER_RAM, 0, false, residency), payload::util::InvalidArgument);

  // VOID is a legal spill target even with no store: it means "drop".
  EvictionPolicy drop;
  drop.set_spill_target(TIER_VOID);
  EXPECT_NO_THROW(f.manager.Allocate(64, TIER_RAM, 0, false, drop));
}

// Default spill target (no policy set) falls back to TIER_DISK_HOT.
TEST(PayloadManagerEvictionPolicy, DefaultSpillTargetIsDisk) {
  Fixture f;

  const auto desc = f.manager.Allocate(64, TIER_RAM);
  EXPECT_EQ(f.manager.GetSpillTarget(desc.payload_id()), TIER_DISK_HOT);
}

// Deleting a no_evict payload clears its eviction-exempt status.
TEST(PayloadManagerEvictionPolicy, DeleteClearsEvictionExempt) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(64, TIER_RAM, 0, /*no_evict=*/true).payload_id());
  EXPECT_TRUE(f.manager.IsEvictionExempt(desc.payload_id()));

  f.manager.Delete(desc.payload_id(), /*force=*/true);
  EXPECT_FALSE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// eviction_policy fields round-trip through the memory repository.
TEST(PayloadManagerEvictionPolicy, EvictionFieldsRoundTripThroughRepository) {
  auto repo = std::make_shared<payload::db::memory::MemoryRepository>();

  const auto record_id = payload::util::GenerateUUID();

  payload::db::model::PayloadRecord r;
  r.id                = record_id;
  r.tier              = TIER_RAM;
  r.state             = payload::manager::v1::PAYLOAD_STATE_ALLOCATED;
  r.size_bytes        = 64;
  r.version           = 1;
  r.no_evict          = true;
  r.eviction_priority = static_cast<int>(EVICTION_PRIORITY_NEVER);
  r.spill_target      = static_cast<int>(TIER_OBJECT);

  {
    auto tx = repo->Begin();
    repo->InsertPayload(*tx, r);
    tx->Commit();
  }

  auto tx     = repo->Begin();
  auto loaded = repo->GetPayload(*tx, record_id);
  tx->Commit();

  ASSERT_TRUE(loaded.has_value());
  EXPECT_EQ(loaded->no_evict, true);
  EXPECT_EQ(loaded->eviction_priority, static_cast<int>(EVICTION_PRIORITY_NEVER));
  EXPECT_EQ(loaded->spill_target, static_cast<int>(TIER_OBJECT));
}

// HydrateCaches restores eviction-exempt status from the repository.
TEST(PayloadManagerEvictionPolicy, HydrateCachesRestoresEvictionExempt) {
  Fixture f;

  // Allocate with no_evict — creates entry in repo + in-memory set.
  const auto desc = f.manager.Allocate(64, TIER_RAM, 0, /*no_evict=*/true);
  EXPECT_TRUE(f.manager.IsEvictionExempt(desc.payload_id()));

  // Hydrate from the repo — must remain exempt.
  f.manager.HydrateCaches();
  EXPECT_TRUE(f.manager.IsEvictionExempt(desc.payload_id()));
}

// TieringPolicy with a filter skips eviction-exempt payloads.
TEST(PayloadManagerEvictionPolicy, TieringPolicySkipsExemptPayloads) {
  auto cache = std::make_shared<MetadataCache>();

  PutCacheEntry(*cache, "exempt-a");
  PutCacheEntry(*cache, "exempt-b");

  // Both IDs are exempt; policy must return no victim.
  auto is_evictable = [](const PayloadID& id) -> bool { return id.value() != "exempt-a" && id.value() != "exempt-b"; };

  auto          policy = TieringPolicy(cache, is_evictable);
  PressureState state;
  SetPressure(state);
  const auto victim = policy.ChooseRamEviction(state);

  EXPECT_FALSE(victim.has_value());
}

// TieringPolicy selects the LRU non-exempt ID when exempt ones are present.
TEST(PayloadManagerEvictionPolicy, TieringPolicySelectsNonExemptLRUVictim) {
  auto cache = std::make_shared<MetadataCache>();

  PutCacheEntry(*cache, "oldest"); // LRU
  PutCacheEntry(*cache, "exempt"); // should be skipped
  PutCacheEntry(*cache, "newest"); // most recently used

  // Touch newest to move it to MRU position.
  (void)cache->Get(MakeID("newest"));

  // Mark "exempt" as not evictable.
  auto is_evictable = [](const PayloadID& id) -> bool { return id.value() != "exempt"; };

  auto          policy = TieringPolicy(cache, is_evictable);
  PressureState state;
  SetPressure(state);
  const auto victim = policy.ChooseRamEviction(state);

  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), "oldest");
}

// TieringPolicy with no filter still works (backward compatibility).
TEST(PayloadManagerEvictionPolicy, TieringPolicyNoFilterStillWorks) {
  auto cache = std::make_shared<MetadataCache>();
  PutCacheEntry(*cache, "only");

  auto          policy = TieringPolicy(cache);
  PressureState state;
  SetPressure(state);
  const auto victim = policy.ChooseRamEviction(state);

  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), "only");
}
