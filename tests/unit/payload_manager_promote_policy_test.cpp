// Promote is held to the same rules as Allocate and ExecuteSpill, and Commit
// cannot resurrect a payload a concurrent Delete removed.
//
// Promote used to skip all of them: it moved uncommitted payloads (copying
// partial bytes and marking them ACTIVE), ignored the target tier's hard cap,
// and, since it also accepts a slower target, demoted past pins,
// require_durable and min_residency_tier. Commit took no per-payload lock, so
// a Delete landing between its database write and its cache update was undone
// by the cache write.

#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/tiering/pressure_state.hpp"
#include "internal/util/errors.hpp"

namespace {

using payload::core::PayloadManager;
using payload::manager::core::v1::EvictionPolicy;
using payload::manager::v1::PayloadID;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_OBJECT;
using payload::manager::v1::TIER_RAM;

class MapStorage final : public payload::storage::StorageBackend {
 public:
  explicit MapStorage(payload::manager::v1::Tier tier) : tier_(tier) {
  }
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t size_bytes) override {
    auto buffer = std::shared_ptr<arrow::Buffer>(std::move(*arrow::AllocateBuffer(static_cast<int64_t>(size_bytes))));
    std::memset(buffer->mutable_data(), 0, static_cast<size_t>(size_bytes));
    std::lock_guard lock(mutex_);
    buffers_[id.value()] = buffer;
    return buffer;
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    std::lock_guard lock(mutex_);
    return buffers_.at(id.value());
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool) override {
    std::lock_guard lock(mutex_);
    buffers_[id.value()] = buffer;
  }
  void Remove(const PayloadID& id) override {
    std::lock_guard lock(mutex_);
    buffers_.erase(id.value());
  }
  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::mutex                                                      mutex_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

struct Fixture {
  std::shared_ptr<payload::lease::LeaseManager> leases = std::make_shared<payload::lease::LeaseManager>();
  std::unique_ptr<PayloadManager>               manager;

  Fixture() {
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]      = std::make_shared<MapStorage>(TIER_RAM);
    storage[TIER_DISK_HOT] = std::make_shared<MapStorage>(TIER_DISK_HOT);
    storage[TIER_OBJECT]   = std::make_shared<MapStorage>(TIER_OBJECT);
    manager                = std::make_unique<PayloadManager>(std::move(storage), leases, std::make_shared<payload::db::memory::MemoryRepository>());
  }

  PayloadID Committed(payload::manager::v1::Tier tier, uint64_t bytes = 64, const EvictionPolicy& policy = {}) {
    const auto desc = manager->Allocate(bytes, tier, /*ttl_ms=*/0, /*no_evict=*/false, policy);
    manager->Commit(desc.payload_id());
    return desc.payload_id();
  }

  payload::manager::v1::Tier TierOf(const PayloadID& id) {
    return manager->ResolveSnapshot(id).tier();
  }
};

std::shared_ptr<payload::tiering::PressureState> CapRam(uint64_t ram_limit) {
  auto           state   = std::make_shared<payload::tiering::PressureState>();
  constexpr auto kNoCap  = std::numeric_limits<uint64_t>::max();
  state->ram_limit       = ram_limit;
  state->gpu_limit       = kNoCap;
  state->disk_hot_limit  = kNoCap;
  state->disk_cold_limit = kNoCap;
  return state;
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

TEST(PromotePolicy, RefusesAnUncommittedPayload) {
  Fixture    f;
  const auto desc = f.manager->Allocate(64, TIER_RAM);

  EXPECT_THROW(f.manager->Promote(desc.payload_id(), TIER_DISK_HOT), payload::util::InvalidState);

  // Refused, not half-done: still uncommitted, still in RAM, and committable.
  const auto after = f.manager->ResolveSnapshot(desc.payload_id());
  EXPECT_EQ(after.tier(), TIER_RAM);
  EXPECT_EQ(after.state(), payload::manager::v1::PAYLOAD_STATE_ALLOCATED);
  EXPECT_NO_THROW(f.manager->Commit(desc.payload_id()));
}

// ---------------------------------------------------------------------------
// Admission control on the target tier
// ---------------------------------------------------------------------------

TEST(PromotePolicy, RefusesToOverfillTheTargetTier) {
  Fixture f;
  f.manager->SetPressureState(CapRam(100));

  const auto resident = f.Committed(TIER_RAM, 60);
  const auto on_disk  = f.Committed(TIER_DISK_HOT, 60);

  // 60 + 60 > 100: the move must be refused before any bytes are copied.
  EXPECT_THROW(f.manager->Promote(on_disk, TIER_RAM), payload::util::ResourceExhausted);
  EXPECT_EQ(f.TierOf(on_disk), TIER_DISK_HOT);
  EXPECT_EQ(f.manager->GetTierBytes()[TIER_RAM], 60u) << "a refused promote must not leak reserved bytes";

  // Once there is room, the same promote succeeds and is accounted once.
  f.manager->Delete(resident, /*force=*/false);
  EXPECT_EQ(f.manager->Promote(on_disk, TIER_RAM).tier(), TIER_RAM);
  auto bytes = f.manager->GetTierBytes();
  EXPECT_EQ(bytes[TIER_RAM], 60u);
  EXPECT_EQ(bytes[TIER_DISK_HOT], 0u);
}

TEST(PromotePolicy, PromoteToTheSameTierNeedsNoRoom) {
  Fixture f;
  f.manager->SetPressureState(CapRam(64));
  const auto id = f.Committed(TIER_RAM, 64); // RAM is now exactly full

  EXPECT_NO_THROW(f.manager->Promote(id, TIER_RAM));
  EXPECT_EQ(f.manager->GetTierBytes()[TIER_RAM], 64u);
}

// ---------------------------------------------------------------------------
// Demotion through Promote obeys the eviction policy, as ExecuteSpill does
// ---------------------------------------------------------------------------

TEST(PromotePolicy, DemotionRespectsAPin) {
  Fixture    f;
  const auto id = f.Committed(TIER_RAM);
  f.manager->Pin(id, 0);

  EXPECT_THROW(f.manager->Promote(id, TIER_DISK_HOT), payload::util::LeaseConflict);
  EXPECT_EQ(f.TierOf(id), TIER_RAM);

  f.manager->Unpin(id);
  EXPECT_EQ(f.manager->Promote(id, TIER_DISK_HOT).tier(), TIER_DISK_HOT);
}

TEST(PromotePolicy, APinDoesNotBlockMovingUp) {
  // Pins protect residency in a fast tier; moving a pinned payload faster is
  // what a pin is for, not against it.
  Fixture    f;
  const auto id = f.Committed(TIER_DISK_HOT);
  f.manager->Pin(id, 0);
  EXPECT_EQ(f.manager->Promote(id, TIER_RAM).tier(), TIER_RAM);
}

TEST(PromotePolicy, DemotionRespectsRequireDurable) {
  // The check refuses a demotion to a volatile tier. Below RAM every tier is
  // durable, so the only refusal is GPU -> RAM, which needs a device; this
  // pins the other half, that the check does not block a durable target.
  Fixture        f;
  EvictionPolicy policy;
  policy.set_require_durable(true);
  const auto id = f.Committed(TIER_DISK_HOT, 64, policy);
  EXPECT_EQ(f.manager->Promote(id, TIER_OBJECT).tier(), TIER_OBJECT);
}

TEST(PromotePolicy, DemotionRespectsMinResidencyTier) {
  Fixture        f;
  EvictionPolicy policy;
  policy.set_min_residency_tier(TIER_DISK_HOT);
  const auto id = f.Committed(TIER_RAM, 64, policy);

  // Down to the floor is allowed; below it is not.
  EXPECT_EQ(f.manager->Promote(id, TIER_DISK_HOT).tier(), TIER_DISK_HOT);
  EXPECT_THROW(f.manager->Promote(id, TIER_OBJECT), payload::util::InvalidState);
  EXPECT_EQ(f.TierOf(id), TIER_DISK_HOT);
}

// ---------------------------------------------------------------------------
// Commit vs Delete
// ---------------------------------------------------------------------------

TEST(CommitDeleteRace, ADeletedPayloadStaysDeleted) {
  // Commit and Delete race on each of many payloads. Whichever wins, a payload
  // Delete removed must never be resolvable afterwards: before Commit took the
  // per-payload lock, its cache write could land after Delete's cache erase.
  Fixture       f;
  constexpr int kPayloads = 300;

  std::vector<PayloadID> ids;
  for (int i = 0; i < kPayloads; ++i) ids.push_back(f.manager->Allocate(64, TIER_RAM).payload_id());

  std::vector<char> deleted(kPayloads, 0);
  std::atomic<int>  next{0};
  std::thread       committer([&] {
    for (int i = 0; i < kPayloads; ++i) {
      try {
        f.manager->Commit(ids[i]);
      } catch (const std::exception&) {
        // NotFound when Delete won; that is a legitimate outcome.
      }
      next = i + 1;
    }
  });
  std::thread       deleter([&] {
    for (int i = 0; i < kPayloads; ++i) {
      while (next.load() < i) std::this_thread::yield(); // stay close behind
      try {
        f.manager->Delete(ids[i], /*force=*/true);
        deleted[i] = 1;
      } catch (const std::exception&) {
      }
    }
  });
  committer.join();
  deleter.join();

  int resurrected = 0;
  for (int i = 0; i < kPayloads; ++i) {
    if (!deleted[i]) continue;
    try {
      (void)f.manager->ResolveSnapshot(ids[i]);
      ++resurrected;
    } catch (const payload::util::NotFound&) {
    }
  }
  EXPECT_EQ(resurrected, 0) << "payloads Delete removed were still resolvable";
}

} // namespace
