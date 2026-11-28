// The per-payload mutex map must hold only payloads some thread is using.
//
// It used to keep an entry for every id ever looked up, and only Delete and the
// VOID spill path removed one, so every lookup of an id that does not exist
// grew the process permanently. Any client could do that by sending random
// ids.

#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::core::PayloadManager;
using payload::manager::v1::PAYLOAD_STATE_ACTIVE;
using payload::manager::v1::PayloadID;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_RAM;

class MapStorage final : public payload::storage::StorageBackend {
 public:
  explicit MapStorage(payload::manager::v1::Tier tier) : tier_(tier) {
  }
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t size_bytes) override {
    auto buffer = std::shared_ptr<arrow::Buffer>(std::move(*arrow::AllocateBuffer(static_cast<int64_t>(size_bytes))));
    std::memset(buffer->mutable_data(), 0, static_cast<size_t>(size_bytes));
    buffers_[id.value()] = buffer;
    return buffer;
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return buffers_.at(id.value());
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool) override {
    buffers_[id.value()] = buffer;
  }
  void Remove(const PayloadID& id) override {
    buffers_.erase(id.value());
  }
  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

struct Fixture {
  std::shared_ptr<payload::lease::LeaseManager> leases = std::make_shared<payload::lease::LeaseManager>();
  std::unique_ptr<PayloadManager>               manager;

  Fixture() {
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]      = std::make_shared<MapStorage>(TIER_RAM);
    storage[TIER_DISK_HOT] = std::make_shared<MapStorage>(TIER_DISK_HOT);
    manager                = std::make_unique<PayloadManager>(std::move(storage), leases, std::make_shared<payload::db::memory::MemoryRepository>());
  }
};

PayloadID RandomId() {
  return payload::util::ToProto(payload::util::GenerateUUID());
}

TEST(PayloadMutexMap, LookupsOfUnknownIdsLeaveNoEntries) {
  Fixture f;
  ASSERT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);

  for (int i = 0; i < 50; ++i) {
    const auto id = RandomId();
    EXPECT_THROW(f.manager->ResolveSnapshot(id), std::exception);
    EXPECT_THROW(f.manager->Delete(id, /*force=*/false), std::exception);
    EXPECT_THROW(f.manager->Delete(id, /*force=*/true), std::exception);
    EXPECT_THROW(f.manager->Promote(id, TIER_DISK_HOT), std::exception);
    EXPECT_THROW(f.manager->ExecuteSpill(id, TIER_DISK_HOT, false), std::exception);
    EXPECT_THROW(f.manager->Pin(id, 0), std::exception);
    EXPECT_THROW(f.manager->AcquireReadLease(id, payload::manager::v1::TIER_UNSPECIFIED, 0), std::exception);
  }

  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u) << "lookups of ids that do not exist must not leave map entries behind";
}

TEST(PayloadMutexMap, LivePayloadsHoldNoEntryBetweenOperations) {
  Fixture    f;
  const auto desc = f.manager->Allocate(64, TIER_RAM);
  f.manager->Commit(desc.payload_id());

  (void)f.manager->ResolveSnapshot(desc.payload_id());
  f.manager->ExecuteSpill(desc.payload_id(), TIER_DISK_HOT, false);
  (void)f.manager->Promote(desc.payload_id(), TIER_RAM);
  auto lease = f.manager->AcquireReadLease(desc.payload_id(), payload::manager::v1::TIER_UNSPECIFIED, 0);
  f.manager->ReleaseLease(lease.lease_id());

  // An entry is needed only while an operation holds the mutex.
  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);

  f.manager->Delete(desc.payload_id(), /*force=*/false);
  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);
}

// Deleting payloads leaves no entries, and an id allocated afterwards works
// normally.
TEST(PayloadMutexMap, DeletedPayloadsLeaveNoEntries) {
  Fixture                f;
  std::vector<PayloadID> ids;
  for (int i = 0; i < 10; ++i) {
    ids.push_back(f.manager->Commit(f.manager->Allocate(64, TIER_RAM).payload_id()).payload_id());
  }
  for (const auto& id : ids) (void)f.manager->ResolveSnapshot(id);
  for (const auto& id : ids) f.manager->Delete(id, /*force=*/true);

  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);
  for (const auto& id : ids) {
    EXPECT_THROW((void)f.manager->ResolveSnapshot(id), std::runtime_error) << "a deleted payload must not resolve";
  }
  const auto fresh = f.manager->Commit(f.manager->Allocate(64, TIER_RAM).payload_id());
  EXPECT_EQ(f.manager->ResolveSnapshot(fresh.payload_id()).state(), PAYLOAD_STATE_ACTIVE);
}

// Many threads contending on one payload must still serialise on one mutex:
// dropping the entry when the last holder leaves must never let two threads
// hold different mutexes for the same id at once.
TEST(PayloadMutexMap, ContendedPayloadStaysMutuallyExclusive) {
  Fixture    f;
  const auto desc = f.manager->Allocate(64, TIER_RAM);
  f.manager->Commit(desc.payload_id());

  std::atomic<bool>        stop{false};
  std::atomic<int>         failures{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < 100 && !stop; ++i) {
        try {
          // Spill and promote take the exclusive lock and move bytes; if two
          // ran at once under different mutexes the repository would see a
          // version conflict or a missing buffer.
          if ((i + t) % 2 == 0) {
            f.manager->ExecuteSpill(desc.payload_id(), TIER_DISK_HOT, false);
          } else {
            (void)f.manager->Promote(desc.payload_id(), TIER_RAM);
          }
          (void)f.manager->ResolveSnapshot(desc.payload_id());
        } catch (const std::exception& e) {
          ++failures;
          stop = true;
          ADD_FAILURE() << "thread " << t << ": " << e.what();
        }
      }
    });
  }
  for (auto& th : threads) th.join();

  EXPECT_EQ(failures.load(), 0);
  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);
}

} // namespace
