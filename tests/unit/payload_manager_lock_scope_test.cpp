// Slow work on one payload must not stall operations on any other.
//
// Promote, Prefetch, Pin, AcquireReadLease and Delete all used to hold one
// global mutex. A promotion held it across the whole tier copy, and a force
// delete held it for up to 5 s while waiting for lease holders, so either one
// stalled every lease, promote, pin and delete in the process. They are now
// serialised per payload.
//
// Each check runs the other operation on a thread and waits a bounded time for
// it, so a regression fails here instead of hanging the suite.

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/errors.hpp"

namespace {

using namespace std::chrono_literals;
using payload::core::PayloadManager;
using payload::manager::v1::PayloadID;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_RAM;
using payload::manager::v1::TIER_UNSPECIFIED;

// Writes into this backend block until Open() is called, simulating a large
// copy into a slow tier.
class GatedStorage final : public payload::storage::StorageBackend {
 public:
  GatedStorage(payload::manager::v1::Tier tier, bool gated) : tier_(tier), open_(!gated) {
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
    std::unique_lock lock(mutex_);
    entered_ = true;
    cv_.notify_all();
    cv_.wait(lock, [&] { return open_; });
    buffers_[id.value()] = buffer;
  }
  void Remove(const PayloadID& id) override {
    std::lock_guard lock(mutex_);
    buffers_.erase(id.value());
  }
  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

  bool WaitUntilWriting(std::chrono::milliseconds timeout) {
    std::unique_lock lock(mutex_);
    return cv_.wait_for(lock, timeout, [&] { return entered_; });
  }
  void Open() {
    std::lock_guard lock(mutex_);
    open_ = true;
    cv_.notify_all();
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::mutex                                                      mutex_;
  std::condition_variable                                         cv_;
  bool                                                            open_;
  bool                                                            entered_{false};
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

struct Fixture {
  std::shared_ptr<payload::lease::LeaseManager> leases = std::make_shared<payload::lease::LeaseManager>();
  std::shared_ptr<GatedStorage>                 disk;
  std::unique_ptr<PayloadManager>               manager;

  explicit Fixture(bool gate_disk) {
    disk = std::make_shared<GatedStorage>(TIER_DISK_HOT, gate_disk);
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]      = std::make_shared<GatedStorage>(TIER_RAM, false);
    storage[TIER_DISK_HOT] = disk;
    manager                = std::make_unique<PayloadManager>(std::move(storage), leases, std::make_shared<payload::db::memory::MemoryRepository>());
  }
  ~Fixture() {
    disk->Open(); // never leave a test thread blocked in Write
  }

  PayloadID Committed() {
    const auto desc = manager->Allocate(64, TIER_RAM);
    manager->Commit(desc.payload_id());
    return desc.payload_id();
  }
};

// Runs fn on a thread and reports whether it finished within the timeout.
template <typename Fn>
bool FinishesWithin(std::chrono::milliseconds timeout, Fn fn) {
  auto done = std::async(std::launch::async, std::move(fn));
  if (done.wait_for(timeout) != std::future_status::ready) {
    // Leave the thread to finish once the test unblocks it; the future's
    // destructor joins, so park it where it will be joined at exit.
    static std::vector<std::future<void>> stranded;
    stranded.push_back(std::move(done));
    return false;
  }
  done.get(); // rethrow
  return true;
}

TEST(LockScope, ASlowPromotionDoesNotBlockOtherPayloads) {
  Fixture    f(/*gate_disk=*/true);
  const auto moving = f.Committed();
  const auto other  = f.Committed();
  const auto doomed = f.Committed();

  // Move `moving` into the gated tier; its copy blocks in Write.
  auto promote = std::async(std::launch::async, [&] { return f.manager->Promote(moving, TIER_DISK_HOT); });
  ASSERT_TRUE(f.disk->WaitUntilWriting(2s));

  EXPECT_TRUE(FinishesWithin(2s, [&] {
    auto lease = f.manager->AcquireReadLease(other, TIER_UNSPECIFIED, 0);
    f.manager->ReleaseLease(lease.lease_id());
  })) << "a lease on another payload waited for an unrelated promotion";
  EXPECT_TRUE(FinishesWithin(2s, [&] { f.manager->Pin(other, 0); })) << "pin waited for an unrelated promotion";
  EXPECT_TRUE(FinishesWithin(2s, [&] { f.manager->Delete(doomed, /*force=*/false); })) << "delete waited for an unrelated promotion";

  f.disk->Open();
  EXPECT_EQ(promote.get().tier(), TIER_DISK_HOT);
}

TEST(LockScope, AForceDeleteWaitingOnALeaseDoesNotBlockOtherPayloads) {
  Fixture    f(/*gate_disk=*/false);
  const auto doomed = f.Committed();
  const auto other  = f.Committed();

  // A holder keeps a lease on `doomed`, so the force delete waits for it.
  auto held    = f.manager->AcquireReadLease(doomed, TIER_UNSPECIFIED, 0);
  auto delete_ = std::async(std::launch::async, [&] { f.manager->Delete(doomed, /*force=*/true); });
  std::this_thread::sleep_for(100ms); // let it reach the wait

  EXPECT_TRUE(FinishesWithin(2s, [&] {
    auto lease = f.manager->AcquireReadLease(other, TIER_UNSPECIFIED, 0);
    f.manager->ReleaseLease(lease.lease_id());
  })) << "a lease on another payload waited for an unrelated force delete";
  EXPECT_TRUE(FinishesWithin(2s, [&] { (void)f.manager->Promote(other, TIER_DISK_HOT); }));

  // The payload being deleted itself takes no new leases while it waits.
  EXPECT_THROW(f.manager->AcquireReadLease(doomed, TIER_UNSPECIFIED, 0), payload::util::NotFound);

  f.manager->ReleaseLease(held.lease_id());
  ASSERT_EQ(delete_.wait_for(3s), std::future_status::ready);
  delete_.get();
  EXPECT_THROW(f.manager->ResolveSnapshot(doomed), payload::util::NotFound);
  EXPECT_EQ(f.manager->TrackedPayloadMutexCount(), 0u);
}

TEST(LockScope, ALeaseThatNeedsPromotionStillGetsTheFasterTier) {
  // AcquireReadLease drops its lock for the copy and checks again afterwards;
  // the ordinary path must still end on the promoted tier.
  Fixture    f(/*gate_disk=*/false);
  const auto id = f.Committed();
  f.manager->ExecuteSpill(id, TIER_DISK_HOT, false);

  auto lease = f.manager->AcquireReadLease(id, TIER_RAM, 0);
  EXPECT_EQ(lease.payload_descriptor().tier(), TIER_RAM);
  f.manager->ReleaseLease(lease.lease_id());
}

} // namespace

namespace {

TEST(LockScope, ExpiryWaitsOnceForTheWholeBatchNotOncePerPayload) {
  // Five expired payloads, each with a reader that never releases. Waiting
  // per payload costs 5 x the lease wait; one shared deadline costs ~1 x.
  constexpr int  kPayloads = 5;
  constexpr auto kWait     = 400ms;
  Fixture        f(/*gate_disk=*/false);
  f.manager->SetForceDeleteLeaseWaitMs(kWait.count());

  std::vector<PayloadID> ids;
  for (int i = 0; i < kPayloads; ++i) {
    const auto desc = f.manager->Allocate(64, TIER_RAM, /*ttl_ms=*/1);
    f.manager->Commit(desc.payload_id());
    (void)f.manager->AcquireReadLease(desc.payload_id(), TIER_UNSPECIFIED, 60'000); // never released
    ids.push_back(desc.payload_id());
  }
  std::this_thread::sleep_for(20ms); // let the TTLs lapse

  const auto start = std::chrono::steady_clock::now();
  f.manager->ExpireStale();
  const auto took = std::chrono::steady_clock::now() - start;

  EXPECT_LT(took, kWait * 3) << "expiry waited per payload: " << std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms";
  for (const auto& id : ids) {
    EXPECT_THROW(f.manager->ResolveSnapshot(id), payload::util::NotFound);
  }
}

} // namespace
