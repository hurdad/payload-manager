// The eviction walk and the tiering loop under conditions that used to stop
// them: a key in the metadata cache that is not a payload id, a payload held
// for the length of a slow copy, and a victim whose spill cannot succeed.
// Also that eviction order follows use, not commit order.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "internal/spill/spill_scheduler.hpp"
#include "internal/spill/spill_worker.hpp"
#include "internal/tiering/pressure_state.hpp"
#include "internal/tiering/tiering_manager.hpp"
#include "internal/tiering/tiering_policy.hpp"
#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

PayloadID TextId() {
  PayloadID id;
  id.set_value(payload::util::ToString(payload::util::GenerateUUID())); // 36 characters, not 16 bytes
  return id;
}

std::optional<PayloadID> RamVictim(Env& env) {
  return env.cache->GetLeastRecentlyUsedId([&](const PayloadID& id) { return env.manager->EvictionSkipReason(id, TIER_RAM).empty(); });
}

// ---------------------------------------------------------------------------
// A malformed or stale key
// ---------------------------------------------------------------------------

TEST(EvictionRobustness, AKeyThatIsNotAPayloadIdIsSkippedAndDropped) {
  Env        env;
  const auto bad  = TextId();
  const auto good = env.Committed();
  env.cache->Put(bad, PayloadMetadata{});

  // This threw, on the tiering thread, and the process ended.
  EXPECT_EQ(env.manager->EvictionSkipReason(bad, TIER_RAM), "gone");
  EXPECT_EQ(env.cache->ListIds().size(), 1u) << "the bad key must not stay for the next walk";

  const auto victim = RamVictim(env);
  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), good.value());
}

TEST(EvictionRobustness, AKeyForADeletedPayloadIsDropped) {
  Env        env;
  const auto id = env.Committed();
  env.manager->Delete(id, /*force=*/true);
  env.cache->Put(id, PayloadMetadata{}); // what a metadata write racing the delete left behind

  EXPECT_EQ(env.manager->EvictionSkipReason(id, TIER_RAM), "gone");
  EXPECT_TRUE(env.cache->ListIds().empty());
  EXPECT_EQ(env.manager->TrackedPayloadMutexCount(), 0u);
}

// The loop itself: its policy has no predicate here, so the bad key goes
// straight to EvictionTarget, which throws on it. Every tick. The loop has to
// outlive that and still do the rest of its work, shown by a TTL expiring.
TEST(EvictionRobustness, TheTieringLoopSurvivesAStepThatThrowsEveryTick) {
  Env env;
  env.manager->SetForceDeleteLeaseWaitMs(0);
  env.cache->Put(TextId(), PayloadMetadata{}); // least recently used: the first pick
  const auto stays   = env.Committed(64);
  const auto expires = env.manager->Allocate(64, TIER_RAM, /*ttl_ms=*/1).payload_id();
  env.manager->Commit(expires);

  auto pressure                              = std::make_shared<payload::tiering::PressureState>();
  pressure->ram_limit                        = 1; // any byte in RAM is pressure
  auto                             scheduler = std::make_shared<payload::spill::SpillScheduler>();
  auto                             policy    = std::make_shared<payload::tiering::TieringPolicy>(env.cache);
  payload::tiering::TieringManager tiering(policy, scheduler, env.manager, pressure);

  tiering.Start();
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  bool       expired  = false;
  while (!expired && std::chrono::steady_clock::now() < deadline) {
    try {
      (void)env.manager->ResolveSnapshot(expires);
      std::this_thread::sleep_for(20ms);
    } catch (const payload::util::NotFound&) {
      expired = true;
    }
  }
  tiering.Stop();

  EXPECT_TRUE(expired) << "expiry runs after eviction in a tick; it must still run when eviction throws";
  EXPECT_NO_THROW((void)env.manager->ResolveSnapshot(stays));
}

// ---------------------------------------------------------------------------
// A payload held exclusively: skipped as busy, not waited for
// ---------------------------------------------------------------------------

// A store whose Write blocks until released: a slow copy.
class GatedStore final : public payload::storage::StorageBackend {
 public:
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t n) override {
    return inner_.Allocate(id, n);
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return inner_.Read(id);
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& b, bool fsync) override {
    {
      std::unique_lock lock(mutex_);
      writing_ = true;
      cv_.notify_all();
      cv_.wait(lock, [&] { return open_; });
    }
    inner_.Write(id, b, fsync);
  }
  void Remove(const PayloadID& id) override {
    inner_.Remove(id);
  }
  Tier TierType() const override {
    return TIER_DISK_HOT;
  }
  void WaitUntilWriting() {
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [&] { return writing_; });
  }
  void Open() {
    std::lock_guard lock(mutex_);
    open_ = true;
    cv_.notify_all();
  }

 private:
  MemStore                inner_{TIER_DISK_HOT};
  std::mutex              mutex_;
  std::condition_variable cv_;
  bool                    writing_ = false;
  bool                    open_    = false;
};

TEST(EvictionRobustness, APayloadBeingCopiedIsBusyAndTheWalkMovesOn) {
  auto                                      repo   = std::make_shared<payload::db::memory::MemoryRepository>();
  auto                                      leases = std::make_shared<payload::lease::LeaseManager>();
  auto                                      cache  = std::make_shared<payload::metadata::MetadataCache>();
  auto                                      ram    = std::make_shared<MemStore>(TIER_RAM);
  auto                                      disk   = std::make_shared<GatedStore>();
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_RAM]      = ram;
  storage[TIER_DISK_HOT] = disk;
  PayloadManager manager(storage, leases, repo, cache);

  const auto slow = manager.Commit(manager.Allocate(64, TIER_RAM).payload_id()).payload_id();
  const auto next = manager.Commit(manager.Allocate(64, TIER_RAM).payload_id()).payload_id();

  std::thread spill([&] { manager.ExecuteSpill(slow, TIER_DISK_HOT, /*fsync=*/false); });
  disk->WaitUntilWriting(); // the spill now holds the payload, mid-copy

  // On its own thread so that a regression fails the test instead of hanging
  // it: this call used to wait for the copy to finish.
  auto       reason   = std::async(std::launch::async, [&] { return std::string(manager.EvictionSkipReason(slow, TIER_RAM)); });
  const bool returned = reason.wait_for(2s) == std::future_status::ready;
  EXPECT_TRUE(returned) << "EvictionSkipReason waited for a payload that is being copied";

  std::optional<PayloadID> victim;
  if (returned) {
    EXPECT_EQ(reason.get(), "busy");
    victim = cache->GetLeastRecentlyUsedId([&](const PayloadID& id) { return manager.EvictionSkipReason(id, TIER_RAM).empty(); });
  }

  disk->Open();
  spill.join();

  ASSERT_TRUE(victim.has_value()) << "the payload behind the busy one was not offered";
  EXPECT_EQ(victim->value(), next.value());
  EXPECT_EQ(manager.EvictionSkipReason(slow, TIER_RAM), "wrong_tier") << "once the copy is done it is simply on disk";
}

// ---------------------------------------------------------------------------
// A victim whose spill fails: backed off, so it is not the pick forever
// ---------------------------------------------------------------------------

TEST(EvictionRobustness, AFailedEvictionBacksThePayloadOff) {
  Env env;
  env.manager->SetEvictionBackoffMs(/*base_ms=*/40, /*max_ms=*/40);
  const auto head = env.Committed(); // least recently used
  const auto next = env.Committed();

  env.manager->RecordEvictionFailure(head);
  EXPECT_EQ(env.manager->EvictionSkipReason(head, TIER_RAM), "backoff");
  const auto victim = RamVictim(env);
  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), next.value()) << "the walk must move past a payload that is backed off";

  std::this_thread::sleep_for(80ms);
  EXPECT_EQ(env.manager->EvictionSkipReason(head, TIER_RAM), "") << "and come back to it when the back-off runs out";
}

TEST(EvictionRobustness, TheBackoffGrowsWithEachFailureAndASuccessClearsIt) {
  Env env;
  env.manager->SetEvictionBackoffMs(/*base_ms=*/30, /*max_ms=*/60'000);
  const auto id = env.Committed();

  for (int i = 0; i < 8; ++i) env.manager->RecordEvictionFailure(id); // 30 ms doubled seven times: 3.84 s
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(env.manager->EvictionSkipReason(id, TIER_RAM), "backoff") << "eight failures in a row must wait longer than the first did";

  env.manager->ExecuteSpill(id, TIER_DISK_HOT, /*fsync=*/false);
  (void)env.manager->Promote(id, TIER_RAM);
  EXPECT_EQ(env.manager->EvictionSkipReason(id, TIER_RAM), "") << "a spill that succeeded must clear the back-off";
}

// Through the worker, which is where a background spill's failure is seen.
TEST(EvictionRobustness, ASpillWorkerFailureBacksThePayloadOff) {
  Env env;
  env.manager->SetEvictionBackoffMs(60'000, 60'000);
  const auto id = env.Committed();
  env.manager->Pin(id, 0); // the spill will be refused

  auto                        scheduler = std::make_shared<payload::spill::SpillScheduler>();
  payload::spill::SpillWorker worker(scheduler, env.manager);
  worker.Start();
  payload::spill::SpillTask task;
  task.id          = id;
  task.target_tier = TIER_DISK_HOT;
  ASSERT_TRUE(scheduler->Enqueue(task));

  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (env.manager->EvictionSkipReason(id, TIER_RAM) != "backoff" && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  worker.Stop();

  env.manager->Unpin(id);
  EXPECT_EQ(env.manager->EvictionSkipReason(id, TIER_RAM), "backoff");
  EXPECT_TRUE(env.ram->Has(id));
}

// ---------------------------------------------------------------------------
// Spill targets eviction can do nothing with
// ---------------------------------------------------------------------------

TEST(EvictionRobustness, AllocateRefusesASpillTargetThatIsNotBelowThePreferredTier) {
  auto                                      repo   = std::make_shared<payload::db::memory::MemoryRepository>();
  auto                                      leases = std::make_shared<payload::lease::LeaseManager>();
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_GPU]      = std::make_shared<MemStore>(TIER_GPU);
  storage[TIER_RAM]      = std::make_shared<MemStore>(TIER_RAM);
  storage[TIER_DISK_HOT] = std::make_shared<MemStore>(TIER_DISK_HOT);
  PayloadManager manager(storage, leases, repo);

  const auto allocate = [&](Tier preferred, Tier spill_target) {
    payload::manager::core::v1::EvictionPolicy policy;
    policy.set_spill_target(spill_target);
    return manager.Allocate(64, preferred, 0, false, policy);
  };

  EXPECT_THROW(allocate(TIER_RAM, TIER_GPU), payload::util::InvalidArgument) << "above the tier: every eviction threw";
  EXPECT_THROW(allocate(TIER_RAM, TIER_RAM), payload::util::InvalidArgument) << "the tier itself: every eviction was a no-op";
  EXPECT_THROW(allocate(TIER_DISK_HOT, TIER_RAM), payload::util::InvalidArgument);
  EXPECT_THROW(allocate(TIER_DISK_HOT, TIER_DISK_HOT), payload::util::InvalidArgument);

  EXPECT_NO_THROW(allocate(TIER_RAM, TIER_DISK_HOT));
  EXPECT_NO_THROW(allocate(TIER_DISK_HOT, TIER_VOID));
  EXPECT_NO_THROW(allocate(TIER_RAM, TIER_UNSPECIFIED));

  auto tx = repo->Begin();
  EXPECT_EQ(repo->ListPayloads(*tx).size(), 3u) << "a refused allocation must not reach the catalog";
}

// A record written before Allocate refused such a target is still in the
// catalog after an upgrade. Eviction has to pass over it.
TEST(EvictionRobustness, AStoredSpillTargetThatIsNotBelowTheTierIsSkippedAsPolicy) {
  Env        env;
  const auto head  = env.Committed();
  const auto next  = env.Committed();
  auto       rec   = CatalogRecord(env, head);
  rec.spill_target = static_cast<int>(TIER_RAM);
  {
    auto tx = env.inner->Begin();
    ASSERT_TRUE(env.inner->UpdatePayload(*tx, rec));
    tx->Commit();
  }
  env.manager->HydrateCaches(); // picks the stored target up, as a restart does

  EXPECT_EQ(env.manager->EvictionSkipReason(head, TIER_RAM), "policy");
  const auto victim = RamVictim(env);
  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), next.value());
}

// ---------------------------------------------------------------------------
// Least recently *used*
// ---------------------------------------------------------------------------

TEST(EvictionRobustness, AReadLeaseMakesAPayloadRecentlyUsed) {
  Env        env;
  const auto first  = env.Committed();
  const auto second = env.Committed();
  ASSERT_EQ(RamVictim(env)->value(), first.value()) << "commit order, before anything is read";

  const auto lease = env.manager->AcquireReadLease(first, TIER_UNSPECIFIED, 1'000);
  env.manager->ReleaseLease(lease.lease_id());

  EXPECT_EQ(RamVictim(env)->value(), second.value()) << "the payload just read must not be the next evicted";
}

TEST(EvictionRobustness, PromoteAndPrefetchMakeAPayloadRecentlyUsed) {
  Env        env;
  const auto a = env.Committed();
  const auto b = env.Committed();
  const auto c = env.Committed();

  env.manager->Prefetch(a, TIER_RAM);
  EXPECT_EQ(RamVictim(env)->value(), b.value());

  (void)env.manager->Promote(b, TIER_RAM);
  EXPECT_EQ(RamVictim(env)->value(), c.value());
}

} // namespace
