/*
  Tests for Critical Fix #2: SpillWorker::Stop must not shut down the shared
  SpillScheduler so that sibling workers continue to function.
*/

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/spill/spill_scheduler.hpp"
#include "internal/spill/spill_task.hpp"
#include "internal/spill/spill_worker.hpp"
#include "internal/storage/storage_backend.hpp"
#include "payload/manager/v1.hpp"

namespace {

using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_RAM;

class SimpleBackend final : public payload::storage::StorageBackend {
 public:
  explicit SimpleBackend(payload::manager::v1::Tier tier) : tier_(tier) {
  }

  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size) override {
    auto r = arrow::AllocateBuffer(size);
    if (!r.ok()) throw std::runtime_error("alloc");
    std::shared_ptr<arrow::Buffer> buf(std::move(*r));
    if (size > 0) std::memset(buf->mutable_data(), 0, size);
    std::lock_guard<std::mutex> lock(mu_);
    bufs_[id.value()] = buf;
    return buf;
  }
  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override {
    std::lock_guard<std::mutex> lock(mu_);
    return bufs_.at(id.value());
  }
  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& b, bool) override {
    std::lock_guard<std::mutex> lock(mu_);
    bufs_[id.value()] = b;
  }
  void Remove(const payload::manager::v1::PayloadID& id) override {
    std::lock_guard<std::mutex> lock(mu_);
    bufs_.erase(id.value());
  }
  // Polled by the test thread while the spill worker writes: the real stores
  // lock, and so must this, or TSan (rightly) reports the test itself.
  bool Has(const payload::manager::v1::PayloadID& id) const {
    std::lock_guard<std::mutex> lock(mu_);
    return bufs_.count(id.value()) > 0;
  }
  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  mutable std::mutex                                              mu_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> bufs_;
};

struct Env {
  std::shared_ptr<SimpleBackend>                         ram       = std::make_shared<SimpleBackend>(TIER_RAM);
  std::shared_ptr<SimpleBackend>                         disk      = std::make_shared<SimpleBackend>(TIER_DISK_HOT);
  std::shared_ptr<payload::lease::LeaseManager>          lease_mgr = std::make_shared<payload::lease::LeaseManager>();
  std::shared_ptr<payload::db::memory::MemoryRepository> repo      = std::make_shared<payload::db::memory::MemoryRepository>();
  std::shared_ptr<payload::core::PayloadManager>         manager{[&] {
    payload::storage::StorageFactory::TierMap s;
    s[TIER_RAM]      = ram;
    s[TIER_DISK_HOT] = disk;
    return std::make_shared<payload::core::PayloadManager>(s, lease_mgr, repo);
  }()};
  std::shared_ptr<payload::spill::SpillScheduler>        scheduler = std::make_shared<payload::spill::SpillScheduler>();
};

} // namespace

// ---------------------------------------------------------------------------
// Test: A worker with nothing in the queue stops immediately without hanging.
// ---------------------------------------------------------------------------
TEST(SpillWorkerStop, WorkerStopsCleanlyOnEmptyQueue) {
  Env env;

  auto worker = std::make_shared<payload::spill::SpillWorker>(env.scheduler, env.manager);
  worker->Start();

  // Stop should return promptly (worker wakes on Wakeup(), sees running_=false,
  // queue empty → returns nullopt from Dequeue → exits loop).
  bool        completed = false;
  std::thread stopper([&] {
    worker->Stop();
    completed = true;
  });

  stopper.join();
  EXPECT_TRUE(completed) << "Stop() must return without hanging on an empty queue";
}

// ---------------------------------------------------------------------------
// Test: Stopping worker A does not kill worker B.
//       After A is stopped, B must still process a newly enqueued spill task.
// ---------------------------------------------------------------------------
TEST(SpillWorkerStop, StoppingOneWorkerDoesNotKillSibling) {
  Env env;

  // Allocate and commit a payload to give worker B a real task to execute.
  auto desc = env.manager->Commit(env.manager->Allocate(64, TIER_RAM).payload_id());

  auto worker_a = std::make_shared<payload::spill::SpillWorker>(env.scheduler, env.manager);
  auto worker_b = std::make_shared<payload::spill::SpillWorker>(env.scheduler, env.manager);
  worker_a->Start();
  worker_b->Start();

  // Stop worker A. Under the old (broken) code this would call Shutdown() on
  // the shared scheduler, causing worker B to wake and exit.
  worker_a->Stop();

  // Now enqueue a spill task. Worker B must be alive and able to pick this up.
  payload::spill::SpillTask task;
  task.id          = desc.payload_id();
  task.target_tier = TIER_DISK_HOT;
  task.fsync       = false;
  env.scheduler->Enqueue(task);

  // Wait up to 500 ms for the task to be processed.
  constexpr auto kPollInterval = std::chrono::milliseconds(10);
  constexpr int  kMaxIter      = 50;
  bool           processed     = false;
  for (int i = 0; i < kMaxIter; ++i) {
    if (env.disk->Has(desc.payload_id())) {
      processed = true;
      break;
    }
    std::this_thread::sleep_for(kPollInterval);
  }

  worker_b->Stop();

  EXPECT_TRUE(processed) << "worker B must process tasks after worker A has been stopped";
  EXPECT_TRUE(env.disk->Has(desc.payload_id())) << "payload must have moved to disk";
  EXPECT_FALSE(env.ram->Has(desc.payload_id())) << "payload must no longer be in RAM after spill";
}

// ---------------------------------------------------------------------------
// Test: Wakeup() does not cause a running worker to exit.
// ---------------------------------------------------------------------------
TEST(SpillWorkerStop, WakeupDoesNotExitRunningWorker) {
  Env env;

  auto worker = std::make_shared<payload::spill::SpillWorker>(env.scheduler, env.manager);
  worker->Start();

  // Calling Wakeup() should wake the blocked Dequeue, but since running_=true
  // and queue is empty, the worker goes back to sleep rather than exiting.
  env.scheduler->Wakeup();
  env.scheduler->Wakeup();
  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  // Enqueue a task to verify the worker is still alive and processing.
  auto desc = env.manager->Commit(env.manager->Allocate(32, TIER_RAM).payload_id());

  payload::spill::SpillTask task;
  task.id          = desc.payload_id();
  task.target_tier = TIER_DISK_HOT;
  task.fsync       = false;
  env.scheduler->Enqueue(task);

  constexpr auto kPollInterval = std::chrono::milliseconds(10);
  constexpr int  kMaxIter      = 50;
  bool           processed     = false;
  for (int i = 0; i < kMaxIter; ++i) {
    if (env.disk->Has(desc.payload_id())) {
      processed = true;
      break;
    }
    std::this_thread::sleep_for(kPollInterval);
  }

  worker->Stop();

  EXPECT_TRUE(processed) << "worker must still process tasks after Wakeup() calls";
}
