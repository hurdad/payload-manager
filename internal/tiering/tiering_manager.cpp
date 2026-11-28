#include "tiering_manager.hpp"

#include <chrono>

#include "internal/core/payload_manager.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/storage/ram/ram_arrow_store.hpp"
#include "payload/manager/v1.hpp"

namespace payload::tiering {

using namespace std::chrono_literals;

TieringManager::TieringManager(std::shared_ptr<TieringPolicy> policy, std::shared_ptr<spill::SpillScheduler> scheduler,
                               std::shared_ptr<payload::core::PayloadManager> manager, std::shared_ptr<PressureState> state)
    : policy_(std::move(policy)), scheduler_(std::move(scheduler)), manager_(std::move(manager)), state_(std::move(state)) {
}

TieringManager::~TieringManager() {
  try {
    Stop();
  } catch (...) {
    // best-effort: a destructor must not throw
  }
}

void TieringManager::Start() {
  std::lock_guard lock(mu_);
  if (thread_.joinable()) return; // already running
  running_ = true;
  thread_  = std::thread(&TieringManager::Loop, this);
}

void TieringManager::Stop() {
  {
    std::lock_guard lock(mu_);
    running_ = false;
  }
  cv_.notify_all();
  if (thread_.joinable()) thread_.join();
}

void TieringManager::Loop() {
  while (running_) {
    // Sync live byte counts into the pressure state so eviction thresholds
    // are evaluated against current occupancy.
    {
      const auto tier_bytes = manager_->GetTierBytes();
      auto       it_ram     = tier_bytes.find(static_cast<int>(payload::manager::v1::TIER_RAM));
      auto       it_gpu     = tier_bytes.find(static_cast<int>(payload::manager::v1::TIER_GPU));
      auto       it_disk    = tier_bytes.find(static_cast<int>(payload::manager::v1::TIER_DISK_HOT));
      auto       it_cold    = tier_bytes.find(static_cast<int>(payload::manager::v1::TIER_DISK_COLD));
      state_->ram_bytes.store(it_ram != tier_bytes.end() ? it_ram->second : 0);
      state_->gpu_bytes.store(it_gpu != tier_bytes.end() ? it_gpu->second : 0);
      state_->disk_hot_bytes.store(it_disk != tier_bytes.end() ? it_disk->second : 0);
      state_->disk_cold_bytes.store(it_cold != tier_bytes.end() ? it_cold->second : 0);
    }

    // Sample the tmpfs itself on the same cadence. Tier occupancy only covers
    // what this process handed out; /dev/shm can also be consumed by another
    // container on the same ipc namespace or by a leaked mapping, and that
    // shortfall is otherwise invisible until an allocation is refused.
    {
      const auto total      = payload::storage::RamArrowStore::ShmTotalBytes();
      const auto free_bytes = payload::storage::RamArrowStore::ShmFreeBytes();
      if (total.has_value() && free_bytes.has_value()) {
        payload::observability::Metrics::Instance().SetShmBytes(*total, *free_bytes);
      }
    }

    if (auto victim = policy_->ChooseRamEviction(*state_)) {
      spill::SpillTask task;
      task.id          = *victim;
      task.target_tier = manager_->EvictionTarget(*victim, payload::manager::v1::TIER_RAM);
      scheduler_->Enqueue(task);
      payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());
    }

    if (auto victim = policy_->ChooseGpuEviction(*state_)) {
      spill::SpillTask task;
      task.id          = *victim;
      task.target_tier = manager_->EvictionTarget(*victim, payload::manager::v1::TIER_GPU);
      scheduler_->Enqueue(task);
      payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());
    }

    if (auto victim = policy_->ChooseDiskHotEviction(*state_)) {
      spill::SpillTask task;
      task.id          = *victim;
      task.target_tier = manager_->EvictionTarget(*victim, payload::manager::v1::TIER_DISK_HOT);
      scheduler_->Enqueue(task);
      payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());
    }

    // The cold level is the last local stop, so its only demotion target is
    // TIER_OBJECT (or TIER_VOID when the payload asked to be discarded). When
    // no cold tier is configured DiskColdPressure() is false against a zero
    // limit and this never fires.
    if (auto victim = policy_->ChooseDiskColdEviction(*state_)) {
      spill::SpillTask task;
      task.id          = *victim;
      task.target_tier = manager_->EvictionTarget(*victim, payload::manager::v1::TIER_DISK_COLD);
      scheduler_->Enqueue(task);
      payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());
    }

    // Once a second rather than every tick: it walks every lease.
    if (++ticks_ % 10 == 0) {
      const auto swept = manager_->SweepExpiredLeases();
      auto&      m     = payload::observability::Metrics::Instance();
      m.RecordLeasesExpiredUnreleased(swept.expired);
      m.SetLeasesActive(swept.remaining);
      // Capacity only changes with config, but a gauge has to be reported
      // to exist; an uncapped tier (limit 0) reports nothing.
      const std::pair<const char*, uint64_t> caps[] = {
          {"ram", state_->ram_limit}, {"gpu", state_->gpu_limit}, {"disk_hot", state_->disk_hot_limit}, {"disk_cold", state_->disk_cold_limit}};
      for (const auto& [tier, limit] : caps) {
        if (limit > 0) m.SetTierCapacityBytes(tier, limit);
      }
    }

    try {
      manager_->ExpireStale();
    } catch (const std::exception& e) {
      PAYLOAD_LOG_ERROR("ExpireStale failed", {payload::observability::StringField("error", e.what())});
    }

    std::unique_lock lock(mu_);
    cv_.wait_for(lock, 100ms, [&] { return !running_.load(); });
  }
}

} // namespace payload::tiering
