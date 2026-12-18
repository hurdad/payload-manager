#include "tiering_manager.hpp"

#include <chrono>
#include <exception>
#include <optional>
#include <utility>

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
    Tick();

    std::unique_lock lock(mu_);
    cv_.wait_for(lock, 100ms, [&] { return !running_.load(); });
  }
}

namespace {

// Run one step of a tick; whatever it throws is logged and the loop goes on.
// An exception leaving the thread's function ends the process, and each step
// is guarded on its own so that one failing every tick (it did: a malformed
// key in the metadata cache) does not also stop leases being swept and
// payloads expiring.
template <typename Fn>
void Guarded(const char* step, const Fn& fn) noexcept {
  try {
    fn();
  } catch (const std::exception& e) {
    try {
      PAYLOAD_LOG_ERROR("tiering loop: step failed; continuing",
                        {payload::observability::StringField("step", step), payload::observability::StringField("error", e.what())});
    } catch (...) {
      // best-effort: logging must not be what ends the loop either
    }
  } catch (...) {
    try {
      PAYLOAD_LOG_ERROR("tiering loop: step failed; continuing",
                        {payload::observability::StringField("step", step), payload::observability::StringField("error", "unknown exception")});
    } catch (...) {
      // best-effort: as above
    }
  }
}

} // namespace

void TieringManager::EvictFrom(payload::manager::v1::Tier tier, const std::optional<payload::manager::v1::PayloadID>& victim) {
  if (!victim) return;
  spill::SpillTask task;
  task.id          = *victim;
  task.target_tier = manager_->EvictionTarget(*victim, tier);
  scheduler_->Enqueue(task);
  payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());
}

void TieringManager::Tick() {
  using namespace payload::manager::v1;

  // Sync live byte counts into the pressure state so eviction thresholds
  // are evaluated against current occupancy.
  Guarded("sync tier bytes", [&] {
    const auto tier_bytes = manager_->GetTierBytes();
    const auto bytes_on   = [&](Tier tier) {
      const auto it = tier_bytes.find(static_cast<int>(tier));
      return it != tier_bytes.end() ? it->second : uint64_t{0};
    };
    state_->ram_bytes.store(bytes_on(TIER_RAM));
    state_->gpu_bytes.store(bytes_on(TIER_GPU));
    state_->disk_hot_bytes.store(bytes_on(TIER_DISK_HOT));
    state_->disk_cold_bytes.store(bytes_on(TIER_DISK_COLD));
  });

  // Sample the tmpfs itself on the same cadence. Tier occupancy only covers
  // what this process handed out; /dev/shm can also be consumed by another
  // container on the same ipc namespace or by a leaked mapping, and that
  // shortfall is otherwise invisible until an allocation is refused.
  Guarded("sample shm", [&] {
    const auto total      = payload::storage::RamArrowStore::ShmTotalBytes();
    const auto free_bytes = payload::storage::RamArrowStore::ShmFreeBytes();
    if (total.has_value() && free_bytes.has_value()) {
      payload::observability::Metrics::Instance().SetShmBytes(*total, *free_bytes);
    }
  });

  Guarded("evict from ram", [&] { EvictFrom(TIER_RAM, policy_->ChooseRamEviction(*state_)); });
  Guarded("evict from gpu", [&] { EvictFrom(TIER_GPU, policy_->ChooseGpuEviction(*state_)); });
  Guarded("evict from disk_hot", [&] { EvictFrom(TIER_DISK_HOT, policy_->ChooseDiskHotEviction(*state_)); });
  // The cold level is the last local stop, so its only demotion target is
  // TIER_OBJECT (or TIER_VOID when the payload asked to be discarded). When
  // no cold tier is configured DiskColdPressure() is false against a zero
  // limit and this never fires.
  Guarded("evict from disk_cold", [&] { EvictFrom(TIER_DISK_COLD, policy_->ChooseDiskColdEviction(*state_)); });

  // Once a second rather than every tick: it walks every lease.
  if (++ticks_ % 10 == 0) {
    Guarded("sweep leases", [&] {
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
    });
  }

  Guarded("expire stale", [&] { manager_->ExpireStale(); });
}

} // namespace payload::tiering
