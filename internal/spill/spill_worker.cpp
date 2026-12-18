#include "spill_worker.hpp"

#include <string>
#include <string_view>

#include "internal/core/payload_manager.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/util/error_class.hpp"
#include "internal/util/uuid.hpp"

namespace payload::spill {

SpillWorker::SpillWorker(std::shared_ptr<SpillScheduler> scheduler, std::shared_ptr<payload::core::PayloadManager> manager)
    : scheduler_(std::move(scheduler)), manager_(std::move(manager)) {
}

SpillWorker::~SpillWorker() {
  try {
    Stop();
  } catch (const std::exception& e) {
    // Destructors must not throw, but swallowing silently hid shutdown faults.
    PAYLOAD_LOG_ERROR("spill worker failed to stop cleanly", {payload::observability::StringField("error", e.what())});
  } catch (...) {
    PAYLOAD_LOG_ERROR("spill worker failed to stop cleanly", {payload::observability::StringField("error", "unknown exception")});
  }
}

void SpillWorker::Start() {
  std::lock_guard lock(mu_);
  if (thread_.joinable()) return; // already running
  running_ = true;
  thread_  = std::thread(&SpillWorker::Run, this);
}

void SpillWorker::Stop() {
  {
    std::lock_guard lock(mu_);
    running_ = false;
  }
  scheduler_->Wakeup();
  if (thread_.joinable()) thread_.join();
}

void SpillWorker::Run() {
  while (running_) {
    auto task = scheduler_->Dequeue(running_);
    if (!task) break;

    payload::observability::Metrics::Instance().SetSpillQueueDepth(scheduler_->QueueDepth());

    try {
      manager_->ExecuteSpill(task->id, task->target_tier, task->fsync, "background");
    } catch (const std::exception& e) {
      // The reason label comes from the exception type, the same table that
      // picks the gRPC status, so it stays bounded; the full text stays in
      // the log line. It used to be guessed from substrings of the message.
      const auto reason = payload::util::Classify(e).reason;
      PAYLOAD_LOG_ERROR("spill failed",
                        {payload::observability::StringField("payload_id", payload::util::PayloadIdForLog(task->id)),
                         payload::observability::StringField("reason", reason), payload::observability::StringField("error", e.what())});
      payload::observability::Metrics::Instance().RecordSpillFailure("background", reason);
      // Keep the tiering loop off this payload for a while. It re-chooses its
      // victim every tick, and one whose spill cannot succeed (its target is
      // down, say) was chosen again each time, with nothing behind it evicted.
      // Not for a payload that is gone: nothing will choose it again.
      if (dynamic_cast<const payload::util::NotFound*>(&e) == nullptr) {
        manager_->RecordEvictionFailure(task->id);
      }
    } catch (...) {
      // Anything else would end the worker thread, and with it the process.
      PAYLOAD_LOG_ERROR("spill failed", {payload::observability::StringField("payload_id", payload::util::PayloadIdForLog(task->id)),
                                         payload::observability::StringField("error", "unknown exception")});
      payload::observability::Metrics::Instance().RecordSpillFailure("background", "internal");
      manager_->RecordEvictionFailure(task->id);
    }
    scheduler_->Done(task->id);
  }
}

} // namespace payload::spill
