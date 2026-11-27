#include "spill_scheduler.hpp"

namespace payload::spill {

void SpillScheduler::Enqueue(const SpillTask& task) {
  {
    std::lock_guard lock(mutex_);
    queue_.push(task);
  }
  cv_.notify_one();
}

std::optional<SpillTask> SpillScheduler::Dequeue(const std::atomic<bool>& running) {
  std::unique_lock lock(mutex_);

  cv_.wait(lock, [&] { return shutdown_ || !running.load() || !queue_.empty(); });

  if (!running.load() && queue_.empty()) return std::nullopt;
  if (shutdown_ && queue_.empty()) return std::nullopt;

  SpillTask task = queue_.front();
  queue_.pop();
  return task;
}

std::size_t SpillScheduler::QueueDepth() const {
  std::lock_guard lock(mutex_);
  return queue_.size();
}

void SpillScheduler::Wakeup() {
  // Take the mutex, even though there is nothing to change under it. Callers
  // (SpillWorker::Stop) clear their `running` flag and then call this. Without
  // the lock, the notify can land after Dequeue has evaluated its predicate
  // (running still true) but before it blocks, and is lost: the worker sleeps
  // forever and Stop() hangs in join(). Acquiring the mutex waits out that
  // window, so the worker either sees the cleared flag or is already blocked.
  {
    std::lock_guard lock(mutex_);
  }
  cv_.notify_all();
}

void SpillScheduler::Shutdown() {
  {
    std::lock_guard lock(mutex_);
    shutdown_ = true;
  }
  cv_.notify_all();
}

} // namespace payload::spill
