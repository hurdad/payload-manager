#pragma once

#include <condition_variable>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <unordered_set>

#include "spill_task.hpp"

namespace payload::spill {

/*
  Thread-safe blocking queue for spill workers.

  At most one task per payload is queued or running at a time. The tiering
  loop re-chooses its victim every 100 ms, so without this a spill that took
  longer than a tick was enqueued again on every tick until it finished.
*/
class SpillScheduler {
 public:
  // False, and nothing queued, when a task for the same payload is already
  // queued or running.
  bool Enqueue(const SpillTask& task);

  // A worker calls this when it has finished a task it dequeued, successfully
  // or not, so the payload can be scheduled again.
  void Done(const payload::manager::v1::PayloadID& id);

  // Blocks until a task is available, shutdown is requested, or the running
  // flag goes false.  Returns nullopt when the caller should stop.
  std::optional<SpillTask> Dequeue(const std::atomic<bool>& running);

  std::size_t QueueDepth() const;

  // Wake all blocked Dequeue callers without triggering shutdown.
  void Wakeup();

  void Shutdown();

 private:
  mutable std::mutex      mutex_;
  std::condition_variable cv_;
  std::queue<SpillTask>   queue_;
  // Payload ids (raw bytes) queued or running.
  std::unordered_set<std::string> scheduled_;
  bool                            shutdown_ = false;
};

} // namespace payload::spill
