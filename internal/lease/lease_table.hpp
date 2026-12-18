#pragma once

#include <condition_variable>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "lease.hpp"
#include "payload/manager/v1.hpp"

namespace payload::lease {

class LeaseTable {
 public:
  Lease Insert(const Lease& lease);

  void Remove(const payload::manager::v1::LeaseID& lease_id);

  bool     HasActive(const payload::manager::v1::PayloadID& id);
  uint32_t CountActive(const payload::manager::v1::PayloadID& id);

  // Mark all active leases for the payload as invalidated so that HasActive
  // returns false immediately, but keep them in the table until the lease
  // holders call Remove(). This allows WaitUntilNoLeases to detect when all
  // in-flight lease holders have finished and called ReleaseLease.
  //
  // Returns the leases this call invalidated (not ones already invalid), as
  // the handle Restore takes.
  std::vector<std::string> RemoveAll(const payload::manager::v1::PayloadID& id);

  // Undo RemoveAll for the leases it returned: they count as active again.
  // For a delete that invalidated a payload's leases and then failed, leaving
  // the payload, and its readers, in place. A lease released or swept in the
  // meantime is simply no longer there.
  void Restore(const std::vector<std::string>& lease_keys);

  // Block until all leases (active and invalidated) for the given payload have
  // been explicitly released via Remove(), or the deadline is reached.
  // Returns true on success (no leases remain), false on timeout.
  bool WaitUntilNoLeases(const payload::manager::v1::PayloadID& id, std::chrono::steady_clock::time_point deadline);

  struct SweepResult {
    std::size_t expired   = 0; // leases dropped because they ran out unreleased
    std::size_t remaining = 0; // leases still in the table
  };
  // Drop every expired lease, on every payload. The per-payload sweeps only
  // run when that payload is touched again, so a reader that died holding a
  // lease on a payload nobody read afterwards left the lease, and a copy of
  // its descriptor, in the table until restart.
  SweepResult SweepExpired();

 private:
  using Clock = std::chrono::steady_clock;

  std::mutex              mutex_;
  std::condition_variable release_cv_;

  std::unordered_map<std::string, Lease>            leases_;
  std::unordered_multimap<std::string, std::string> by_payload_;
  // Lease IDs that have been invalidated by RemoveAll but not yet Released.
  std::unordered_set<std::string> invalidated_leases_;

  static std::string Key(const payload::manager::v1::PayloadID& id);
  static std::string Key(const payload::manager::v1::LeaseID& id);
  static bool        IsExpired(const Lease& lease, Clock::time_point now);
  bool               HasActiveLocked(const std::string& payload_key, Clock::time_point now);
  bool               HasAnyLocked(const std::string& payload_key) const;
  // Erase a lease from leases_ and invalidated_leases_ (not by_payload_).
  void EraseLeaseLocked(std::unordered_map<std::string, Lease>::iterator it);
};

} // namespace payload::lease
