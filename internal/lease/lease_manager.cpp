#include "lease_manager.hpp"

#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::lease {

LeaseManager::LeaseManager(uint64_t default_lease_ms, uint64_t max_lease_ms) : default_lease_ms_(default_lease_ms), max_lease_ms_(max_lease_ms) {
}

payload::manager::v1::LeaseID LeaseManager::GenerateLeaseID() {
  return payload::util::ToLeaseProto(payload::util::GenerateUUID());
}

Lease LeaseManager::Acquire(const payload::manager::v1::PayloadID& id, const payload::manager::v1::PayloadDescriptor& payload_descriptor,
                            uint64_t min_duration_ms) {
  // Apply default: a caller that passes 0 gets the configured default duration.
  uint64_t duration_ms = (min_duration_ms == 0) ? default_lease_ms_ : min_duration_ms;

  // Apply max cap: clamp if a non-zero ceiling is configured.
  if (max_lease_ms_ > 0 && duration_ms > max_lease_ms_) {
    duration_ms = max_lease_ms_;
  }
  // And a hard ceiling for when no max is configured: milliseconds() takes a
  // signed count, so a duration past INT64_MAX went negative and the lease
  // was born expired. 100 years, as for TTLs and pins.
  constexpr uint64_t kLongestLeaseMs = uint64_t{100} * 365 * 24 * 3600 * 1000;
  if (duration_ms > kLongestLeaseMs) {
    duration_ms = kLongestLeaseMs;
  }

  Lease lease;
  lease.lease_id           = GenerateLeaseID();
  lease.payload_id         = id;
  lease.payload_descriptor = payload_descriptor;
  lease.expires_at         = std::chrono::system_clock::now() + std::chrono::milliseconds(duration_ms);

  return table_.Insert(lease);
}

void LeaseManager::Release(const payload::manager::v1::LeaseID& lease_id) {
  table_.Remove(lease_id);
}

bool LeaseManager::HasActiveLeases(const payload::manager::v1::PayloadID& id) {
  return table_.HasActive(id);
}

uint32_t LeaseManager::CountActiveLeases(const payload::manager::v1::PayloadID& id) {
  return table_.CountActive(id);
}

std::vector<std::string> LeaseManager::InvalidateAll(const payload::manager::v1::PayloadID& id) {
  return table_.RemoveAll(id);
}

void LeaseManager::Restore(const std::vector<std::string>& invalidated) {
  table_.Restore(invalidated);
}

bool LeaseManager::WaitUntilNoLeases(const payload::manager::v1::PayloadID& id, std::chrono::steady_clock::time_point deadline) {
  return table_.WaitUntilNoLeases(id, deadline);
}

LeaseTable::SweepResult LeaseManager::SweepExpired() {
  return table_.SweepExpired();
}

} // namespace payload::lease
