#include "internal/ring/ring_tier_manager.hpp"

#include <chrono>
#include <stdexcept>

#include "spdlog/spdlog.h"

namespace payload::ring {

/*static*/
std::unique_ptr<RingTierManager> RingTierManager::Build(const payload::runtime::config::RingTierConfig& cfg, const std::string& default_shm_prefix,
                                                        const payload::util::FilePermissions& data_permissions) {
  std::unique_ptr<RingTierManager> mgr(new RingTierManager());
  for (const auto& def : cfg.rings()) {
    if (def.ring_id().empty()) {
      throw std::invalid_argument("RingDefinition: ring_id is required");
    }
    if (mgr->rings_.contains(def.ring_id())) {
      throw std::invalid_argument("RingDefinition: duplicate ring_id '" + def.ring_id() + "'");
    }
    Ring::Config rc{
        .ring_id         = def.ring_id(),
        .n_slots         = def.n_slots() > 0 ? def.n_slots() : kDefaultRingSlots,
        .slot_size_bytes = def.slot_size_bytes(),
        .shm_prefix      = !def.shm_prefix().empty() ? def.shm_prefix() : default_shm_prefix,
    };
    rc.data_permissions = data_permissions;
    if (def.exhaustion_policy() != payload::manager::core::v1::RING_EXHAUSTION_POLICY_UNSPECIFIED) {
      rc.exhaustion_policy = def.exhaustion_policy();
    }
    // 0 means "use the default" rather than "disable": a slot stuck in
    // WRITING, or a lease whose consumer died, is never recoverable, so
    // there is no configuration in which leaking one is the right answer.
    // Ring::Config's NSDMIs carry the defaults.
    if (def.slot_write_timeout_ms() > 0) {
      rc.slot_write_timeout = std::chrono::milliseconds(def.slot_write_timeout_ms());
    }
    if (def.lease_ttl_ms() > 0) {
      rc.lease_ttl = std::chrono::milliseconds(def.lease_ttl_ms());
    }
    mgr->rings_.emplace(def.ring_id(), std::make_unique<Ring>(std::move(rc)));
  }
  spdlog::info("payload-manager: ring tier configured with {} ring(s)", mgr->rings_.size());
  return mgr;
}

Ring* RingTierManager::GetRing(const std::string& ring_id) {
  auto it = rings_.find(ring_id);
  return it == rings_.end() ? nullptr : it->second.get();
}

std::vector<std::string> RingTierManager::RingIds() const {
  std::vector<std::string> out;
  out.reserve(rings_.size());
  for (const auto& [id, _] : rings_) out.push_back(id);
  return out;
}

} // namespace payload::ring
