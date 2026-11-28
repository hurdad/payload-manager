#pragma once

#include <string_view>

#include "payload/manager/v1.hpp"

namespace payload::util {

// A tier's short name, as metric labels and log fields spell it.
inline std::string_view TierShortName(payload::manager::v1::Tier tier) {
  using namespace payload::manager::v1;
  switch (tier) {
    case TIER_RAM:
      return "ram";
    case TIER_DISK_HOT:
      return "disk_hot";
    case TIER_DISK_COLD:
      return "disk_cold";
    case TIER_GPU:
      return "gpu";
    case TIER_OBJECT:
      return "object";
    case TIER_VOID:
      return "void";
    case TIER_RAM_RING:
      return "ram_ring";
    default:
      return "unknown";
  }
}

} // namespace payload::util
