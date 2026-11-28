#pragma once

#include <chrono>
#include <string>

#include "payload/manager/core/v1/id.pb.h"
#include "payload/manager/core/v1/placement.pb.h"
#include "payload/manager/v1.hpp"

namespace payload::lease {

struct Lease {
  payload::manager::v1::LeaseID           lease_id;
  payload::manager::v1::PayloadID         payload_id;
  payload::manager::v1::PayloadDescriptor payload_descriptor;
  // Wall-clock expiry, for the response's lease_expires_at.
  std::chrono::system_clock::time_point expires_at;
  // What expiry is decided by. LeaseTable::Insert sets it from expires_at:
  // on the wall clock an NTP step expired every lease at once, or extended
  // them all.
  std::chrono::steady_clock::time_point deadline{};
};

} // namespace payload::lease
