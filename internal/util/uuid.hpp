#pragma once

#include <array>
#include <functional>
#include <string>

#include "payload/manager/core/v1/id.pb.h"
#include "payload/manager/v1.hpp"

namespace payload::util {

/*
  UUID helpers

  PayloadID uses raw 16 byte RFC4122 UUID.
*/

using UUID = std::array<uint8_t, 16>;

UUID GenerateUUID();

std::string ToString(const UUID& id);
UUID        FromString(const std::string& str);

// protobuf helpers
payload::manager::v1::PayloadID ToProto(const UUID& id);
payload::manager::v1::LeaseID   ToLeaseProto(const UUID& id);
UUID                            FromProto(const payload::manager::v1::PayloadID& id);
UUID                            FromProto(const payload::manager::v1::LeaseID& id);

// Returns a human-readable hex UUID string for a PayloadID.
// If value() is exactly 16 bytes it is decoded as binary UUID; otherwise
// the raw value() is returned as-is (for synthetic test IDs).
//
// The result is a lookup key (lineage and metadata rows are keyed by it), so
// it must stay distinct for distinct ids. Do not put it in a log line or a
// span attribute: for anything but 16 bytes it is whatever the client sent,
// of any length. Use PayloadIdForLog there.
std::string PayloadIdToHex(const payload::manager::v1::PayloadID& id);

// The id as it should appear in logs and span attributes: the same hex UUID
// for a 16-byte id, and "<invalid id, N bytes>" for anything else, so a
// client cannot write its own bytes -- megabytes of them, or a newline and a
// forged line -- into the log by sending them as an id.
std::string PayloadIdForLog(const payload::manager::v1::PayloadID& id);

} // namespace payload::util

namespace std {
// Specialising std::hash for a program-defined type is explicitly permitted.
template <>
struct hash<payload::util::UUID> { // NOLINT(cert-dcl58-cpp)
  size_t operator()(const payload::util::UUID& id) const noexcept {
    size_t h = 0;
    for (uint8_t b : id) h ^= b + 0x9e3779b9 + (h << 6) + (h >> 2);
    return h;
  }
};
} // namespace std
