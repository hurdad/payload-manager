#pragma once

#include <string>
#include <string_view>

#include "internal/util/errors.hpp"
#include "payload/manager/core/v1/id.pb.h"
#include "payload/manager/v1.hpp"

namespace payload::service {

// A PayloadID is the 16 raw bytes of a UUID (core/v1/id.proto). RPCs that go
// through PayloadManager are refused there for any other length; the ones that
// write to the repository directly (metadata, lineage) call this first. They
// used not to check: a 36-character text UUID was accepted, and UpdateMetadata
// stored it as a key in the metadata cache, where the tiering loop later
// found it and threw.
inline void RequirePayloadId(std::string_view what, const payload::manager::v1::PayloadID& id) {
  if (id.value().size() != 16) {
    throw payload::util::InvalidArgument(std::string(what) + " must be the 16 bytes of a UUID, got " + std::to_string(id.value().size()) + " bytes");
  }
}

} // namespace payload::service
