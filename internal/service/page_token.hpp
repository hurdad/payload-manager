#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "internal/db/api/repository.hpp"

namespace payload::service {

/// ListPayloads page tokens: "c1:<created_at_ms>:<uuid>", the last row of the
/// page. Opaque to clients; the prefix versions the format.
std::string EncodePageToken(const payload::db::PayloadListCursor& cursor);

/// The cursor a token names, or nullopt for anything EncodePageToken would not
/// have produced. Only canonical tokens decode, so Encode(Decode(t)) == t.
std::optional<payload::db::PayloadListCursor> DecodePageToken(std::string_view token);

} // namespace payload::service
