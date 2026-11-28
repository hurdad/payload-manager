#include "internal/service/page_token.hpp"

#include <charconv>
#include <exception>

#include "internal/util/uuid.hpp"

namespace payload::service {

namespace {
constexpr std::string_view kPageTokenPrefix = "c1:";
} // namespace

std::string EncodePageToken(const payload::db::PayloadListCursor& c) {
  return std::string(kPageTokenPrefix) + std::to_string(c.created_at_ms) + ":" + payload::util::ToString(c.id);
}

std::optional<payload::db::PayloadListCursor> DecodePageToken(std::string_view token) {
  if (!token.starts_with(kPageTokenPrefix)) return std::nullopt;
  token.remove_prefix(kPageTokenPrefix.size());
  const auto colon = token.find(':');
  if (colon == std::string_view::npos || colon == 0) return std::nullopt;
  payload::db::PayloadListCursor c;
  const auto                     ms = token.substr(0, colon);
  // from_chars takes "007" as 7; only the digits EncodePageToken writes count.
  if (ms.size() > 1 && ms.front() == '0') return std::nullopt;
  const auto [end, ec] = std::from_chars(ms.data(), ms.data() + ms.size(), c.created_at_ms);
  if (ec != std::errc{} || end != ms.data() + ms.size()) return std::nullopt;
  const auto id = token.substr(colon + 1);
  if (id.size() != 36) return std::nullopt;
  try {
    c.id = payload::util::FromString(std::string(id));
  } catch (const std::exception&) {
    return std::nullopt;
  }
  // FromString is lenient about what it skips; only a canonical id is ours.
  if (payload::util::ToString(c.id) != id) return std::nullopt;
  return c;
}

} // namespace payload::service
