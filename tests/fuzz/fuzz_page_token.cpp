// ListPayloads page tokens come straight from clients.
//  - Decoding any input never crashes.
//  - Anything that decodes is canonical: it re-encodes to exactly the input.
//  - Any cursor survives Encode then Decode unchanged.
#include <cstring>
#include <string_view>

#include "fuzz_check.hpp"
#include "internal/service/page_token.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  const std::string_view input(reinterpret_cast<const char*>(data), size);
  if (const auto cursor = payload::service::DecodePageToken(input)) {
    FUZZ_CHECK(payload::service::EncodePageToken(*cursor) == input);
  }

  payload::db::PayloadListCursor cursor;
  if (size >= sizeof(cursor.created_at_ms) + cursor.id.size()) {
    std::memcpy(&cursor.created_at_ms, data, sizeof(cursor.created_at_ms));
    std::memcpy(cursor.id.data(), data + sizeof(cursor.created_at_ms), cursor.id.size());
    const auto decoded = payload::service::DecodePageToken(payload::service::EncodePageToken(cursor));
    FUZZ_CHECK(decoded.has_value());
    FUZZ_CHECK(decoded->created_at_ms == cursor.created_at_ms);
    FUZZ_CHECK(decoded->id == cursor.id);
  }
  return 0;
}
