#pragma once

#include <cstdint>
#include <string_view>

namespace payload::util {

/// Strict UTF-8: no overlong forms, no surrogates (U+D800-U+DFFF), nothing
/// past U+10FFFF, no truncated sequences. The rule protobuf applies to proto3
/// string fields, checked where a string reaches us without passing through a
/// protobuf parser (the in-process API, the labels JSON codec).
inline bool IsValidUtf8(std::string_view s) {
  const auto* p   = reinterpret_cast<const unsigned char*>(s.data());
  const auto* end = p + s.size();
  while (p < end) {
    const unsigned char c = *p;
    if (c < 0x80) {
      ++p;
      continue;
    }
    int           len = 0;
    std::uint32_t cp  = 0;
    if ((c & 0xE0) == 0xC0) {
      len = 2;
      cp  = c & 0x1F;
    } else if ((c & 0xF0) == 0xE0) {
      len = 3;
      cp  = c & 0x0F;
    } else if ((c & 0xF8) == 0xF0) {
      len = 4;
      cp  = c & 0x07;
    } else {
      return false; // a continuation byte, or 0xF8-0xFF
    }
    if (end - p < len) return false;
    for (int i = 1; i < len; ++i) {
      if ((p[i] & 0xC0) != 0x80) return false;
      cp = (cp << 6) | (p[i] & 0x3F);
    }
    static constexpr std::uint32_t kMin[] = {0, 0, 0x80, 0x800, 0x10000};
    if (cp < kMin[len] || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) return false;
    p += len;
  }
  return true;
}

} // namespace payload::util
