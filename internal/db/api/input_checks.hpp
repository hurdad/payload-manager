#pragma once

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

#include "internal/db/model/stream_consumer_offset_record.hpp"
#include "internal/db/model/stream_entry_record.hpp"
#include "internal/db/model/stream_record.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/utf8.hpp"

namespace payload::db {

/*
  Input checks every repository backend applies the same way.

  The backends used to disagree on input the service does not produce itself:
  Postgres rejected it inside a statement, which surfaced as INTERNAL, while
  the in-memory backend stored or ignored it. They are checked here, before
  either backend does anything, so that both give the same answer and the
  answer is the caller's (NotFound, InvalidArgument) rather than the server's.
*/

// Whether `id` is a UUID in the one spelling the repositories store and look
// up: lower-case hex, 8-4-4-4-12. Anything else names no payload. (Postgres
// would accept other spellings of a UUID, and reject non-UUIDs with an error;
// the in-memory backend compares strings. Canonical-only is what both can do.)
inline bool IsCanonicalUuid(std::string_view id) {
  if (id.size() != 36) return false;
  for (std::size_t i = 0; i < id.size(); ++i) {
    const char c = id[i];
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (c != '-') return false;
    } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
      return false;
    }
  }
  return true;
}

// Whether an unsigned value fits the signed 64-bit column it is stored in.
inline bool FitsBigint(std::uint64_t v) {
  return v <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
}

namespace detail {

// A strict RFC 8259 reader that only answers "is this one JSON value", and
// whether that value is `null`. Strict because the answer has to match what
// Postgres' jsonb accepts: protobuf's own JSON parser also takes single
// quotes and unquoted keys, which jsonb does not.
class JsonChecker {
 public:
  explicit JsonChecker(std::string_view text) : p_(text.data()), end_(text.data() + text.size()) {
  }

  // Empty when `text` is exactly one JSON value; otherwise what is wrong.
  std::string Check(bool* is_null) {
    SkipSpace();
    const char* start = p_;
    if (!Value(0)) return error_.empty() ? "malformed JSON" : error_;
    *is_null = std::string_view(start, static_cast<std::size_t>(p_ - start)) == "null";
    SkipSpace();
    if (p_ != end_) return "unexpected text after the JSON value";
    return {};
  }

 private:
  // jsonb itself has no depth limit short of the server's stack; this keeps
  // the recursion here bounded for input nobody writes by hand.
  static constexpr int kMaxDepth = 128;

  bool Fail(const char* what) {
    if (error_.empty()) error_ = what;
    return false;
  }

  void SkipSpace() {
    while (p_ < end_ && (*p_ == ' ' || *p_ == '\t' || *p_ == '\n' || *p_ == '\r')) ++p_;
  }

  bool Literal(std::string_view word) {
    if (static_cast<std::size_t>(end_ - p_) < word.size() || std::string_view(p_, word.size()) != word) return Fail("malformed JSON");
    p_ += word.size();
    return true;
  }

  static int Hex(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
  }

  bool Hex4(unsigned* out) {
    if (end_ - p_ < 4) return Fail("truncated \\u escape");
    unsigned v = 0;
    for (int i = 0; i < 4; ++i) {
      const int h = Hex(p_[i]);
      if (h < 0) return Fail("malformed \\u escape");
      v = (v << 4) | static_cast<unsigned>(h);
    }
    p_ += 4;
    *out = v;
    return true;
  }

  bool String() {
    ++p_; // opening quote
    while (p_ < end_) {
      const auto c = static_cast<unsigned char>(*p_++);
      if (c == '"') return true;
      if (c < 0x20) return Fail("unescaped control character in a JSON string");
      if (c != '\\') continue;
      if (p_ == end_) break;
      const char e = *p_++;
      if (e == 'u') {
        unsigned cp = 0;
        if (!Hex4(&cp)) return false;
        // jsonb stores text, and text cannot hold U+0000.
        if (cp == 0) return Fail("\\u0000 cannot be stored");
        if (cp >= 0xDC00 && cp <= 0xDFFF) return Fail("unpaired surrogate in a \\u escape");
        if (cp >= 0xD800 && cp <= 0xDBFF) {
          unsigned low = 0;
          if (end_ - p_ < 2 || p_[0] != '\\' || p_[1] != 'u') return Fail("unpaired surrogate in a \\u escape");
          p_ += 2;
          if (!Hex4(&low)) return false;
          if (low < 0xDC00 || low > 0xDFFF) return Fail("unpaired surrogate in a \\u escape");
        }
      } else if (e != '"' && e != '\\' && e != '/' && e != 'b' && e != 'f' && e != 'n' && e != 'r' && e != 't') {
        return Fail("unknown escape in a JSON string");
      }
    }
    return Fail("unterminated JSON string");
  }

  bool Digits(int* count = nullptr) {
    const char* start = p_;
    while (p_ < end_ && *p_ >= '0' && *p_ <= '9') ++p_;
    if (count != nullptr) *count = static_cast<int>(p_ - start);
    return p_ != start;
  }

  bool Number() {
    if (p_ < end_ && *p_ == '-') ++p_;
    if (p_ == end_) return Fail("malformed JSON number");
    if (*p_ == '0') {
      ++p_;
    } else if (!Digits()) {
      return Fail("malformed JSON number");
    }
    if (p_ < end_ && *p_ == '.') {
      ++p_;
      if (!Digits()) return Fail("malformed JSON number");
    }
    if (p_ < end_ && (*p_ == 'e' || *p_ == 'E')) {
      ++p_;
      if (p_ < end_ && (*p_ == '+' || *p_ == '-')) ++p_;
      int digits = 0;
      if (!Digits(&digits)) return Fail("malformed JSON number");
      // jsonb numbers are NUMERIC, which ends near 1e131072.
      if (digits > 5) return Fail("JSON number exponent is out of range");
    }
    return true;
  }

  bool Value(int depth) {
    if (depth > kMaxDepth) return Fail("JSON is nested too deeply");
    SkipSpace();
    if (p_ == end_) return Fail("malformed JSON");
    switch (*p_) {
      case '{': {
        ++p_;
        SkipSpace();
        if (p_ < end_ && *p_ == '}') {
          ++p_;
          return true;
        }
        for (;;) {
          SkipSpace();
          if (p_ == end_ || *p_ != '"') return Fail("a JSON object key must be a string");
          if (!String()) return false;
          SkipSpace();
          if (p_ == end_ || *p_ != ':') return Fail("malformed JSON object");
          ++p_;
          if (!Value(depth + 1)) return false;
          SkipSpace();
          if (p_ < end_ && *p_ == ',') {
            ++p_;
            continue;
          }
          if (p_ < end_ && *p_ == '}') {
            ++p_;
            return true;
          }
          return Fail("malformed JSON object");
        }
      }
      case '[': {
        ++p_;
        SkipSpace();
        if (p_ < end_ && *p_ == ']') {
          ++p_;
          return true;
        }
        for (;;) {
          if (!Value(depth + 1)) return false;
          SkipSpace();
          if (p_ < end_ && *p_ == ',') {
            ++p_;
            continue;
          }
          if (p_ < end_ && *p_ == ']') {
            ++p_;
            return true;
          }
          return Fail("malformed JSON array");
        }
      }
      case '"':
        return String();
      case 't':
        return Literal("true");
      case 'f':
        return Literal("false");
      case 'n':
        return Literal("null");
      default:
        return Number();
    }
  }

  const char* p_;
  const char* end_;
  std::string error_;
};

} // namespace detail

/*
  What a metadata document is stored as, or util::InvalidArgument.

  The API carries metadata as opaque bytes, but the Postgres backend keeps it
  in a JSONB column (so it can be queried there), and anything that was not
  JSON failed inside the INSERT and came back as INTERNAL -- while the
  in-memory backend took it. The rule is now stated and the same for both:

    - a document must be one JSON value, in UTF-8;
    - an empty document is allowed and means "no document". A JSON `null`
      means the same and is stored as empty, so the two backends return the
      same thing for it (Postgres holds it as a JSONB null).

  Thrown rather than returned: Result has no code the service maps to
  INVALID_ARGUMENT, and this is the caller's mistake, not a database failure.
*/
inline std::string NormalizeMetadataJson(const std::string& data) {
  if (data.empty()) return {};
  if (!payload::util::IsValidUtf8(data)) {
    throw payload::util::InvalidArgument("metadata must be a JSON document in UTF-8: the data is not valid UTF-8");
  }
  bool              is_null = false;
  const std::string error   = detail::JsonChecker(data).Check(&is_null);
  if (!error.empty()) {
    throw payload::util::InvalidArgument("metadata must be a JSON document: " + error);
  }
  return is_null ? std::string{} : data;
}

// The stream checks. Each throws util::InvalidArgument: these values come
// from a request, and a column that cannot hold them is not a server fault.

// Retention limits are BIGINT columns.
inline void CheckStreamRetention(const model::StreamRecord& r) {
  if (!FitsBigint(r.retention_max_entries)) throw payload::util::InvalidArgument("stream retention_max_entries is out of range");
  if (!FitsBigint(r.retention_max_age_sec)) throw payload::util::InvalidArgument("stream retention_max_age_sec is out of range");
}

// An entry refers to its payload by UUID (a UUID column in Postgres).
inline void CheckStreamEntry(const model::StreamEntryRecord& e) {
  if (!IsCanonicalUuid(e.payload_uuid)) throw payload::util::InvalidArgument("stream entry payload id is not a UUID");
}

// A committed offset is a BIGINT column.
inline void CheckConsumerOffset(const model::StreamConsumerOffsetRecord& r) {
  if (!FitsBigint(r.offset)) throw payload::util::InvalidArgument("consumer offset " + std::to_string(r.offset) + " is out of range");
}

} // namespace payload::db
