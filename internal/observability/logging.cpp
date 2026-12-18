#include "internal/observability/logging.hpp"

#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>

#include <cstdlib>
#include <stdexcept>
#include <string>

#include "config/config.pb.h"
#include "internal/util/utf8.hpp"

#ifdef ENABLE_OTEL
#include <opentelemetry/trace/provider.h>
#include <opentelemetry/trace/span.h>
#endif

namespace payload::observability {
namespace {

// spdlog::level::from_str returns `off` for anything it does not recognise,
// so a typo in the config used to silence the service instead of failing the
// start. Only an explicit "off" turns logging off now.
spdlog::level::level_enum ParseLevel(const std::string& name, const char* source) {
  const auto level = spdlog::level::from_str(name);
  if (level == spdlog::level::off && name != "off") {
    throw std::invalid_argument(std::string(source) + " '" + name + "' is not a log level; use trace, debug, info, warn, error, critical or off");
  }
  return level;
}

spdlog::level::level_enum ResolveLevel(const payload::runtime::config::RuntimeConfig& config) {
  if (const char* level = std::getenv("PAYLOAD_LOG_LEVEL")) {
    return ParseLevel(level, "PAYLOAD_LOG_LEVEL");
  }

  if (!config.logging().level().empty()) {
    return ParseLevel(config.logging().level(), "logging.level");
  }

  return spdlog::level::info;
}

std::string ResolvePattern(const payload::runtime::config::RuntimeConfig& config) {
  if (const char* pattern = std::getenv("PAYLOAD_LOG_PATTERN")) {
    return pattern;
  }

  if (!config.logging().pattern().empty()) {
    return config.logging().pattern();
  }

  return "%Y-%m-%dT%H:%M:%S.%e%z [%^%l%$] %v";
}

bool ResolveTraceContextEnabled(const payload::runtime::config::RuntimeConfig& config) {
  if (const char* include_trace = std::getenv("PAYLOAD_LOG_INCLUDE_TRACE_CONTEXT")) {
    return std::string(include_trace) == "1" || std::string(include_trace) == "true";
  }
  return config.logging().include_trace_context();
}

bool g_include_trace_context{false};

// The longest prefix of `value` that is at most `max_bytes` and does not end
// inside a UTF-8 sequence.
std::string_view Utf8Prefix(std::string_view value, std::size_t max_bytes) {
  if (value.size() <= max_bytes) return value;
  std::size_t cut = max_bytes;
  // Step back over continuation bytes (at most three in valid UTF-8).
  for (int i = 0; i < 3 && cut > 0 && (static_cast<unsigned char>(value[cut]) & 0xC0) == 0x80; ++i) --cut;
  return value.substr(0, cut);
}

// Whether `value` can be written bare after "key=" and still be read back as
// one token: no space, no quote, no '=', no backslash, nothing a terminal or a
// line-based log shipper would act on.
bool IsBareValue(std::string_view value) {
  for (const unsigned char c : value) {
    if (c <= 0x20 || c == 0x7f || c == '"' || c == '\\' || c == '=') return false;
  }
  return true;
}

void AppendEscaped(std::string& out, std::string_view value, bool escape_high_bytes) {
  static constexpr char kHex[] = "0123456789abcdef";
  for (const unsigned char c : value) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (c < 0x20 || c == 0x7f || (escape_high_bytes && c >= 0x80)) {
          out += "\\x";
          out.push_back(kHex[c >> 4]);
          out.push_back(kHex[c & 0x0f]);
        } else {
          out.push_back(static_cast<char>(c));
        }
    }
  }
}

// key=value, logfmt style. A value is written bare when that is unambiguous
// and quoted with escapes otherwise.
//
// Values are not all ours: an error text can quote a client's stream name, a
// path, a database message. Written verbatim, a newline in one started a new
// line that read as a log record of its own, and a multi-megabyte one was
// logged whole. So control characters are escaped (a field never spans
// lines), bytes that are not UTF-8 are written as \xHH, and a value longer
// than kMaxLogFieldBytes is cut there with a note of its real size.
std::string SerializeFields(std::span<const LogField> fields) {
  std::string out;
  bool        first = true;
  for (const auto& field : fields) {
    if (!first) {
      out.push_back(' ');
    }
    first = false;
    out += field.key;
    out.push_back('=');

    const std::string_view shown     = Utf8Prefix(field.value, kMaxLogFieldBytes);
    const bool             truncated = shown.size() < field.value.size();
    const bool             utf8      = payload::util::IsValidUtf8(shown);
    if (!truncated && utf8 && IsBareValue(shown)) {
      out += shown;
      continue;
    }
    out.push_back('"');
    AppendEscaped(out, shown, /*escape_high_bytes=*/!utf8);
    if (truncated) {
      out += "...[truncated, " + std::to_string(field.value.size()) + " bytes]";
    }
    out.push_back('"');
  }
  return out;
}

#ifdef ENABLE_OTEL
std::string HexId(const uint8_t* data, std::size_t size) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string           result;
  result.reserve(size * 2);
  for (std::size_t i = 0; i < size; ++i) {
    result.push_back(kHex[(data[i] >> 4) & 0x0F]);
    result.push_back(kHex[data[i] & 0x0F]);
  }
  return result;
}

std::string TraceContextFields() {
  if (!g_include_trace_context) {
    return {};
  }

  auto span = opentelemetry::trace::Tracer::GetCurrentSpan();
  if (!span) {
    return {};
  }

  auto context = span->GetContext();
  if (!context.IsValid()) {
    return {};
  }

  auto trace_id = context.trace_id();
  auto span_id  = context.span_id();
  if (trace_id.IsValid() && span_id.IsValid()) {
    uint8_t trace_bytes[16];
    uint8_t span_bytes[8];
    trace_id.CopyBytesTo(trace_bytes);
    span_id.CopyBytesTo(span_bytes);
    return "trace_id=" + HexId(trace_bytes, 16) + " span_id=" + HexId(span_bytes, 8);
  }
  return {};
}
#else
std::string TraceContextFields() {
  return {};
}
#endif

} // namespace

std::string TruncateForTelemetry(std::string_view value, std::size_t max_bytes) {
  const auto shown = Utf8Prefix(value, max_bytes);
  if (shown.size() == value.size()) return std::string(value);
  return std::string(shown) + "...[truncated, " + std::to_string(value.size()) + " bytes]";
}

LogField StringField(std::string_view key, std::string_view value) {
  return {std::string(key), std::string(value)};
}

LogField IntField(std::string_view key, std::int64_t value) {
  return {std::string(key), std::to_string(value)};
}

LogField BoolField(std::string_view key, bool value) {
  return {std::string(key), value ? "true" : "false"};
}

void InitializeLogging(const payload::runtime::config::RuntimeConfig& config) {
  const auto level  = ResolveLevel(config); // before registering: a bad level throws
  auto       logger = spdlog::stdout_color_mt("payload-manager");
  logger->set_pattern(ResolvePattern(config));
  logger->set_level(level);
  spdlog::set_default_logger(std::move(logger));
  spdlog::flush_on(spdlog::level::warn);
  g_include_trace_context = ResolveTraceContextEnabled(config);
}

void ShutdownLogging() {
  spdlog::shutdown();
}

void Log(spdlog::level::level_enum level, std::string_view message, std::span<const LogField> fields) {
  // After ShutdownLogging there is no default logger, and spdlog::log would
  // dereference null. main destroys everything that logs first; this covers
  // anything that still slips through.
  if (spdlog::default_logger_raw() == nullptr) return;
  auto serialized_fields = SerializeFields(fields);
  auto trace_fields      = TraceContextFields();

  if (!serialized_fields.empty() && !trace_fields.empty()) {
    spdlog::log(level, "{} {} {}", message, serialized_fields, trace_fields);
    return;
  }
  if (!serialized_fields.empty()) {
    spdlog::log(level, "{} {}", message, serialized_fields);
    return;
  }
  if (!trace_fields.empty()) {
    spdlog::log(level, "{} {}", message, trace_fields);
    return;
  }
  spdlog::log(level, "{}", message);
}

} // namespace payload::observability
