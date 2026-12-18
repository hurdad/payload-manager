#pragma once

#include <spdlog/common.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <span>
#include <string>
#include <string_view>

namespace payload::runtime::config {
class RuntimeConfig;
}

namespace payload::observability {

struct LogField {
  std::string key;
  std::string value;
};

// The most of one field's value a log line carries, and of one string
// attribute a span carries. Longer values are cut here and say so.
inline constexpr std::size_t kMaxLogFieldBytes = 1024;

// `value`, or its first max_bytes (never splitting a UTF-8 sequence) followed
// by "...[truncated, N bytes]" where N is the full length. For span attributes
// and other telemetry that takes a string as it is; log fields are capped, and
// escaped, by Log itself.
std::string TruncateForTelemetry(std::string_view value, std::size_t max_bytes = kMaxLogFieldBytes);

LogField StringField(std::string_view key, std::string_view value);
LogField IntField(std::string_view key, std::int64_t value);
LogField BoolField(std::string_view key, bool value);

void InitializeLogging(const payload::runtime::config::RuntimeConfig& config);
void ShutdownLogging();

// Fields built at run time; the initializer_list forms below are for the
// usual literal list.
void Log(spdlog::level::level_enum level, std::string_view message, std::span<const LogField> fields);

inline void Log(spdlog::level::level_enum level, std::string_view message, std::initializer_list<LogField> fields = {}) {
  Log(level, message, std::span<const LogField>(fields.begin(), fields.size()));
}

inline void LogInfo(std::string_view message, std::initializer_list<LogField> fields = {}) {
  Log(spdlog::level::info, message, fields);
}
inline void LogInfo(std::string_view message, std::span<const LogField> fields) {
  Log(spdlog::level::info, message, fields);
}

inline void LogWarn(std::string_view message, std::initializer_list<LogField> fields = {}) {
  Log(spdlog::level::warn, message, fields);
}
inline void LogWarn(std::string_view message, std::span<const LogField> fields) {
  Log(spdlog::level::warn, message, fields);
}

inline void LogError(std::string_view message, std::initializer_list<LogField> fields = {}) {
  Log(spdlog::level::err, message, fields);
}
inline void LogError(std::string_view message, std::span<const LogField> fields) {
  Log(spdlog::level::err, message, fields);
}

} // namespace payload::observability

#define PAYLOAD_LOG_INFO(message, ...) ::payload::observability::LogInfo((message), ##__VA_ARGS__)
#define PAYLOAD_LOG_WARN(message, ...) ::payload::observability::LogWarn((message), ##__VA_ARGS__)
#define PAYLOAD_LOG_ERROR(message, ...) ::payload::observability::LogError((message), ##__VA_ARGS__)
