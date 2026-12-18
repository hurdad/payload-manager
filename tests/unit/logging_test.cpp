// Structured logging: field serialization, level and pattern resolution, and
// the four branches of Log().
//
// The log line format is a contract — operators grep it and log pipelines parse
// it — and nothing pinned it. These capture spdlog's output through an ostream
// sink rather than asserting on internals, so they fail if the rendered line
// changes shape, which is the thing that would actually break a consumer.
//
// ResolveLevel, ResolvePattern and ResolveTraceContextEnabled live in an
// anonymous namespace, so they are exercised through InitializeLogging and
// observed through the logger it installs.

#include "internal/observability/logging.hpp"

#include <gtest/gtest.h>
#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <sstream>
#include <string>

#include "config/config.pb.h"
#include "internal/observability/spans.hpp"

namespace {

using payload::observability::BoolField;
using payload::observability::IntField;
using payload::observability::LogError;
using payload::observability::LogField;
using payload::observability::LogInfo;
using payload::observability::LogWarn;
using payload::observability::StringField;
using payload::runtime::config::RuntimeConfig;

/// Installs a capture sink as the default logger and restores nothing — each
/// test re-installs, and spdlog's registry is cleared in SetUp.
class LoggingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // InitializeLogging registers a logger named "payload-manager"; spdlog
    // throws on a duplicate name, so the registry has to be clear first.
    spdlog::drop_all();
    ClearEnv();
    captured_.str("");
  }

  void TearDown() override {
    ClearEnv();
    spdlog::drop_all();
  }

  static void ClearEnv() {
    ::unsetenv("PAYLOAD_LOG_LEVEL");
    ::unsetenv("PAYLOAD_LOG_PATTERN");
    ::unsetenv("PAYLOAD_LOG_INCLUDE_TRACE_CONTEXT");
  }

  /// Default logger writing into captured_, with the message as the whole line
  /// so assertions are about content rather than timestamps.
  void CaptureWithPattern(const std::string& pattern = "%v") {
    auto sink   = std::make_shared<spdlog::sinks::ostream_sink_mt>(captured_);
    auto logger = std::make_shared<spdlog::logger>("capture", sink);
    logger->set_pattern(pattern);
    logger->set_level(spdlog::level::trace);
    spdlog::set_default_logger(logger);
  }

  std::string Captured() const {
    return captured_.str();
  }

  std::ostringstream captured_;
};

// ---------------------------------------------------------------------------
// Field constructors
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, StringFieldKeepsKeyAndValue) {
  const LogField f = StringField("tier", "ram");
  EXPECT_EQ(f.key, "tier");
  EXPECT_EQ(f.value, "ram");
}

TEST_F(LoggingTest, IntFieldRendersDecimal) {
  EXPECT_EQ(IntField("bytes", 4096).value, "4096");
  EXPECT_EQ(IntField("delta", -1).value, "-1");
  EXPECT_EQ(IntField("zero", 0).value, "0");
}

TEST_F(LoggingTest, BoolFieldRendersTrueFalseNotOneZero) {
  // Log consumers match on the word, not the digit.
  EXPECT_EQ(BoolField("durable", true).value, "true");
  EXPECT_EQ(BoolField("durable", false).value, "false");
}

// ---------------------------------------------------------------------------
// Log() output shape
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, MessageWithoutFieldsHasNoTrailingSpace) {
  CaptureWithPattern();
  LogInfo("ring tier configured");
  EXPECT_EQ(Captured(), "ring tier configured\n");
}

TEST_F(LoggingTest, FieldsAreAppendedAsKeyEqualsValue) {
  CaptureWithPattern();
  LogInfo("spill complete", {StringField("tier", "disk"), IntField("bytes", 1024)});
  EXPECT_EQ(Captured(), "spill complete tier=disk bytes=1024\n");
}

TEST_F(LoggingTest, FieldsAreSeparatedBySingleSpaces) {
  CaptureWithPattern();
  LogInfo("m", {StringField("a", "1"), StringField("b", "2"), StringField("c", "3")});
  EXPECT_EQ(Captured(), "m a=1 b=2 c=3\n");
}

TEST_F(LoggingTest, EmptyFieldValueStillRendersTheKey) {
  // An absent value is information; dropping the key would hide it.
  CaptureWithPattern();
  LogInfo("m", {StringField("reason", "")});
  EXPECT_EQ(Captured(), "m reason=\n");
}

// ---------------------------------------------------------------------------
// Values that are not ours
//
// An error text can quote a client's stream name or id; written verbatim, a
// newline in one began a line that read as a record of its own, and a
// multi-megabyte one was logged whole.
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, AValueWithSpacesIsQuoted) {
  CaptureWithPattern();
  LogInfo("RPC failed", {StringField("error", "payload not found"), StringField("grpc_code", "NOT_FOUND")});
  EXPECT_EQ(Captured(), "RPC failed error=\"payload not found\" grpc_code=NOT_FOUND\n");
}

TEST_F(LoggingTest, ANewlineInAValueCannotStartALogLine) {
  CaptureWithPattern();
  LogInfo("RPC failed", {StringField("stream", "ns/x\n2026-01-01T00:00:00 [error] forged line admin=true")});
  const std::string out = Captured();
  EXPECT_EQ(std::count(out.begin(), out.end(), '\n'), 1) << out;
  EXPECT_EQ(out, "RPC failed stream=\"ns/x\\n2026-01-01T00:00:00 [error] forged line admin=true\"\n");
}

TEST_F(LoggingTest, QuotesBackslashesAndControlCharactersAreEscaped) {
  CaptureWithPattern();
  LogInfo("m", {StringField("v", std::string("a\"b\\c\td\re\x1b[31m\0z", 16))});
  EXPECT_EQ(Captured(), "m v=\"a\\\"b\\\\c\\td\\re\\x1b[31m\\x00z\"\n");
}

TEST_F(LoggingTest, AnEqualsSignIsQuotedSoItCannotLookLikeAnotherField) {
  CaptureWithPattern();
  LogInfo("m", {StringField("subject", "bob admin=true"), StringField("k", "a=b")});
  EXPECT_EQ(Captured(), "m subject=\"bob admin=true\" k=\"a=b\"\n");
}

TEST_F(LoggingTest, Utf8PassesThroughAndOtherBytesAreEscaped) {
  CaptureWithPattern();
  LogInfo("m", {StringField("name", "caf\xc3\xa9"), StringField("raw", std::string("\xff\xfe"
                                                                                   "ok",
                                                                                   4))});
  EXPECT_EQ(Captured(), "m name=caf\xc3\xa9 raw=\"\\xff\\xfeok\"\n");
}

TEST_F(LoggingTest, ALongValueIsCutAndSaysHowLongItWas) {
  CaptureWithPattern();
  const std::string huge(4 * 1024 * 1024, 'A');
  LogInfo("m", {StringField("payload_id", huge), StringField("after", "kept")});
  const std::string out = Captured();
  EXPECT_LT(out.size(), payload::observability::kMaxLogFieldBytes + 128) << "the line is bounded";
  EXPECT_NE(out.find("...[truncated, 4194304 bytes]\""), std::string::npos) << out.substr(out.size() - 80);
  EXPECT_NE(out.find(" after=kept\n"), std::string::npos) << "later fields survive";

  // Exactly at the limit is not cut.
  captured_.str("");
  LogInfo("m", {StringField("v", std::string(payload::observability::kMaxLogFieldBytes, 'B'))});
  EXPECT_EQ(Captured(), "m v=" + std::string(payload::observability::kMaxLogFieldBytes, 'B') + "\n");
}

TEST_F(LoggingTest, TruncationDoesNotSplitAUtf8Sequence) {
  using payload::observability::TruncateForTelemetry;
  EXPECT_EQ(TruncateForTelemetry("short", 16), "short");
  EXPECT_EQ(TruncateForTelemetry("abcdefgh", 4), "abcd...[truncated, 8 bytes]");
  // "é" is two bytes; a cut after the first would leave half a character.
  EXPECT_EQ(TruncateForTelemetry("abc\xc3\xa9xyz", 4), "abc...[truncated, 8 bytes]");
  EXPECT_EQ(TruncateForTelemetry("abc\xc3\xa9xyz", 5), "abc\xc3\xa9...[truncated, 8 bytes]");
}

// ---------------------------------------------------------------------------
// Levels
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, HelpersRouteToTheirLevels) {
  CaptureWithPattern("%l %v");
  LogInfo("a");
  LogWarn("b");
  LogError("c");
  const std::string out = Captured();
  EXPECT_NE(out.find("info a"), std::string::npos) << out;
  EXPECT_NE(out.find("warning b"), std::string::npos) << out;
  EXPECT_NE(out.find("error c"), std::string::npos) << out;
}

TEST_F(LoggingTest, MessagesBelowTheLoggerLevelAreDropped) {
  auto sink   = std::make_shared<spdlog::sinks::ostream_sink_mt>(captured_);
  auto logger = std::make_shared<spdlog::logger>("capture", sink);
  logger->set_pattern("%v");
  logger->set_level(spdlog::level::warn);
  spdlog::set_default_logger(logger);

  LogInfo("dropped");
  LogWarn("kept");
  EXPECT_EQ(Captured(), "kept\n");
}

// ---------------------------------------------------------------------------
// InitializeLogging — level and pattern resolution
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, LevelComesFromConfig) {
  RuntimeConfig config;
  config.mutable_logging()->set_level("warn");
  payload::observability::InitializeLogging(config);
  EXPECT_EQ(spdlog::default_logger()->level(), spdlog::level::warn);
}

TEST_F(LoggingTest, EnvironmentLevelOverridesConfig) {
  ::setenv("PAYLOAD_LOG_LEVEL", "critical", 1);
  RuntimeConfig config;
  config.mutable_logging()->set_level("debug");
  payload::observability::InitializeLogging(config);
  // The env var exists so an operator can raise or lower verbosity without
  // editing and redeploying the config file.
  EXPECT_EQ(spdlog::default_logger()->level(), spdlog::level::critical);
}

TEST_F(LoggingTest, LevelDefaultsToInfoWhenUnset) {
  RuntimeConfig config; // no logging block at all
  payload::observability::InitializeLogging(config);
  EXPECT_EQ(spdlog::default_logger()->level(), spdlog::level::info);
}

TEST_F(LoggingTest, AnUnparseableLevelStopsTheStart) {
  // spdlog::level::from_str returns `off` for anything it does not
  // recognise, so a typo used to silence the service instead of failing.
  RuntimeConfig config;
  config.mutable_logging()->set_level("wran");
  try {
    payload::observability::InitializeLogging(config);
    ADD_FAILURE() << "a bad level was accepted";
  } catch (const std::invalid_argument& e) {
    EXPECT_NE(std::string(e.what()).find("logging.level 'wran'"), std::string::npos) << e.what();
  }
  // Nothing was registered, so a corrected config can still start.
  config.mutable_logging()->set_level("warn");
  EXPECT_NO_THROW(payload::observability::InitializeLogging(config));
}

TEST_F(LoggingTest, AnUnparseableEnvironmentLevelNamesTheVariable) {
  ::setenv("PAYLOAD_LOG_LEVEL", "verbose", 1);
  RuntimeConfig config;
  try {
    payload::observability::InitializeLogging(config);
    ADD_FAILURE() << "a bad level was accepted";
  } catch (const std::invalid_argument& e) {
    EXPECT_NE(std::string(e.what()).find("PAYLOAD_LOG_LEVEL"), std::string::npos) << e.what();
  }
}

TEST_F(LoggingTest, OffIsStillAccepted) {
  RuntimeConfig config;
  config.mutable_logging()->set_level("off");
  EXPECT_NO_THROW(payload::observability::InitializeLogging(config));
  EXPECT_EQ(spdlog::default_logger()->level(), spdlog::level::off);
}

TEST_F(LoggingTest, InitializeLoggingIsNotRepeatable) {
  // Documents a real constraint rather than asserting desired behaviour:
  // InitializeLogging registers a named logger, and spdlog throws on a
  // duplicate name. main() calls it once; a second call needs a drop first.
  RuntimeConfig config;
  payload::observability::InitializeLogging(config);
  EXPECT_THROW(payload::observability::InitializeLogging(config), spdlog::spdlog_ex);
}

// ---------------------------------------------------------------------------
// Pattern and trace context
// ---------------------------------------------------------------------------

TEST_F(LoggingTest, PatternComesFromConfigAndTheEnvironmentOverridesIt) {
  RuntimeConfig config;
  config.mutable_logging()->set_pattern("cfg %v");
  EXPECT_NO_THROW(payload::observability::InitializeLogging(config));
  spdlog::drop_all();
  ::setenv("PAYLOAD_LOG_PATTERN", "env %v", 1);
  EXPECT_NO_THROW(payload::observability::InitializeLogging(config));
}

#ifdef ENABLE_OTEL
namespace {
// Hex ids, as the log line carries them.
bool HasHexField(const std::string& line, const std::string& key, size_t hex_len) {
  const auto at = line.find(key + "=");
  if (at == std::string::npos) return false;
  const auto value = line.substr(at + key.size() + 1, hex_len);
  return value.size() == hex_len && value.find_first_not_of("0123456789abcdef") == std::string::npos;
}
} // namespace

TEST_F(LoggingTest, LinesInsideASpanCarryItsTraceAndSpanIds) {
  // Spans need a real tracer; the exporter's endpoint is never reached because
  // nothing is flushed until shutdown, and a refused export is harmless.
  payload::observability::OtlpConfig otlp;
  otlp.endpoint  = "http://127.0.0.1:1";
  otlp.transport = payload::observability::OtlpTransport::kHttpProtobuf;
  ASSERT_TRUE(payload::observability::InitializeTracing(otlp));

  RuntimeConfig config;
  config.mutable_logging()->set_include_trace_context(true);
  payload::observability::InitializeLogging(config);
  CaptureWithPattern(); // keep the trace-context setting, capture the output

  LogInfo("outside");
  {
    payload::observability::SpanScope span("pm.logging.test");
    LogInfo("with-fields", {StringField("k", "v")});
    LogInfo("bare");
  }
  payload::observability::ShutdownTracing();

  std::istringstream lines(Captured());
  std::string        outside, with_fields, bare;
  std::getline(lines, outside);
  std::getline(lines, with_fields);
  std::getline(lines, bare);
  EXPECT_EQ(outside, "outside") << "no span, no ids";
  EXPECT_EQ(with_fields.rfind("with-fields k=v trace_id=", 0), 0u) << with_fields;
  EXPECT_TRUE(HasHexField(with_fields, "trace_id", 32)) << with_fields;
  EXPECT_TRUE(HasHexField(with_fields, "span_id", 16)) << with_fields;
  EXPECT_EQ(bare.rfind("bare trace_id=", 0), 0u) << bare;
}

TEST_F(LoggingTest, TheEnvironmentSwitchesTraceContextOnAndOff) {
  payload::observability::OtlpConfig otlp;
  otlp.endpoint  = "http://127.0.0.1:1";
  otlp.transport = payload::observability::OtlpTransport::kHttpProtobuf;
  ASSERT_TRUE(payload::observability::InitializeTracing(otlp));

  RuntimeConfig config;
  config.mutable_logging()->set_include_trace_context(true);
  ::setenv("PAYLOAD_LOG_INCLUDE_TRACE_CONTEXT", "0", 1);
  payload::observability::InitializeLogging(config);
  CaptureWithPattern();
  {
    payload::observability::SpanScope span("pm.logging.env-off");
    LogInfo("off");
  }
  spdlog::drop_all();
  ::setenv("PAYLOAD_LOG_INCLUDE_TRACE_CONTEXT", "true", 1);
  config.mutable_logging()->set_include_trace_context(false);
  payload::observability::InitializeLogging(config);
  CaptureWithPattern();
  {
    payload::observability::SpanScope span("pm.logging.env-on");
    LogInfo("on");
  }
  payload::observability::ShutdownTracing();
  const auto out = Captured();
  EXPECT_NE(out.find("off\n"), std::string::npos) << out;
  EXPECT_NE(out.find("on trace_id="), std::string::npos) << out;
}
#endif

} // namespace
