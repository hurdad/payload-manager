#include "time.hpp"

#include <limits>
#include <string>

#include "internal/util/errors.hpp"

namespace payload::util {

TimePoint Now() {
  return Clock::now();
}

google::protobuf::Timestamp ToProto(TimePoint tp) {
  auto sec   = std::chrono::time_point_cast<std::chrono::seconds>(tp);
  auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(tp - sec);

  google::protobuf::Timestamp ts;
  ts.set_seconds(sec.time_since_epoch().count());
  ts.set_nanos(static_cast<int32_t>(nanos.count()));
  return ts;
}

// A Timestamp from a client is two unchecked integers. Converted blindly, a
// year past 2262 overflowed the clock's signed 64-bit nanosecond count
// (undefined behaviour, in practice a wrapped time), and one before 1970 came
// out of ToUnixMillis as a number near 2^64. Nothing here stores a time before
// the epoch, so that end is refused too rather than given a meaning.
TimePoint FromProto(const google::protobuf::Timestamp& ts) {
  // The last whole second the clock can hold, less one so that adding the
  // nanoseconds cannot overflow either.
  static constexpr int64_t kMaxSeconds =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::nanoseconds(std::numeric_limits<int64_t>::max())).count() - 1;

  if (ts.nanos() < 0 || ts.nanos() > 999'999'999) {
    throw InvalidArgument("timestamp nanos " + std::to_string(ts.nanos()) + " is outside 0..999999999");
  }
  if (ts.seconds() < 0) {
    throw InvalidArgument("timestamp " + std::to_string(ts.seconds()) + "s is before 1970-01-01, which is not supported");
  }
  if (ts.seconds() > kMaxSeconds) {
    throw InvalidArgument("timestamp " + std::to_string(ts.seconds()) + "s is too far in the future (the latest supported is in the year 2262)");
  }
  return TimePoint{std::chrono::duration_cast<TimePoint::duration>(std::chrono::seconds(ts.seconds()) + std::chrono::nanoseconds(ts.nanos()))};
}

uint64_t ToUnixMillis(TimePoint tp) {
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch()).count();
  return ms < 0 ? 0 : static_cast<uint64_t>(ms); // never a wrapped negative
}

} // namespace payload::util
