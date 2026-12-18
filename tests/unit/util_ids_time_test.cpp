// util::GenerateUUID, the id-for-logging helper, and Timestamp conversion.

#include <gtest/gtest.h>

#include <limits>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "internal/util/errors.hpp"
#include "internal/util/time.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::util::GenerateUUID;
using payload::util::UUID;

TEST(GenerateUuid, IsVersion4Variant1) {
  for (int i = 0; i < 1000; ++i) {
    const UUID id = GenerateUUID();
    EXPECT_EQ(id[6] >> 4, 0x4) << payload::util::ToString(id);
    EXPECT_EQ(id[8] >> 6, 0x2) << payload::util::ToString(id);
  }
}

TEST(GenerateUuid, EveryRandomBitVaries) {
  // 122 bits come from the OS. Over a few thousand ids each of them must have
  // been seen both set and clear; a generator stuck on a narrow seed, or one
  // that fills only part of the id, fails this.
  UUID seen_set{}, seen_clear{};
  for (int i = 0; i < 4096; ++i) {
    const UUID id = GenerateUUID();
    for (size_t b = 0; b < id.size(); ++b) {
      seen_set[b] |= id[b];
      seen_clear[b] |= static_cast<uint8_t>(~id[b]);
    }
  }
  for (size_t b = 0; b < seen_set.size(); ++b) {
    const uint8_t fixed = b == 6 ? 0xf0 : (b == 8 ? 0xc0 : 0x00); // version and variant bits
    EXPECT_EQ(seen_set[b] | fixed, 0xff) << "byte " << b << " has a bit that was never set";
    EXPECT_EQ(seen_clear[b] | fixed, 0xff) << "byte " << b << " has a bit that was never clear";
  }
}

TEST(GenerateUuid, ThreadsStartedTogetherDoNotMintTheSameIds) {
  // The old generator was a thread_local Mersenne Twister seeded with one
  // 32-bit value per thread: two threads that drew the same seed produced
  // the same ids, in the same order, for as long as they lived. This cannot
  // show that directly (the collision was a 2^-32 event per pair), but it
  // does hold every thread's first ids to being distinct.
  constexpr int                  kThreads = 32;
  constexpr int                  kEach    = 2000;
  std::vector<std::vector<UUID>> minted(kThreads);
  {
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        minted[t].reserve(kEach);
        for (int i = 0; i < kEach; ++i) minted[t].push_back(GenerateUUID());
      });
    }
    for (auto& th : threads) th.join();
  }
  std::set<UUID> all;
  for (const auto& ids : minted) all.insert(ids.begin(), ids.end());
  EXPECT_EQ(all.size(), static_cast<size_t>(kThreads) * kEach);
}

TEST(PayloadIdForLog, A16ByteIdIsItsUuidAndAnythingElseIsAShortPlaceholder) {
  const UUID uuid = GenerateUUID();
  EXPECT_EQ(payload::util::PayloadIdForLog(payload::util::ToProto(uuid)), payload::util::ToString(uuid));
  EXPECT_EQ(payload::util::PayloadIdForLog(payload::util::ToProto(uuid)), payload::util::PayloadIdToHex(payload::util::ToProto(uuid)));

  payload::manager::v1::PayloadID forged;
  forged.set_value("x\n2026-01-01T00:00:00 [error] forged admin=true");
  EXPECT_EQ(payload::util::PayloadIdForLog(forged), "<invalid id, 47 bytes>");

  payload::manager::v1::PayloadID huge;
  huge.set_value(std::string(8 * 1024 * 1024, 'A'));
  EXPECT_EQ(payload::util::PayloadIdForLog(huge), "<invalid id, 8388608 bytes>");

  payload::manager::v1::PayloadID empty;
  EXPECT_EQ(payload::util::PayloadIdForLog(empty), "<invalid id, 0 bytes>");
}

// ---------------------------------------------------------------------------
// Timestamps from a client
// ---------------------------------------------------------------------------

google::protobuf::Timestamp Ts(int64_t seconds, int32_t nanos = 0) {
  google::protobuf::Timestamp ts;
  ts.set_seconds(seconds);
  ts.set_nanos(nanos);
  return ts;
}

TEST(TimestampFromProto, RoundTripsOrdinaryTimes) {
  for (const auto& ts : {Ts(0), Ts(1), Ts(1'700'000'000, 123'456'789), Ts(4'102'444'800, 999'999'999)}) {
    const auto back = payload::util::ToProto(payload::util::FromProto(ts));
    EXPECT_EQ(back.seconds(), ts.seconds());
    EXPECT_EQ(back.nanos(), ts.nanos());
  }
  EXPECT_EQ(payload::util::ToUnixMillis(payload::util::FromProto(Ts(1'700'000'000, 5'000'000))), 1'700'000'000'005ull);
}

TEST(TimestampFromProto, RefusesWhatTheClockCannotHold) {
  using payload::util::FromProto;
  using payload::util::InvalidArgument;
  // Past 2262 the nanosecond count overflows int64; it used to wrap.
  EXPECT_THROW((void)FromProto(Ts(9'223'372'037)), InvalidArgument);
  EXPECT_THROW((void)FromProto(Ts(253'402'300'799)), InvalidArgument) << "9999-12-31, the proto maximum";
  EXPECT_THROW((void)FromProto(Ts(std::numeric_limits<int64_t>::max())), InvalidArgument);
  // Before 1970 came out of ToUnixMillis as a number near 2^64.
  EXPECT_THROW((void)FromProto(Ts(-1)), InvalidArgument);
  EXPECT_THROW((void)FromProto(Ts(std::numeric_limits<int64_t>::min())), InvalidArgument);
  // nanos is 0..999999999 by definition.
  EXPECT_THROW((void)FromProto(Ts(1, -1)), InvalidArgument);
  EXPECT_THROW((void)FromProto(Ts(1, 1'000'000'000)), InvalidArgument);
  EXPECT_THROW((void)FromProto(Ts(1, std::numeric_limits<int32_t>::min())), InvalidArgument);
  // The last second that fits is accepted.
  EXPECT_NO_THROW((void)FromProto(Ts(9'223'372'035, 999'999'999)));
}

TEST(ToUnixMillis, ATimeBeforeTheEpochIsZeroNotHuge) {
  EXPECT_EQ(payload::util::ToUnixMillis(payload::util::TimePoint{} - std::chrono::seconds(5)), 0u);
  EXPECT_EQ(payload::util::ToUnixMillis(payload::util::TimePoint{}), 0u);
}

} // namespace
