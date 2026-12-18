/*
  Tests for RamArrowStore::PurgeOrphans.

  A crashed or killed container leaves its /dev/shm/<prefix>-* segments behind.
  Nothing in this process's accounting knows about them, so it keeps accepting
  allocations until the tmpfs is full — at which point shm_open, ftruncate and
  mmap all still succeed (metadata and address space only) and the *producer*
  takes SIGBUS on its first write. Downstream observed 7.7G/7.7G with 10,329
  orphans before this sweep existed.

  Each test uses a unique shm prefix so concurrent runs cannot collide, and
  cleans up after itself.
*/

#include <arrow/buffer.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cctype>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "internal/storage/ram/ram_arrow_store.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::storage::RamArrowStore;

// Unique per test so parallel ctest jobs do not fight over /dev/shm.
std::string UniquePrefix(const std::string& tag) {
  return "pmtest-" + tag + "-" + std::to_string(::getpid());
}

// Creates a segment directly, as a crashed previous process would have left it.
void CreateStraySegment(const std::string& prefix, const std::string& uuid_hex, size_t bytes = 64) {
  const std::string name = "/" + prefix + "-" + uuid_hex;
  const int         fd   = shm_open(name.c_str(), O_CREAT | O_RDWR, 0600);
  ASSERT_GE(fd, 0) << "failed to create stray segment " << name;
  ASSERT_EQ(ftruncate(fd, static_cast<off_t>(bytes)), 0);
  close(fd);
}

bool SegmentExists(const std::string& prefix, const std::string& uuid_hex) {
  return std::filesystem::exists("/dev/shm/" + prefix + "-" + uuid_hex);
}

void UnlinkIfPresent(const std::string& prefix, const std::string& uuid_hex) {
  shm_unlink(("/" + prefix + "-" + uuid_hex).c_str());
}

} // namespace

TEST(RamOrphanPurge, RemovesSegmentsWithNoRepositoryRecord) {
  const auto    prefix = UniquePrefix("orphans");
  RamArrowStore store(prefix);

  const auto live_uuid  = payload::util::ToString(payload::util::GenerateUUID());
  const auto orphan_one = payload::util::ToString(payload::util::GenerateUUID());
  const auto orphan_two = payload::util::ToString(payload::util::GenerateUUID());

  CreateStraySegment(prefix, live_uuid);
  CreateStraySegment(prefix, orphan_one);
  CreateStraySegment(prefix, orphan_two);
  ASSERT_TRUE(SegmentExists(prefix, orphan_one));

  const std::unordered_set<std::string> known{live_uuid};
  EXPECT_EQ(store.PurgeOrphans(known), 2u);

  EXPECT_TRUE(SegmentExists(prefix, live_uuid)) << "a payload the repository knows about must survive";
  EXPECT_FALSE(SegmentExists(prefix, orphan_one));
  EXPECT_FALSE(SegmentExists(prefix, orphan_two));

  UnlinkIfPresent(prefix, live_uuid);
}

TEST(RamOrphanPurge, LeavesOtherPrefixesAlone) {
  const auto    ours   = UniquePrefix("mine");
  const auto    theirs = UniquePrefix("theirs");
  RamArrowStore store(ours);

  const auto uuid = payload::util::ToString(payload::util::GenerateUUID());
  CreateStraySegment(ours, uuid);
  CreateStraySegment(theirs, uuid);

  EXPECT_EQ(store.PurgeOrphans({}), 1u) << "only segments carrying our prefix may be touched";
  EXPECT_FALSE(SegmentExists(ours, uuid));
  EXPECT_TRUE(SegmentExists(theirs, uuid)) << "another service's segments must not be reclaimed";

  UnlinkIfPresent(theirs, uuid);
}

TEST(RamOrphanPurge, OnlyExactPayloadNamesAreReclaimed) {
  // "<prefix>-" also begins the names of this prefix's ring slots and of
  // every segment of an instance whose prefix is "<prefix>-b". The sweep used
  // to take all of them: a second instance lost its live payloads and ring
  // slots whenever the first one started.
  const auto    prefix = UniquePrefix("exact");
  RamArrowStore store(prefix);

  const auto  orphan    = payload::util::ToString(payload::util::GenerateUUID());
  const auto  neighbour = payload::util::ToString(payload::util::GenerateUUID());
  std::string upper     = payload::util::ToString(payload::util::GenerateUUID());
  for (auto& c : upper) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));

  const std::vector<std::string> not_ours{
      "b-" + neighbour,     // a payload of the instance with prefix "<prefix>-b"
      "b-ring-cam0-slot0",  // and one of its ring slots
      "ring-cam0-slot0",    // a ring slot of this prefix
      "ring-" + neighbour,  // a ring whose id happens to be a UUID
      orphan + "-extra",    // a UUID and then more
      orphan.substr(0, 35), // one character short
      upper,                // not how this service writes a UUID
      "lockfile",
  };
  CreateStraySegment(prefix, orphan);
  for (const auto& suffix : not_ours) CreateStraySegment(prefix, suffix);

  EXPECT_EQ(store.PurgeOrphans({}), 1u) << "only <prefix>-<uuid> is a payload segment";
  EXPECT_FALSE(SegmentExists(prefix, orphan));
  for (const auto& suffix : not_ours) {
    EXPECT_TRUE(SegmentExists(prefix, suffix)) << prefix << "-" << suffix << " is not this sweep's to remove";
    UnlinkIfPresent(prefix, suffix);
  }
}

TEST(RamOrphanPurge, EmptyKnownSetPurgesEverythingOfOurs) {
  // This is the in-memory repository case: the repo is empty at startup, so by
  // definition every surviving segment is an orphan.
  const auto    prefix = UniquePrefix("allorphans");
  RamArrowStore store(prefix);

  for (int i = 0; i < 5; ++i) {
    CreateStraySegment(prefix, payload::util::ToString(payload::util::GenerateUUID()));
  }

  EXPECT_EQ(store.PurgeOrphans({}), 5u);
}

TEST(RamOrphanPurge, IsSafeWhenNothingMatches) {
  const auto    prefix = UniquePrefix("empty");
  RamArrowStore store(prefix);
  EXPECT_EQ(store.PurgeOrphans({}), 0u) << "a sweep with no matching segments must be a no-op";
}

TEST(RamOrphanPurge, DropsCachedBuffersForPurgedPayloads) {
  const auto    prefix = UniquePrefix("cache");
  RamArrowStore store(prefix);

  const auto uuid = payload::util::GenerateUUID();
  const auto id   = payload::util::ToProto(uuid);
  const auto hex  = payload::util::ToString(uuid);

  // Allocate through the store so the buffer is cached internally.
  auto buf = store.Allocate(id, 128);
  ASSERT_NE(buf, nullptr);
  ASSERT_TRUE(SegmentExists(prefix, hex));

  // Repository knows nothing about it, so the sweep should reclaim it and
  // forget the cached mapping rather than serve a dangling entry from Read().
  EXPECT_EQ(store.PurgeOrphans({}), 1u);
  EXPECT_FALSE(SegmentExists(prefix, hex));
  EXPECT_THROW((void)store.Read(id), std::runtime_error) << "Read must not return a buffer for a purged payload";
}

// ---------------------------------------------------------------------------
// Live tmpfs accounting.
//
// The configured capacity only bounds what this process handed out. Anything
// else on the same /dev/shm consumes it invisibly, so admission control needs
// the real free space too.
// ---------------------------------------------------------------------------

TEST(RamShmSpace, ReportsTmpfsTotalAndAvailable) {
  const auto total = RamArrowStore::ShmTotalBytes();
  ASSERT_TRUE(total.has_value()) << "/dev/shm must be statvfs-able in the test environment";
  EXPECT_GT(*total, 0u);

  RamArrowStore store(UniquePrefix("space"));
  const auto    avail = store.AvailableBytes();
  ASSERT_TRUE(avail.has_value());
  EXPECT_LE(*avail, *total) << "free space cannot exceed the filesystem size";
}

TEST(RamShmSpace, AvailableDropsAfterAllocating) {
  const auto    prefix = UniquePrefix("consume");
  RamArrowStore store(prefix);

  const auto before = store.AvailableBytes();
  ASSERT_TRUE(before.has_value());

  // Large enough to exceed the 100 ms cache's granularity in bytes.
  constexpr uint64_t kChunk = 16ull * 1024 * 1024;
  if (*before < kChunk * 2) {
    GTEST_SKIP() << "not enough free space in /dev/shm to exercise this";
  }

  const auto uuid = payload::util::GenerateUUID();
  auto       buf  = store.Allocate(payload::util::ToProto(uuid), kChunk);
  ASSERT_NE(buf, nullptr);
  // Touch the pages: tmpfs only accounts for what is actually faulted in.
  std::memset(buf->mutable_data(), 1, kChunk);

  // Defeat the 100 ms cache.
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  const auto after = store.AvailableBytes();
  ASSERT_TRUE(after.has_value());
  EXPECT_LT(*after, *before) << "writing into a segment must reduce reported free space";

  buf.reset();
  UnlinkIfPresent(prefix, payload::util::ToString(uuid));
}

TEST(RamShmSpace, AvailableIsCachedWithinTheTtl) {
  RamArrowStore store(UniquePrefix("cachettl"));
  const auto    first = store.AvailableBytes();
  const auto    again = store.AvailableBytes();
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(again.has_value());
  EXPECT_EQ(*first, *again) << "two reads inside the TTL must come from the cache";
}

// ---------------------------------------------------------------------------
// Creating a segment
// ---------------------------------------------------------------------------

namespace {

std::string ReadSegment(const std::string& prefix, const std::string& uuid_hex, size_t bytes) {
  const int fd = shm_open(("/" + prefix + "-" + uuid_hex).c_str(), O_RDONLY, 0);
  if (fd < 0) return "<missing>";
  std::string out(bytes, '\0');
  const auto  n = ::pread(fd, out.data(), bytes, 0);
  close(fd);
  out.resize(n < 0 ? 0 : static_cast<size_t>(n));
  return out;
}

} // namespace

TEST(RamSegmentCreate, AllocateNeverReusesAnExistingSegment) {
  // An id that already has a segment must fail, and fail without touching it.
  // Without O_EXCL the second Allocate truncated the first payload's segment
  // in place and handed it out again.
  const auto    prefix = UniquePrefix("excl");
  RamArrowStore store(prefix);
  const auto    uuid = payload::util::GenerateUUID();
  const auto    id   = payload::util::ToProto(uuid);
  const auto    hex  = payload::util::ToString(uuid);

  auto first = store.Allocate(id, 4096);
  std::memset(first->mutable_data(), 'x', 4096);

  EXPECT_THROW((void)store.Allocate(id, 64), std::runtime_error);

  EXPECT_EQ(std::filesystem::file_size("/dev/shm/" + prefix + "-" + hex), 4096u) << "the live segment was resized";
  EXPECT_EQ(ReadSegment(prefix, hex, 4096), std::string(4096, 'x')) << "the live segment was overwritten";
  EXPECT_EQ(store.Read(id)->size(), 4096) << "and the store still serves the first one";

  // A segment some other process left under the name is refused the same way.
  const auto stray = payload::util::GenerateUUID();
  CreateStraySegment(prefix, payload::util::ToString(stray), 128);
  EXPECT_THROW((void)store.Allocate(payload::util::ToProto(stray), 64), std::runtime_error);
  EXPECT_EQ(std::filesystem::file_size("/dev/shm/" + prefix + "-" + payload::util::ToString(stray)), 128u);

  store.Remove(id);
  UnlinkIfPresent(prefix, payload::util::ToString(stray));
}

TEST(RamSegmentCreate, WriteReplacesALeftoverWithoutTruncatingIt) {
  // A payload promoted back into RAM can find a copy an interrupted earlier
  // move left behind. It gets a new segment; whoever still maps the old one
  // keeps its pages instead of having them truncated underneath.
  const auto    prefix = UniquePrefix("replace");
  RamArrowStore store(prefix);
  const auto    uuid = payload::util::GenerateUUID();
  const auto    id   = payload::util::ToProto(uuid);
  const auto    hex  = payload::util::ToString(uuid);

  CreateStraySegment(prefix, hex, 8192);
  const int old_fd = shm_open(("/" + prefix + "-" + hex).c_str(), O_RDWR, 0);
  ASSERT_GE(old_fd, 0);
  void* old_map = mmap(nullptr, 8192, PROT_READ | PROT_WRITE, MAP_SHARED, old_fd, 0);
  ASSERT_NE(old_map, MAP_FAILED);
  std::memset(old_map, 'o', 8192);

  auto fresh = arrow::AllocateBuffer(100).ValueOrDie();
  std::memset(fresh->mutable_data(), 'n', 100);
  store.Write(id, std::shared_ptr<arrow::Buffer>(std::move(fresh)), /*fsync=*/false);

  EXPECT_EQ(ReadSegment(prefix, hex, 8192), std::string(100, 'n')) << "the name now holds the promoted bytes";
  EXPECT_EQ(static_cast<const char*>(old_map)[8191], 'o') << "the old mapping is intact (reading it would SIGBUS had it been truncated)";
  struct stat st{};
  ASSERT_EQ(fstat(old_fd, &st), 0);
  EXPECT_EQ(st.st_size, 8192) << "the old segment was truncated in place";

  munmap(old_map, 8192);
  close(old_fd);
  store.Remove(id);
}

TEST(RamSegmentCreate, PagesAreReservedAtAllocation) {
  // ftruncate alone reserves nothing: the pages were taken on first touch,
  // and when the tmpfs had none left the touch was a SIGBUS. After Allocate
  // the segment's blocks are already counted against the filesystem.
  const auto    prefix = UniquePrefix("reserve");
  RamArrowStore store(prefix);

  constexpr uint64_t kChunk = 8ull * 1024 * 1024;
  const auto         free   = RamArrowStore::ShmFreeBytes();
  ASSERT_TRUE(free.has_value());
  if (*free < kChunk * 2) GTEST_SKIP() << "not enough free space in /dev/shm to exercise this";

  const auto uuid = payload::util::GenerateUUID();
  auto       buf  = store.Allocate(payload::util::ToProto(uuid), kChunk);
  ASSERT_NE(buf, nullptr);

  struct stat st{};
  ASSERT_EQ(stat(("/dev/shm/" + prefix + "-" + payload::util::ToString(uuid)).c_str(), &st), 0);
  EXPECT_GE(static_cast<uint64_t>(st.st_blocks) * 512u, kChunk) << "no page of the segment has been touched, and all of them must be allocated";
  EXPECT_EQ(buf->data()[kChunk - 1], 0) << "reserved pages read as zeros";

  buf.reset();
  store.Remove(payload::util::ToProto(uuid));
}

TEST(RamSegmentCreate, ASegmentTheTmpfsCannotHoldIsResourceExhausted) {
  // Larger than the whole tmpfs: the kernel refuses the reservation at once,
  // without allocating anything. That used to succeed (a size is only a
  // number to ftruncate) and kill the first writer.
  const auto total = RamArrowStore::ShmTotalBytes();
  ASSERT_TRUE(total.has_value());
  const auto    prefix = UniquePrefix("toolarge");
  RamArrowStore store(prefix);
  const auto    uuid = payload::util::GenerateUUID();
  const auto    id   = payload::util::ToProto(uuid);

  EXPECT_THROW((void)store.Allocate(id, *total + (1ull << 20)), payload::util::ResourceExhausted);
  EXPECT_FALSE(SegmentExists(prefix, payload::util::ToString(uuid))) << "nothing is left behind";
  EXPECT_THROW((void)store.Read(id), std::runtime_error);
}
