// storage.data_mode / data_group: one mode and group on every data file and
// segment the tiers create. Before it, RAM and ring segments were 0666, disk
// files 0600 when allocated there and 0666-minus-umask when spilled there, so
// a client that could map a RAM payload could not open it once it spilled.

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <filesystem>
#include <string>
#include <vector>

#include "internal/ring/ring.hpp"
#include "internal/storage/disk/disk_arrow_store.hpp"
#include "internal/storage/ram/ram_arrow_store.hpp"
#include "internal/storage/storage_factory.hpp"
#include "internal/util/file_mode.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace {

using payload::util::FilePermissions;

mode_t ModeOf(const std::filesystem::path& p) {
  struct stat st{};
  EXPECT_EQ(::stat(p.c_str(), &st), 0) << p;
  return st.st_mode & 0777;
}

gid_t GroupOf(const std::filesystem::path& p) {
  struct stat st{};
  EXPECT_EQ(::stat(p.c_str(), &st), 0) << p;
  return st.st_gid;
}

payload::manager::v1::PayloadID NewId() {
  return payload::util::ToProto(payload::util::GenerateUUID());
}

// A mode no tier uses by default, so a pass cannot be a coincidence.
FilePermissions Configured() {
  return FilePermissions{.mode = 0640, .gid = ::getegid()};
}

class TempDir : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() /
           ("pm_perm_" + std::to_string(::getpid()) + "_" + ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::remove_all(dir_);
  }
  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);
  }
  // Every file in the store's root, after an operation.
  std::vector<std::filesystem::path> Files() const {
    std::vector<std::filesystem::path> out;
    for (const auto& e : std::filesystem::directory_iterator(dir_)) out.push_back(e.path());
    return out;
  }
  std::filesystem::path dir_;
};

} // namespace

TEST(FileMode, ParsesOctalAndRefusesTheRest) {
  EXPECT_EQ(payload::util::ParseOctalMode("", "x"), std::nullopt);
  EXPECT_EQ(payload::util::ParseOctalMode("0640", "x"), mode_t{0640});
  EXPECT_EQ(payload::util::ParseOctalMode("660", "x"), mode_t{0660});
  for (const char* bad : {"0999", "4755", "rw-r-----", "06400", "-640", " 0640"}) {
    EXPECT_THROW(payload::util::ParseOctalMode(bad, "storage.data_mode"), std::runtime_error) << bad;
  }
}

TEST(FileMode, ResolvesGroupsByNumberAndRefusesUnknownNames) {
  EXPECT_EQ(payload::util::ResolveGroup("", "x"), std::nullopt);
  EXPECT_EQ(payload::util::ResolveGroup(std::to_string(::getegid()), "x"), ::getegid());
  EXPECT_THROW(payload::util::ResolveGroup("no-such-group-pm-test", "storage.data_group"), std::runtime_error);
}

TEST(FileMode, TheFactoryReadsItFromConfig) {
  payload::runtime::config::StorageConfig cfg;
  EXPECT_TRUE(payload::storage::StorageFactory::DataPermissions(cfg).empty());
  cfg.set_data_mode("0660");
  cfg.set_data_group(std::to_string(::getegid()));
  const auto p = payload::storage::StorageFactory::DataPermissions(cfg);
  EXPECT_EQ(p.mode, mode_t{0660});
  EXPECT_EQ(p.gid, ::getegid());
  cfg.set_data_mode("rw");
  EXPECT_THROW(payload::storage::StorageFactory::DataPermissions(cfg), std::runtime_error);
}

TEST_F(TempDir, DiskFilesGetTheModeWhetherAllocatedSpilledOrSidecar) {
  payload::storage::DiskArrowStore store(dir_, payload::manager::v1::TIER_DISK_HOT, Configured());

  store.Allocate(NewId(), 16);
  auto buf = *arrow::AllocateBuffer(8);
  store.Write(NewId(), std::shared_ptr<arrow::Buffer>(std::move(buf)), /*fsync=*/false);
  store.WriteSidecar(NewId(), payload::manager::catalog::v1::PayloadArchiveMetadata{});

  const auto files = Files();
  ASSERT_EQ(files.size(), 3u);
  for (const auto& f : files) {
    EXPECT_EQ(ModeOf(f), mode_t{0640}) << f;
    EXPECT_EQ(GroupOf(f), ::getegid()) << f;
  }
}

TEST_F(TempDir, WithoutItAllocatedDiskFilesStayOwnerOnly) {
  payload::storage::DiskArrowStore store(dir_);
  store.Allocate(NewId(), 16);
  ASSERT_EQ(Files().size(), 1u);
  EXPECT_EQ(ModeOf(Files()[0]), mode_t{0600});
}

TEST(DataPermissions, RamSegmentsGetTheMode) {
  const std::string               prefix = "pmtest-perm-" + std::to_string(::getpid());
  payload::storage::RamArrowStore configured(prefix, Configured());
  payload::storage::RamArrowStore historic(prefix + "h");
  const auto                      a = NewId();
  const auto                      b = NewId();
  configured.Allocate(a, 64);
  historic.Allocate(b, 64);
  EXPECT_EQ(ModeOf("/dev/shm" + configured.ShmName(a)), mode_t{0640});
  EXPECT_EQ(ModeOf("/dev/shm" + historic.ShmName(b)), mode_t{0666}) << "unset must keep the historic mode";
  configured.Remove(a);
  historic.Remove(b);
}

TEST(DataPermissions, RingSlotsGetTheMode) {
  payload::ring::Ring::Config cfg{
      .ring_id         = "perm",
      .n_slots         = 2,
      .slot_size_bytes = 4096,
      .shm_prefix      = "pmtest-ringperm-" + std::to_string(::getpid()),
  };
  cfg.data_permissions = Configured();
  {
    payload::ring::Ring ring(cfg);
    for (int i = 0; i < 2; ++i) {
      EXPECT_EQ(ModeOf("/dev/shm/" + cfg.shm_prefix + "-ring-perm-slot" + std::to_string(i)), mode_t{0640});
    }
  }
}
