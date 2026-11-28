// The disk store's fsync path, and the temporary files a crashed write leaves.

#include <arrow/buffer.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "internal/storage/disk/disk_arrow_store.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(DiskArrowStore, TheDiskStoreRemovesTmpFilesACrashLeft) {
  const auto root = std::filesystem::temp_directory_path() / ("disk-store-fsync-" + payload::util::ToString(payload::util::GenerateUUID()));
  std::filesystem::create_directories(root);
  std::ofstream(root / "leftover.bin.tmp") << "partial";
  std::ofstream(root / "kept.bin") << "whole";

  payload::storage::DiskArrowStore store(root, TIER_DISK_HOT, {}, /*fsync=*/true);
  EXPECT_FALSE(std::filesystem::exists(root / "leftover.bin.tmp"));
  EXPECT_TRUE(std::filesystem::exists(root / "kept.bin"));

  PayloadID id  = payload::util::ToProto(payload::util::GenerateUUID());
  auto      buf = std::shared_ptr<arrow::Buffer>(*arrow::AllocateBuffer(100000));
  std::memset(buf->mutable_data(), 7, 100000);
  store.Write(id, buf, /*fsync=*/false); // the tier's setting syncs it regardless
  EXPECT_NO_THROW(store.Sync(id));
  const auto back = store.Read(id);
  ASSERT_EQ(back->size(), 100000);
  EXPECT_EQ(back->data()[99999], 7);
  for (const auto& e : std::filesystem::directory_iterator(root)) {
    EXPECT_NE(e.path().extension(), ".tmp") << e.path();
  }
  std::filesystem::remove_all(root);
}

} // namespace
