// The RAM store keeps no file descriptor per payload.

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "internal/storage/ram/ram_arrow_store.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

int OpenFds() {
  int n = 0;
  for (const auto& e : std::filesystem::directory_iterator("/proc/self/fd")) {
    (void)e;
    ++n;
  }
  return n;
}

TEST(RamArrowStore, TheRamStoreHoldsNoFdPerPayload) {
  payload::storage::RamArrowStore store("ramfdtest");
  std::vector<PayloadID>          ids;
  const int                       before = OpenFds();
  for (int i = 0; i < 200; ++i) {
    PayloadID id = payload::util::ToProto(payload::util::GenerateUUID());
    store.Allocate(id, 4096);
    ids.push_back(id);
  }
  EXPECT_LE(OpenFds(), before + 2);
  // The mappings still work without their fds.
  auto buf = store.Read(ids.front());
  ASSERT_EQ(buf->size(), 4096);
  EXPECT_EQ(buf->data()[0], 0);
  for (const auto& id : ids) store.Remove(id);
}

} // namespace
