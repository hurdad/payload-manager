// factory::Build: what the service is assembled from its config.
//
// Most of this is wiring the rest of the suite covers piece by piece. What only
// Build decides, and what this checks:
//   - an unserviceable ring configuration is refused before anything is made;
//   - a RAM capacity larger than the tmpfs behind /dev/shm is clamped, so an
//     allocation the medium cannot hold is refused instead of SIGBUSing the
//     producer that writes it;
//   - shm segments a previous process left behind are reclaimed at startup;
//   - with Postgres, a second instance on the same database is refused.

#include "internal/factory.hpp"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>

#include "internal/storage/ram/ram_arrow_store.hpp"
#include "payload/manager/services/v1/payload_catalog_service.grpc.pb.h"
#include "payload/manager/v1.hpp"

#if PAYLOAD_DB_POSTGRES
#include <pqxx/pqxx>
#endif

namespace {

using payload::runtime::config::RuntimeConfig;
namespace v1 = payload::manager::v1;

std::string Prefix(const std::string& tag) {
  return "pmtest-factory-" + tag + "-" + std::to_string(::getpid());
}

RuntimeConfig MemoryConfig(const std::string& tag) {
  RuntimeConfig config;
  config.mutable_database()->mutable_memory();
  config.mutable_storage()->mutable_ram()->set_shm_prefix(Prefix(tag));
  config.mutable_storage()->mutable_ram()->set_capacity_bytes(1 << 20);
  config.mutable_spill_workers()->set_threads(1);
  return config;
}

v1::PayloadCatalogService::Service* Catalog(payload::factory::Application& app) {
  for (auto& s : app.grpc_services) {
    if (auto* c = dynamic_cast<v1::PayloadCatalogService::Service*>(s.get())) return c;
  }
  return nullptr;
}

grpc::Status Allocate(payload::factory::Application& app, uint64_t bytes) {
  grpc::ServerContext         ctx;
  v1::AllocatePayloadRequest  req;
  v1::AllocatePayloadResponse resp;
  req.set_size_bytes(bytes);
  req.set_preferred_tier(v1::TIER_RAM);
  return Catalog(app)->AllocatePayload(&ctx, &req, &resp);
}

} // namespace

TEST(FactoryBuild, AMemoryCatalogBuildsEveryService) {
  auto app = payload::factory::Build(MemoryConfig("memory"));
  EXPECT_GE(app.grpc_services.size(), 4u);
  ASSERT_NE(Catalog(app), nullptr);
  EXPECT_TRUE(Allocate(app, 4096).ok());
}

TEST(FactoryBuild, NoDatabaseFallsBackToMemory) {
  auto config = MemoryConfig("nodb");
  config.clear_database();
  config.set_default_payload_ttl_ms(60'000);
  config.mutable_storage()->mutable_ram()->set_eviction_high_water_pct(90);
  auto app = payload::factory::Build(config);
  EXPECT_TRUE(Allocate(app, 4096).ok());
}

TEST(FactoryBuild, RingsThatCannotFitInShmAreRefusedUpFront) {
  const auto shm = payload::storage::RamArrowStore::ShmTotalBytes();
  if (!shm) GTEST_SKIP() << "no /dev/shm to measure";
  auto  config = MemoryConfig("ring-too-big");
  auto* ring   = config.mutable_storage()->mutable_ring()->add_rings();
  ring->set_ring_id("huge");
  ring->set_n_slots(16);
  ring->set_slot_size_bytes(*shm / 8); // twice the tmpfs
  ring->set_shm_prefix(Prefix("ring-too-big-slots"));
  try {
    (void)payload::factory::Build(config);
    FAIL() << "expected Build to refuse the ring";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("ring tier requires"), std::string::npos) << e.what();
  }
  EXPECT_FALSE(std::filesystem::exists("/dev/shm/" + Prefix("ring-too-big-slots") + "-ring-huge-slot0")) << "nothing may be allocated first";
}

// A ring with n_slots left out gets four slots (RingTierManager::Build). The
// budget multiplied the raw 0, so such a ring was counted as taking nothing:
// it passed this check whatever its slot size.
TEST(FactoryBuild, ARingWithNoSlotCountIsBudgetedAtItsDefaultSlots) {
  const auto shm = payload::storage::RamArrowStore::ShmTotalBytes();
  if (!shm) GTEST_SKIP() << "no /dev/shm to measure";
  auto  config = MemoryConfig("ring-default-slots");
  auto* ring   = config.mutable_storage()->mutable_ring()->add_rings();
  ring->set_ring_id("unsized");
  ring->set_slot_size_bytes(*shm / 3); // four of them are 4/3 of the tmpfs
  ring->set_shm_prefix(Prefix("ring-default-slots-slots"));
  try {
    (void)payload::factory::Build(config);
    FAIL() << "expected Build to refuse the ring";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("ring tier requires"), std::string::npos) << e.what();
  }
  EXPECT_FALSE(std::filesystem::exists("/dev/shm/" + Prefix("ring-default-slots-slots") + "-ring-unsized-slot0")) << "nothing may be allocated first";
}

TEST(FactoryBuild, RamCapacityBeyondTheTmpfsIsClamped) {
  const auto shm = payload::storage::RamArrowStore::ShmTotalBytes();
  if (!shm) GTEST_SKIP() << "no /dev/shm to measure";
  auto config = MemoryConfig("clamp");
  config.mutable_storage()->mutable_ram()->set_capacity_bytes(*shm * 4);
  auto app = payload::factory::Build(config);
  // Unclamped, this would be accepted (the segment is sparse) and the first
  // write past the tmpfs would SIGBUS the producer.
  const auto status = Allocate(app, *shm + 4096);
  EXPECT_FALSE(status.ok()) << "an allocation larger than /dev/shm was accepted";
  EXPECT_TRUE(Allocate(app, 4096).ok());
}

TEST(FactoryBuild, OrphanedShmSegmentsAreReclaimedAtStartup) {
  const auto prefix = Prefix("orphan");
  // Named as the RAM store names a payload's segment, <prefix>-<uuid>: the
  // sweep takes nothing else, so that it cannot take a neighbour's.
  const auto name = prefix + "-0193f1c2-7a3b-7c4d-8e5f-60718293a4b5";
  const int  fd   = ::shm_open(("/" + name).c_str(), O_CREAT | O_RDWR, 0600);
  ASSERT_GE(fd, 0);
  ::close(fd);
  ASSERT_TRUE(std::filesystem::exists("/dev/shm/" + name));

  auto config = MemoryConfig("orphan");
  auto app    = payload::factory::Build(config);
  EXPECT_FALSE(std::filesystem::exists("/dev/shm/" + name)) << "a segment no record refers to was left behind";
}

#if PAYLOAD_DB_POSTGRES
TEST(FactoryBuild, ASecondInstanceOnTheSameDatabaseIsRefused) {
  const char* uri = std::getenv("PAYLOAD_TEST_POSTGRES_URI");
  if (uri == nullptr || *uri == '\0') GTEST_SKIP() << "PAYLOAD_TEST_POSTGRES_URI not set";

  auto config = MemoryConfig("postgres");
  config.mutable_database()->mutable_postgres()->set_connection_uri(uri);
  config.mutable_database()->mutable_postgres()->set_max_connections(2);
  constexpr int64_t kLockId = 0x5041594C4F414400LL; // factory.cpp's single-instance lock

  // Another session holding the lock stands in for a running payload-manager.
  // This comes first: once Build succeeds, this process holds the lock for
  // the rest of its life, as the service does.
  {
    pqxx::connection     other(uri);
    pqxx::nontransaction ntx(other);
    ASSERT_TRUE(ntx.exec("SELECT pg_try_advisory_lock($1);", pqxx::params{kLockId})[0][0].as<bool>());
    try {
      (void)payload::factory::Build(config);
      FAIL() << "expected Build to refuse a second instance";
    } catch (const std::runtime_error& e) {
      EXPECT_NE(std::string(e.what()).find("another instance"), std::string::npos) << e.what();
    }
  } // the other session closes, releasing its lock

  auto app = payload::factory::Build(config);
  EXPECT_TRUE(Allocate(app, 4096).ok());

  pqxx::connection     later(uri);
  pqxx::nontransaction ntx(later);
  EXPECT_FALSE(ntx.exec("SELECT pg_try_advisory_lock($1);", pqxx::params{kLockId})[0][0].as<bool>())
      << "the running instance must hold the lock against the next one";
}
#endif
