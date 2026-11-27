#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <stdexcept>
#include <thread>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::core::PayloadManager;
using payload::lease::LeaseManager;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_RAM;

class SimpleStorageBackend final : public payload::storage::StorageBackend {
 public:
  explicit SimpleStorageBackend(payload::manager::v1::Tier tier) : tier_(tier) {
  }

  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) override {
    auto result = arrow::AllocateBuffer(size_bytes);
    if (!result.ok()) throw std::runtime_error(result.status().ToString());
    std::shared_ptr<arrow::Buffer> buf(std::move(*result));
    if (size_bytes > 0) std::memset(buf->mutable_data(), 0, static_cast<size_t>(size_bytes));
    buffers_[id.value()] = buf;
    return buf;
  }

  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override {
    return buffers_.at(id.value());
  }

  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buf, bool) override {
    buffers_[id.value()] = buf;
  }

  void Remove(const payload::manager::v1::PayloadID& id) override {
    buffers_.erase(id.value());
  }

  bool Has(const payload::manager::v1::PayloadID& id) const {
    return buffers_.count(id.value()) > 0;
  }

  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

struct Fixture {
  std::shared_ptr<LeaseManager>                          lease_mgr = std::make_shared<LeaseManager>();
  std::shared_ptr<SimpleStorageBackend>                  ram       = std::make_shared<SimpleStorageBackend>(TIER_RAM);
  std::shared_ptr<SimpleStorageBackend>                  disk      = std::make_shared<SimpleStorageBackend>(TIER_DISK_HOT);
  std::shared_ptr<payload::db::memory::MemoryRepository> repo      = std::make_shared<payload::db::memory::MemoryRepository>();
  PayloadManager                                         manager{[&] {
                           payload::storage::StorageFactory::TierMap storage;
                           storage[TIER_RAM]      = ram;
                           storage[TIER_DISK_HOT] = disk;
                           return storage;
                         }(),
                         lease_mgr, repo};
};

} // namespace

// Allocate with TTL=1ms, sleep past expiry, call ExpireStale —
// payload must be gone from storage and unresolvable.
TEST(PayloadManagerTTL, ExpireStaleDeletesExpiredPayload) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM, /*ttl_ms=*/1).payload_id());
  EXPECT_TRUE(f.ram->Has(desc.payload_id()));

  std::this_thread::sleep_for(std::chrono::milliseconds(5));

  f.manager.ExpireStale();

  EXPECT_FALSE(f.ram->Has(desc.payload_id()));

  EXPECT_THROW((void)f.manager.ResolveSnapshot(desc.payload_id()), std::runtime_error);
}

// Allocate with TTL=10000ms (not yet expired), call ExpireStale —
// payload must still exist.
TEST(PayloadManagerTTL, ExpireStaleDoesNotDeleteLivingPayload) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM, /*ttl_ms=*/10'000).payload_id());
  EXPECT_TRUE(f.ram->Has(desc.payload_id()));

  f.manager.ExpireStale();

  EXPECT_TRUE(f.ram->Has(desc.payload_id()));
  const auto snapshot = f.manager.ResolveSnapshot(desc.payload_id());
  EXPECT_EQ(snapshot.payload_id().value(), desc.payload_id().value());
}

// Allocate with no TTL (ttl_ms=0) — ExpireStale must never touch it.
TEST(PayloadManagerTTL, ExpireStaleIgnoresPayloadWithNoTtl) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM).payload_id());

  // No sleep needed: a payload with no TTL can never expire regardless of time.
  f.manager.ExpireStale();

  EXPECT_TRUE(f.ram->Has(desc.payload_id()));
}

// Expired payload that has been spilled to disk — ExpireStale removes from disk.
TEST(PayloadManagerTTL, ExpireStaleRemovesExpiredSpilledPayload) {
  Fixture f;

  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM, /*ttl_ms=*/1).payload_id());
  f.manager.ExecuteSpill(desc.payload_id(), TIER_DISK_HOT, /*fsync=*/false);
  EXPECT_TRUE(f.disk->Has(desc.payload_id()));
  EXPECT_FALSE(f.ram->Has(desc.payload_id()));

  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  f.manager.ExpireStale();

  EXPECT_FALSE(f.disk->Has(desc.payload_id()));
}

// Two payloads: one expired, one not. Only the expired one is removed.
TEST(PayloadManagerTTL, ExpireStaleIsSelective) {
  Fixture f;

  const auto expired = f.manager.Commit(f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/1).payload_id());
  const auto alive   = f.manager.Commit(f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/10'000).payload_id());

  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  f.manager.ExpireStale();

  EXPECT_FALSE(f.ram->Has(expired.payload_id()));
  EXPECT_TRUE(f.ram->Has(alive.payload_id()));

  EXPECT_THROW((void)f.manager.ResolveSnapshot(expired.payload_id()), std::runtime_error);

  const auto snapshot = f.manager.ResolveSnapshot(alive.payload_id());
  EXPECT_EQ(snapshot.payload_id().value(), alive.payload_id().value());
}

// ListExpiredPayloads via the memory repository directly.
TEST(PayloadManagerTTL, MemoryRepositoryListExpiredPayloads) {
  auto repo = std::make_shared<payload::db::memory::MemoryRepository>();

  const auto uuid1 = payload::util::GenerateUUID();
  const auto uuid2 = payload::util::GenerateUUID();
  const auto uuid3 = payload::util::GenerateUUID();

  payload::db::model::PayloadRecord r1;
  r1.id            = uuid1;
  r1.tier          = TIER_RAM;
  r1.state         = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r1.size_bytes    = 64;
  r1.version       = 1;
  r1.expires_at_ms = 1; // already expired

  payload::db::model::PayloadRecord r2;
  r2.id            = uuid2;
  r2.tier          = TIER_RAM;
  r2.state         = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r2.size_bytes    = 64;
  r2.version       = 1;
  r2.expires_at_ms = 0; // no TTL

  payload::db::model::PayloadRecord r3;
  r3.id            = uuid3;
  r3.tier          = TIER_RAM;
  r3.state         = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r3.size_bytes    = 64;
  r3.version       = 1;
  r3.expires_at_ms = 9999999999999ULL; // far future

  {
    auto tx = repo->Begin();
    repo->InsertPayload(*tx, r1);
    repo->InsertPayload(*tx, r2);
    repo->InsertPayload(*tx, r3);
    tx->Commit();
  }

  auto       tx      = repo->Begin();
  const auto expired = repo->ListExpiredPayloads(*tx, /*now_ms=*/1000);
  tx->Commit();

  EXPECT_EQ(expired.size(), 1u);
  EXPECT_EQ(expired[0].id, uuid1);
}

// expires_at_ms == now_ms must be treated as expired (boundary: <=).
TEST(PayloadManagerTTL, MemoryRepositoryExactBoundaryIsExpired) {
  auto repo = std::make_shared<payload::db::memory::MemoryRepository>();

  const auto boundary_uuid = payload::util::GenerateUUID();

  payload::db::model::PayloadRecord r;
  r.id            = boundary_uuid;
  r.tier          = TIER_RAM;
  r.state         = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r.size_bytes    = 64;
  r.version       = 1;
  r.expires_at_ms = 5000;

  {
    auto tx = repo->Begin();
    repo->InsertPayload(*tx, r);
    tx->Commit();
  }

  // now_ms == expires_at_ms — must be considered expired (condition is <=).
  auto       tx      = repo->Begin();
  const auto expired = repo->ListExpiredPayloads(*tx, /*now_ms=*/5000);
  tx->Commit();

  EXPECT_EQ(expired.size(), 1u) << "record with expires_at_ms == now_ms must be listed as expired";
  EXPECT_EQ(expired[0].id, boundary_uuid);
}

// TTL is stored and round-trips through the memory repository.
TEST(PayloadManagerTTL, TtlRoundTripsThroughRepository) {
  auto repo = std::make_shared<payload::db::memory::MemoryRepository>();

  const auto ttl_uuid = payload::util::GenerateUUID();

  payload::db::model::PayloadRecord r;
  r.id            = ttl_uuid;
  r.tier          = TIER_RAM;
  r.state         = payload::manager::v1::PAYLOAD_STATE_ALLOCATED;
  r.size_bytes    = 128;
  r.version       = 1;
  r.expires_at_ms = 123456789ULL;

  {
    auto tx = repo->Begin();
    repo->InsertPayload(*tx, r);
    tx->Commit();
  }

  auto tx     = repo->Begin();
  auto loaded = repo->GetPayload(*tx, ttl_uuid);
  tx->Commit();

  ASSERT_TRUE(loaded.has_value());
  EXPECT_EQ(loaded->expires_at_ms, 123456789ULL);
}

// ---------------------------------------------------------------------------
// Default TTL for allocations that do not state one.
//
// ttl_ms == 0 means "never expires" on the wire, and it is also the default of
// the client's AllocateWritableBuffer parameter — so a producer that never
// thinks about expiry silently creates permanent payloads. Downstream, two of
// three producers took that default and accumulated blobs until the tmpfs
// exhausted and the next writer took SIGBUS. RuntimeConfig.default_payload_ttl_ms
// bounds those without needing every producer fixed first.
// ---------------------------------------------------------------------------

TEST(PayloadManagerDefaultTtl, AppliesToAllocationsWithNoTtl) {
  Fixture f;
  f.manager.SetDefaultPayloadTtlMs(60'000);

  const auto desc = f.manager.Allocate(64, TIER_RAM); // no ttl argument

  auto       tx     = f.repo->Begin();
  const auto record = f.repo->GetPayload(*tx, payload::util::FromProto(desc.payload_id()));
  ASSERT_TRUE(record.has_value());
  EXPECT_GT(record->expires_at_ms, 0u) << "a payload allocated without a TTL must inherit the configured default";
}

TEST(PayloadManagerDefaultTtl, ExplicitTtlWins) {
  Fixture f;
  f.manager.SetDefaultPayloadTtlMs(600'000); // 10 minutes

  const auto explicit_desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/5'000);
  const auto defaulted     = f.manager.Allocate(64, TIER_RAM); // takes the default

  auto       tx            = f.repo->Begin();
  const auto explicit_rec  = f.repo->GetPayload(*tx, payload::util::FromProto(explicit_desc.payload_id()));
  const auto defaulted_rec = f.repo->GetPayload(*tx, payload::util::FromProto(defaulted.payload_id()));
  ASSERT_TRUE(explicit_rec.has_value());
  ASSERT_TRUE(defaulted_rec.has_value());

  EXPECT_GT(explicit_rec->expires_at_ms, 0u);
  EXPECT_LT(explicit_rec->expires_at_ms, defaulted_rec->expires_at_ms)
      << "a 5s explicit TTL must expire well before the 10min default; the default must not override it";
}

TEST(PayloadManagerDefaultTtl, UnsetDefaultLeavesPayloadsPermanent) {
  Fixture f; // no SetDefaultPayloadTtlMs call

  const auto desc = f.manager.Allocate(64, TIER_RAM);

  auto       tx     = f.repo->Begin();
  const auto record = f.repo->GetPayload(*tx, payload::util::FromProto(desc.payload_id()));
  ASSERT_TRUE(record.has_value());
  EXPECT_EQ(record->expires_at_ms, 0u) << "without a configured default the original behaviour must be preserved";
}

TEST(PayloadManagerDefaultTtl, NoEvictStillSuppressesTheDefault) {
  Fixture f;
  f.manager.SetDefaultPayloadTtlMs(60'000);

  const auto desc = f.manager.Allocate(64, TIER_RAM, /*ttl_ms=*/0, /*no_evict=*/true);

  auto       tx     = f.repo->Begin();
  const auto record = f.repo->GetPayload(*tx, payload::util::FromProto(desc.payload_id()));
  ASSERT_TRUE(record.has_value());
  EXPECT_EQ(record->expires_at_ms, 0u) << "no_evict payloads are meant to be permanent; the default must not expire them";
}

// now + ttl used to be unchecked uint64 addition: a TTL near UINT64_MAX
// wrapped to a time in the past, and the next sweep deleted the payload.
TEST(PayloadManagerTTL, HugeTtlIsRefusedRatherThanWrappingIntoThePast) {
  Fixture f;
  EXPECT_THROW((void)f.manager.Allocate(128, TIER_RAM, std::numeric_limits<uint64_t>::max()), payload::util::InvalidArgument);
  EXPECT_THROW((void)f.manager.Allocate(128, TIER_RAM, PayloadManager::kMaxDurationMs + 1), payload::util::InvalidArgument);
}

TEST(PayloadManagerTTL, TheLongestTtlIsAcceptedAndDoesNotExpire) {
  Fixture    f;
  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM, PayloadManager::kMaxDurationMs).payload_id());
  f.manager.ExpireStale();
  EXPECT_TRUE(f.ram->Has(desc.payload_id()));
}

TEST(PayloadManagerTTL, HugePinDurationIsRefused) {
  Fixture    f;
  const auto desc = f.manager.Commit(f.manager.Allocate(128, TIER_RAM).payload_id());
  EXPECT_THROW(f.manager.Pin(desc.payload_id(), std::numeric_limits<uint64_t>::max()), payload::util::InvalidArgument);

  // The longest pin is accepted and holds: it blocks a spill, where a wrapped
  // one would already have expired.
  f.manager.Pin(desc.payload_id(), PayloadManager::kMaxDurationMs);
  EXPECT_THROW(f.manager.ExecuteSpill(desc.payload_id(), TIER_DISK_HOT, /*fsync=*/false), std::runtime_error);
  EXPECT_EQ(f.manager.ResolveSnapshot(desc.payload_id()).tier(), TIER_RAM);
}

TEST(PayloadManagerDefaultTtl, ADefaultOverTheMaximumIsRefused) {
  Fixture f;
  EXPECT_THROW(f.manager.SetDefaultPayloadTtlMs(std::numeric_limits<uint64_t>::max()), payload::util::InvalidArgument);
}
