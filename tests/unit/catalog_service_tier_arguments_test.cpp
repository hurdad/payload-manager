/*
  CatalogService and the tier a request names:

  - Allocate and Promote with TIER_UNSPECIFIED are refused with InvalidState
  - Spill without a target uses the payload's own spill target, DISK_HOT by
    default
  - ListPayloads with a tier filter returns only that tier's payloads
*/

#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <stdexcept>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/service/catalog_service.hpp"
#include "internal/service/service_context.hpp"
#include "internal/storage/storage_backend.hpp"
#include "payload/manager/core/v1/policy.pb.h"
#include "payload/manager/v1.hpp"

namespace {

using payload::core::PayloadManager;
using payload::lease::LeaseManager;
using payload::manager::core::v1::EVICTION_PRIORITY_UNSPECIFIED;
using payload::manager::core::v1::EvictionPolicy;
using payload::manager::v1::AllocatePayloadRequest;
using payload::manager::v1::PayloadID;
using payload::manager::v1::PromoteRequest;
using payload::manager::v1::SpillRequest;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_OBJECT;
using payload::manager::v1::TIER_RAM;
using payload::manager::v1::TIER_UNSPECIFIED;

// ---------------------------------------------------------------------------
// Minimal in-process storage backend
// ---------------------------------------------------------------------------

class SimpleStorageBackend final : public payload::storage::StorageBackend {
 public:
  explicit SimpleStorageBackend(payload::manager::v1::Tier tier) : tier_(tier) {
  }

  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t size_bytes) override {
    auto result = arrow::AllocateBuffer(size_bytes);
    if (!result.ok()) throw std::runtime_error(result.status().ToString());
    std::shared_ptr<arrow::Buffer> buf(std::move(*result));
    if (size_bytes > 0) std::memset(buf->mutable_data(), 0, static_cast<size_t>(size_bytes));
    buffers_[id.value()] = buf;
    return buf;
  }

  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return buffers_.at(id.value());
  }

  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buf, bool) override {
    buffers_[id.value()] = buf;
  }

  void Remove(const PayloadID& id) override {
    buffers_.erase(id.value());
  }

  bool Has(const PayloadID& id) const {
    return buffers_.count(id.value()) > 0;
  }

  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

 private:
  payload::manager::v1::Tier                                      tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

// ---------------------------------------------------------------------------
// Fixture with RAM + DISK backends
// ---------------------------------------------------------------------------

struct Fixture {
  std::shared_ptr<LeaseManager>                          lease_mgr = std::make_shared<LeaseManager>();
  std::shared_ptr<SimpleStorageBackend>                  ram       = std::make_shared<SimpleStorageBackend>(TIER_RAM);
  std::shared_ptr<SimpleStorageBackend>                  disk      = std::make_shared<SimpleStorageBackend>(TIER_DISK_HOT);
  std::shared_ptr<SimpleStorageBackend>                  object    = std::make_shared<SimpleStorageBackend>(TIER_OBJECT);
  std::shared_ptr<payload::db::memory::MemoryRepository> repo      = std::make_shared<payload::db::memory::MemoryRepository>();
  std::shared_ptr<PayloadManager>                        manager{[&] {
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]      = ram;
    storage[TIER_DISK_HOT] = disk;
    storage[TIER_OBJECT]   = object;
    return std::make_shared<PayloadManager>(storage, lease_mgr, repo);
  }()};
  payload::service::ServiceContext                       ctx{[&] {
    payload::service::ServiceContext c;
    c.manager    = manager;
    c.repository = repo;
    return c;
  }()};
  payload::service::CatalogService                       service{ctx};
};

} // namespace

// Allocate with TIER_UNSPECIFIED must throw.
TEST(CatalogServiceTierArguments, AllocateUnspecifiedTierThrows) {
  Fixture f;

  AllocatePayloadRequest req;
  req.set_size_bytes(64);
  req.set_preferred_tier(TIER_UNSPECIFIED);

  EXPECT_THROW(f.service.Allocate(req), std::exception) << "Allocate with TIER_UNSPECIFIED must throw";
}

// Allocate with TIER_RAM succeeds (regression — valid tier still works).
TEST(CatalogServiceTierArguments, AllocateValidTierSucceeds) {
  Fixture f;

  AllocatePayloadRequest req;
  req.set_size_bytes(64);
  req.set_preferred_tier(TIER_RAM);

  EXPECT_NO_THROW(f.service.Allocate(req)) << "Allocate with TIER_RAM must not throw";
}

// Promote with TIER_UNSPECIFIED must throw.
TEST(CatalogServiceTierArguments, PromoteUnspecifiedTierThrows) {
  Fixture f;

  // Allocate + commit a payload first.
  AllocatePayloadRequest alloc_req;
  alloc_req.set_size_bytes(64);
  alloc_req.set_preferred_tier(TIER_RAM);
  const auto alloc_resp = f.service.Allocate(alloc_req);

  payload::manager::v1::CommitPayloadRequest commit_req;
  *commit_req.mutable_id() = alloc_resp.payload_descriptor().payload_id();
  f.service.Commit(commit_req);

  PromoteRequest promote_req;
  *promote_req.mutable_id() = alloc_resp.payload_descriptor().payload_id();
  promote_req.set_target_tier(TIER_UNSPECIFIED);

  EXPECT_THROW(f.service.Promote(promote_req), std::exception) << "Promote with TIER_UNSPECIFIED must throw";
}

// Spill: default spill target (TIER_DISK_HOT) is used when no eviction policy set.
TEST(CatalogServiceTierArguments, SpillDefaultTargetIsDisk) {
  Fixture f;

  AllocatePayloadRequest alloc_req;
  alloc_req.set_size_bytes(64);
  alloc_req.set_preferred_tier(TIER_RAM);
  const auto alloc_resp = f.service.Allocate(alloc_req);

  payload::manager::v1::CommitPayloadRequest commit_req;
  *commit_req.mutable_id() = alloc_resp.payload_descriptor().payload_id();
  f.service.Commit(commit_req);

  SpillRequest spill_req;
  *spill_req.add_ids() = alloc_resp.payload_descriptor().payload_id();
  spill_req.set_fsync(false);

  const auto resp = f.service.Spill(spill_req);
  EXPECT_EQ(resp.results_size(), 1);
  EXPECT_TRUE(resp.results(0).ok()) << "spill to TIER_DISK_HOT (default target) must succeed";
  EXPECT_TRUE(f.disk->Has(alloc_resp.payload_descriptor().payload_id()));
}

// Spill: a payload with spill_target=TIER_OBJECT lands on the object backend,
// confirming that GetSpillTarget (not hardcoded TIER_DISK_HOT) is used. This
// used to prove the same thing by spilling to an unconfigured tier and
// expecting failure; Allocate now refuses that spill_target up front.
TEST(CatalogServiceTierArguments, SpillUsesPerPayloadTarget) {
  Fixture f;

  EvictionPolicy policy;
  policy.set_spill_target(TIER_OBJECT);

  AllocatePayloadRequest alloc_req;
  alloc_req.set_size_bytes(64);
  alloc_req.set_preferred_tier(TIER_RAM);
  *alloc_req.mutable_eviction_policy() = policy;
  const auto alloc_resp                = f.service.Allocate(alloc_req);

  payload::manager::v1::CommitPayloadRequest commit_req;
  *commit_req.mutable_id() = alloc_resp.payload_descriptor().payload_id();
  f.service.Commit(commit_req);

  SpillRequest spill_req;
  *spill_req.add_ids() = alloc_resp.payload_descriptor().payload_id();
  spill_req.set_fsync(false);

  const auto resp = f.service.Spill(spill_req);
  ASSERT_EQ(resp.results_size(), 1);
  ASSERT_TRUE(resp.results(0).ok()) << resp.results(0).error_message();
  EXPECT_TRUE(f.object->Has(alloc_resp.payload_descriptor().payload_id()));
  EXPECT_FALSE(f.disk->Has(alloc_resp.payload_descriptor().payload_id()));
  EXPECT_EQ(f.manager->ResolveSnapshot(alloc_resp.payload_descriptor().payload_id()).tier(), TIER_OBJECT);
}

// ListPayloads with a tier filter only returns payloads on that tier.
TEST(CatalogServiceTierArguments, ListPayloadsTierFilter) {
  Fixture f;

  // Allocate + commit a RAM payload.
  AllocatePayloadRequest ram_req;
  ram_req.set_size_bytes(64);
  ram_req.set_preferred_tier(TIER_RAM);
  const auto                                 ram_resp = f.service.Allocate(ram_req);
  payload::manager::v1::CommitPayloadRequest commit_ram;
  *commit_ram.mutable_id() = ram_resp.payload_descriptor().payload_id();
  f.service.Commit(commit_ram);

  // Allocate + commit a DISK payload.
  AllocatePayloadRequest disk_req;
  disk_req.set_size_bytes(64);
  disk_req.set_preferred_tier(TIER_DISK_HOT);
  const auto                                 disk_resp = f.service.Allocate(disk_req);
  payload::manager::v1::CommitPayloadRequest commit_disk;
  *commit_disk.mutable_id() = disk_resp.payload_descriptor().payload_id();
  f.service.Commit(commit_disk);

  // List all — expect 2 payloads.
  payload::manager::v1::ListPayloadsRequest list_all;
  const auto                                all = f.service.ListPayloads(list_all);
  EXPECT_EQ(all.payloads_size(), 2) << "expected 2 payloads total";

  // List with tier_filter=TIER_RAM — expect 1 payload (the RAM one).
  payload::manager::v1::ListPayloadsRequest list_ram;
  list_ram.set_tier_filter(TIER_RAM);
  const auto ram_only = f.service.ListPayloads(list_ram);
  EXPECT_EQ(ram_only.payloads_size(), 1) << "expected 1 RAM payload";
  EXPECT_EQ(ram_only.payloads(0).id().value(), ram_resp.payload_descriptor().payload_id().value()) << "wrong payload returned for RAM filter";

  // List with tier_filter=TIER_DISK_HOT — expect 1 payload (the DISK one).
  payload::manager::v1::ListPayloadsRequest list_disk;
  list_disk.set_tier_filter(TIER_DISK_HOT);
  const auto disk_only = f.service.ListPayloads(list_disk);
  EXPECT_EQ(disk_only.payloads_size(), 1) << "expected 1 DISK payload";
  EXPECT_EQ(disk_only.payloads(0).id().value(), disk_resp.payload_descriptor().payload_id().value()) << "wrong payload returned for DISK filter";
}
