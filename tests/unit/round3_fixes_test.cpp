// Fixes from the third audit: the payload state machine, eviction, the spill
// queue, leases, and the stream and spill RPC limits.

#include <arrow/buffer.h>
#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/service/catalog_service.hpp"
#include "internal/service/service_context.hpp"
#include "internal/service/stream_service.hpp"
#include "internal/spill/spill_scheduler.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/tiering/pressure_state.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace {

using namespace payload::manager::v1;
using payload::core::PayloadManager;
using namespace std::chrono_literals;

class MemStore final : public payload::storage::StorageBackend {
 public:
  explicit MemStore(Tier tier) : tier_(tier) {
  }
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t n) override {
    auto b            = std::shared_ptr<arrow::Buffer>(*arrow::AllocateBuffer(static_cast<int64_t>(n)));
    data_[id.value()] = b;
    return b;
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return data_.at(id.value());
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& b, bool) override {
    data_[id.value()] = b;
  }
  void Remove(const PayloadID& id) override {
    data_.erase(id.value());
  }
  Tier TierType() const override {
    return tier_;
  }
  bool Has(const PayloadID& id) const {
    return data_.count(id.value()) > 0;
  }

 private:
  Tier                                                            tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> data_;
};

class FailingRepository final : public payload::db::Repository {
 public:
  FailingRepository(std::shared_ptr<payload::db::memory::MemoryRepository> inner, std::shared_ptr<std::vector<std::string>> log)
      : inner_(std::move(inner)), log_(std::move(log)) {
  }

  std::unique_ptr<payload::db::Transaction> Begin() override {
    auto tx = inner_->Begin();
    return std::make_unique<LoggingTx>(std::move(tx), log_);
  }

  payload::db::Result InsertPayload(payload::db::Transaction& t, const payload::db::model::PayloadRecord& r) override {
    return inner_->InsertPayload(Unwrap(t), r);
  }
  std::optional<payload::db::model::PayloadRecord> GetPayload(payload::db::Transaction& t, const payload::util::UUID& id) override {
    return inner_->GetPayload(Unwrap(t), id);
  }
  std::vector<payload::db::model::PayloadRecord> ListPayloads(payload::db::Transaction& t, const payload::db::PayloadListQuery& query = {}) override {
    return inner_->ListPayloads(Unwrap(t), query);
  }
  int32_t CountPayloads(payload::db::Transaction& t, const payload::db::PayloadListQuery& query = {}) override {
    return inner_->CountPayloads(Unwrap(t), query);
  }
  payload::db::Result SetPayloadLabels(payload::db::Transaction& t, const payload::util::UUID& id,
                                       const std::map<std::string, std::string>& labels) override {
    return inner_->SetPayloadLabels(Unwrap(t), id, labels);
  }
  payload::db::Result UpdatePayload(payload::db::Transaction& t, const payload::db::model::PayloadRecord& r) override {
    if (fail_update && fail_update(r)) {
      return payload::db::Result::Err(payload::db::ErrorCode::InternalError, "injected update failure");
    }
    return inner_->UpdatePayload(Unwrap(t), r);
  }

  // When set and true for a record, UpdatePayload fails instead of writing it.
  std::function<bool(const payload::db::model::PayloadRecord&)> fail_update;
  payload::db::Result                                           DeletePayload(payload::db::Transaction& t, const payload::util::UUID& id) override {
    return inner_->DeletePayload(Unwrap(t), id);
  }
  std::vector<payload::db::model::PayloadRecord> ListExpiredPayloads(payload::db::Transaction& t, uint64_t now_ms, std::size_t limit) override {
    return inner_->ListExpiredPayloads(Unwrap(t), now_ms, limit);
  }
  payload::db::Result LockPayload(payload::db::Transaction& t, const std::string& id) override {
    return inner_->LockPayload(Unwrap(t), id);
  }
  payload::db::Result UpsertMetadata(payload::db::Transaction& t, const payload::db::model::MetadataRecord& r) override {
    return inner_->UpsertMetadata(Unwrap(t), r);
  }
  std::optional<payload::db::model::MetadataRecord> GetMetadata(payload::db::Transaction& t, const std::string& id) override {
    return inner_->GetMetadata(Unwrap(t), id);
  }
  payload::db::Result InsertMetadataEvent(payload::db::Transaction& t, const payload::db::model::MetadataEventRecord& r) override {
    return inner_->InsertMetadataEvent(Unwrap(t), r);
  }
  payload::db::Result InsertLineage(payload::db::Transaction& t, const payload::db::model::LineageRecord& r) override {
    return inner_->InsertLineage(Unwrap(t), r);
  }
  std::vector<payload::db::model::LineageRecord> GetParents(payload::db::Transaction& t, const std::string& id) override {
    return inner_->GetParents(Unwrap(t), id);
  }
  std::vector<payload::db::model::LineageRecord> GetChildren(payload::db::Transaction& t, const std::string& id) override {
    return inner_->GetChildren(Unwrap(t), id);
  }
  payload::db::Result CreateStream(payload::db::Transaction& t, payload::db::model::StreamRecord& r) override {
    return inner_->CreateStream(Unwrap(t), r);
  }
  std::optional<payload::db::model::StreamRecord> GetStreamByName(payload::db::Transaction& t, const std::string& ns, const std::string& n) override {
    return inner_->GetStreamByName(Unwrap(t), ns, n);
  }
  std::optional<payload::db::model::StreamRecord> GetStreamById(payload::db::Transaction& t, uint64_t id) override {
    return inner_->GetStreamById(Unwrap(t), id);
  }
  payload::db::Result DeleteStreamByName(payload::db::Transaction& t, const std::string& ns, const std::string& n) override {
    return inner_->DeleteStreamByName(Unwrap(t), ns, n);
  }
  payload::db::Result DeleteStreamById(payload::db::Transaction& t, uint64_t id) override {
    return inner_->DeleteStreamById(Unwrap(t), id);
  }
  payload::db::Result AppendStreamEntries(payload::db::Transaction& t, uint64_t sid, std::vector<payload::db::model::StreamEntryRecord>& e) override {
    return inner_->AppendStreamEntries(Unwrap(t), sid, e);
  }
  std::vector<payload::db::model::StreamEntryRecord> ReadStreamEntries(payload::db::Transaction& t, uint64_t sid, uint64_t so,
                                                                       std::optional<uint64_t> me, std::optional<uint64_t> mt) override {
    return inner_->ReadStreamEntries(Unwrap(t), sid, so, me, mt);
  }
  std::optional<uint64_t> GetMaxStreamOffset(payload::db::Transaction& t, uint64_t sid) override {
    return inner_->GetMaxStreamOffset(Unwrap(t), sid);
  }
  std::vector<payload::db::model::StreamEntryRecord> ReadStreamEntriesRange(payload::db::Transaction& t, uint64_t sid, uint64_t so,
                                                                            uint64_t eo) override {
    return inner_->ReadStreamEntriesRange(Unwrap(t), sid, so, eo);
  }
  payload::db::Result TrimStreamEntriesToMaxCount(payload::db::Transaction& t, uint64_t sid, uint64_t me) override {
    return inner_->TrimStreamEntriesToMaxCount(Unwrap(t), sid, me);
  }
  payload::db::Result DeleteStreamEntriesOlderThan(payload::db::Transaction& t, uint64_t sid, uint64_t mt) override {
    return inner_->DeleteStreamEntriesOlderThan(Unwrap(t), sid, mt);
  }
  payload::db::Result CommitConsumerOffset(payload::db::Transaction& t, const payload::db::model::StreamConsumerOffsetRecord& r) override {
    return inner_->CommitConsumerOffset(Unwrap(t), r);
  }
  std::optional<payload::db::model::StreamConsumerOffsetRecord> GetConsumerOffset(payload::db::Transaction& t, uint64_t sid,
                                                                                  const std::string& cg) override {
    return inner_->GetConsumerOffset(Unwrap(t), sid, cg);
  }

 private:
  class LoggingTx final : public payload::db::Transaction {
   public:
    LoggingTx(std::unique_ptr<payload::db::Transaction> inner, std::shared_ptr<std::vector<std::string>> log)
        : inner_(std::move(inner)), log_(std::move(log)) {
    }

    void Commit() override {
      inner_->Commit();
      log_->push_back("db:commit");
    }
    void Rollback() override {
      inner_->Rollback();
    }
    bool IsCommitted() const override {
      return inner_->IsCommitted();
    }

    payload::db::Transaction& Inner() {
      return *inner_;
    }

   private:
    std::unique_ptr<payload::db::Transaction> inner_;
    std::shared_ptr<std::vector<std::string>> log_;
  };

  static payload::db::Transaction& Unwrap(payload::db::Transaction& t) {
    return static_cast<LoggingTx&>(t).Inner();
  }

  std::shared_ptr<payload::db::memory::MemoryRepository> inner_;
  std::shared_ptr<std::vector<std::string>>              log_;
};

struct Env {
  std::shared_ptr<payload::db::memory::MemoryRepository> inner = std::make_shared<payload::db::memory::MemoryRepository>();
  std::shared_ptr<FailingRepository>                repo   = std::make_shared<FailingRepository>(inner, std::make_shared<std::vector<std::string>>());
  std::shared_ptr<payload::lease::LeaseManager>     leases = std::make_shared<payload::lease::LeaseManager>();
  std::shared_ptr<MemStore>                         ram    = std::make_shared<MemStore>(TIER_RAM);
  std::shared_ptr<MemStore>                         disk   = std::make_shared<MemStore>(TIER_DISK_HOT);
  std::shared_ptr<payload::metadata::MetadataCache> cache  = std::make_shared<payload::metadata::MetadataCache>();
  std::shared_ptr<PayloadManager>                   manager{[&] {
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]      = ram;
    storage[TIER_DISK_HOT] = disk;
    return std::make_shared<PayloadManager>(storage, leases, repo, cache);
  }()};

  PayloadID Committed(uint64_t size = 64, const payload::manager::core::v1::EvictionPolicy& policy = {}) {
    const auto d = manager->Allocate(size, TIER_RAM, 0, false, policy);
    manager->Commit(d.payload_id());
    return d.payload_id();
  }
};

// --- B3, B4: state guards -------------------------------------------------

TEST(Round3, SpillOfAnUncommittedPayloadIsRefused) {
  Env        env;
  const auto d = env.manager->Allocate(64, TIER_RAM);
  EXPECT_THROW(env.manager->ExecuteSpill(d.payload_id(), TIER_DISK_HOT, false), payload::util::InvalidState);
  const auto now = env.manager->ResolveSnapshot(d.payload_id());
  EXPECT_EQ(now.tier(), TIER_RAM);
  EXPECT_EQ(now.state(), PAYLOAD_STATE_ALLOCATED);
  EXPECT_TRUE(env.ram->Has(d.payload_id()));
  EXPECT_FALSE(env.disk->Has(d.payload_id()));
}

TEST(Round3, CommitOfAnObjectPayloadIsRefused) {
  auto                                      repo = std::make_shared<payload::db::memory::MemoryRepository>();
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_OBJECT] = std::make_shared<MemStore>(TIER_OBJECT);
  PayloadManager manager(storage, std::make_shared<payload::lease::LeaseManager>(), repo);
  const auto     d = manager.Allocate(64, TIER_OBJECT);
  EXPECT_THROW(manager.Commit(d.payload_id()), payload::util::InvalidState);
  EXPECT_EQ(manager.ResolveSnapshot(d.payload_id()).state(), PAYLOAD_STATE_ALLOCATED);
}

// --- B5: eviction skips what cannot move ------------------------------------

TEST(Round3, EvictionSkipReasons) {
  Env        env;
  const auto plain = env.Committed();
  EXPECT_EQ(env.manager->EvictionSkipReason(plain, TIER_RAM), "");
  EXPECT_EQ(env.manager->EvictionSkipReason(plain, TIER_DISK_HOT), "wrong_tier");

  const auto uncommitted = env.manager->Allocate(64, TIER_RAM).payload_id();
  EXPECT_EQ(env.manager->EvictionSkipReason(uncommitted, TIER_RAM), "busy");

  const auto pinned = env.Committed();
  env.manager->Pin(pinned, 0);
  EXPECT_EQ(env.manager->EvictionSkipReason(pinned, TIER_RAM), "pinned");

  const auto leased = env.Committed();
  const auto lease  = env.manager->AcquireReadLease(leased, TIER_UNSPECIFIED, 60'000);
  EXPECT_EQ(env.manager->EvictionSkipReason(leased, TIER_RAM), "leased");
  env.manager->ReleaseLease(lease.lease_id());
  EXPECT_EQ(env.manager->EvictionSkipReason(leased, TIER_RAM), "");

  payload::manager::core::v1::EvictionPolicy stay_in_ram;
  stay_in_ram.set_min_residency_tier(TIER_RAM);
  const auto resident = env.Committed(64, stay_in_ram);
  EXPECT_EQ(env.manager->EvictionSkipReason(resident, TIER_RAM), "policy");

  const auto exempt = env.manager->Allocate(64, TIER_RAM, 0, /*no_evict=*/true).payload_id();
  env.manager->Commit(exempt);
  EXPECT_EQ(env.manager->EvictionSkipReason(exempt, TIER_RAM), "exempt");
}

TEST(Round3, APinnedLruHeadNoLongerBlocksTheRestOfTheTier) {
  Env        env;
  const auto head = env.Committed(); // least recently used
  const auto next = env.Committed();
  env.manager->Pin(head, 0);
  const auto victim = env.cache->GetLeastRecentlyUsedId([&](const PayloadID& id) { return env.manager->EvictionSkipReason(id, TIER_RAM).empty(); });
  ASSERT_TRUE(victim.has_value());
  EXPECT_EQ(victim->value(), next.value());
}

TEST(Round3, TargetFullIsASkipAndSpillRespectsTheCap) {
  Env  env;
  auto pressure            = std::make_shared<payload::tiering::PressureState>();
  pressure->ram_limit      = 1 << 20;
  pressure->disk_hot_limit = 100;
  env.manager->SetPressureState(pressure);
  const auto big = env.Committed(128);
  EXPECT_EQ(env.manager->EvictionSkipReason(big, TIER_RAM), "target_full");
  // B7: the spill itself is refused, and nothing changes.
  EXPECT_THROW(env.manager->ExecuteSpill(big, TIER_DISK_HOT, false), payload::util::ResourceExhausted);
  EXPECT_EQ(env.manager->ResolveSnapshot(big).tier(), TIER_RAM);
  EXPECT_FALSE(env.disk->Has(big));
  EXPECT_EQ(env.manager->GetTierBytes()[static_cast<int>(TIER_DISK_HOT)], 0u);
}

TEST(Round3, SpillCountsTargetBytesOnce) {
  Env        env;
  const auto id = env.Committed(64);
  env.manager->ExecuteSpill(id, TIER_DISK_HOT, false);
  auto bytes = env.manager->GetTierBytes();
  EXPECT_EQ(bytes[static_cast<int>(TIER_RAM)], 0u);
  EXPECT_EQ(bytes[static_cast<int>(TIER_DISK_HOT)], 64u);
}

// --- B8: a failed phase-2 commit is reverted ---------------------------------

TEST(Round3, FailedSpillCommitRevertsAndRemovesTheTargetCopy) {
  Env        env;
  const auto id         = env.Committed(64);
  env.repo->fail_update = [](const payload::db::model::PayloadRecord& r) { return r.tier == TIER_DISK_HOT; };
  EXPECT_ANY_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, false));
  env.repo->fail_update = nullptr;

  const auto now = env.manager->ResolveSnapshot(id);
  EXPECT_EQ(now.tier(), TIER_RAM);
  EXPECT_EQ(now.state(), PAYLOAD_STATE_ACTIVE);
  EXPECT_TRUE(env.ram->Has(id));
  EXPECT_FALSE(env.disk->Has(id));
  EXPECT_EQ(env.manager->GetTierBytes()[static_cast<int>(TIER_DISK_HOT)], 0u);
  // And it can be spilled once the database is back.
  EXPECT_NO_THROW(env.manager->ExecuteSpill(id, TIER_DISK_HOT, false));
  EXPECT_EQ(env.manager->ResolveSnapshot(id).tier(), TIER_DISK_HOT);
}

// --- spill queue dedupe --------------------------------------------------------

TEST(Round3, SchedulerHoldsOneTaskPerPayload) {
  payload::spill::SpillScheduler scheduler;
  payload::spill::SpillTask      task;
  task.id.set_value(std::string(16, 'a'));
  EXPECT_TRUE(scheduler.Enqueue(task));
  EXPECT_FALSE(scheduler.Enqueue(task));
  EXPECT_EQ(scheduler.QueueDepth(), 1u);

  std::atomic<bool> running{true};
  ASSERT_TRUE(scheduler.Dequeue(running).has_value());
  EXPECT_FALSE(scheduler.Enqueue(task)) << "still running";
  scheduler.Done(task.id);
  EXPECT_TRUE(scheduler.Enqueue(task));
}

// --- B9: expired leases are swept -------------------------------------------------

TEST(Round3, ExpiredUnreleasedLeasesAreSwept) {
  payload::lease::LeaseManager leases(20'000, 120'000);
  PayloadID                    id;
  id.set_value(std::string(16, 'b'));
  PayloadDescriptor desc;
  (void)leases.Acquire(id, desc, 1);
  (void)leases.Acquire(id, desc, 60'000);
  leases.InvalidateAll(id);
  std::this_thread::sleep_for(20ms);
  const auto swept = leases.SweepExpired();
  EXPECT_EQ(swept.expired, 1u);
  EXPECT_EQ(swept.remaining, 1u);
}

// --- B10, B13: request limits -----------------------------------------------------

payload::service::ServiceContext Ctx(const std::shared_ptr<payload::db::Repository>& repo, const std::shared_ptr<PayloadManager>& m = nullptr) {
  payload::service::ServiceContext ctx;
  ctx.repository = repo;
  ctx.manager    = m;
  return ctx;
}

TEST(Round3, GetRangeIsCapped) {
  payload::service::StreamService streams(Ctx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("capped");
  streams.CreateStream(create);

  GetRangeRequest range;
  *range.mutable_stream() = create.stream();
  range.set_start_offset(0);
  range.set_end_offset(9'999);
  EXPECT_NO_THROW(streams.GetRange(range));
  range.set_end_offset(10'000);
  EXPECT_THROW(streams.GetRange(range), payload::util::InvalidArgument);
  range.set_start_offset(5);
  range.set_end_offset(4);
  EXPECT_THROW(streams.GetRange(range), payload::util::InvalidArgument);
}

TEST(Round3, AppendWithAMalformedPayloadIdIsInvalidArgument) {
  payload::service::StreamService streams(Ctx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("ids");
  streams.CreateStream(create);
  AppendRequest append;
  *append.mutable_stream() = create.stream();
  append.add_items()->mutable_payload_id()->set_value("short");
  EXPECT_THROW(streams.Append(append), payload::util::InvalidArgument);
}

TEST(Round3, AStreamTagThatIsNotUtf8IsRefusedNotStoredBlank) {
  auto                            repo = std::make_shared<payload::db::memory::MemoryRepository>();
  payload::service::StreamService streams(Ctx(repo));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("tags");
  streams.CreateStream(create);
  AppendRequest append;
  *append.mutable_stream() = create.stream();
  auto* item               = append.add_items();
  item->mutable_payload_id()->set_value(std::string(16, 'c'));
  (*item->mutable_tags())["camera"] = std::string("\xff\xfe", 2);
  EXPECT_THROW(streams.Append(append), payload::util::InvalidArgument);
}

TEST(Round3, SpillTakesAtMost512Ids) {
  Env                              env;
  payload::service::CatalogService catalog(Ctx(env.repo, env.manager));
  SpillRequest                     req;
  for (int i = 0; i < 513; ++i) req.add_ids()->set_value(std::string(16, static_cast<char>(i)));
  EXPECT_THROW(catalog.Spill(req), payload::util::InvalidArgument);
}

} // namespace
