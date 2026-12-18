#pragma once

// Fixtures for PayloadManager tests that need to fail a database write or
// commit on demand: an in-memory storage backend, a repository wrapper that
// fails updates and commits when told to, and a manager wired to both.

#include <arrow/buffer.h>

#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/service/service_context.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::test {

using namespace payload::manager::v1;
using payload::core::PayloadManager;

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
    return std::make_unique<LoggingTx>(std::move(tx), log_, &throw_after_commit);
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

  // The Nth commit from now (1 = the next) applies and then throws.
  int throw_after_commit = 0;

  // When set and true for a record, UpdatePayload fails instead of writing it.
  std::function<bool(const payload::db::model::PayloadRecord&)> fail_update;

  // When set, DeletePayload fails instead of deleting.
  bool fail_delete = false;

  payload::db::Result DeletePayload(payload::db::Transaction& t, const payload::util::UUID& id) override {
    if (fail_delete) {
      return payload::db::Result::Err(payload::db::ErrorCode::InternalError, "injected delete failure");
    }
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
    LoggingTx(std::unique_ptr<payload::db::Transaction> inner, std::shared_ptr<std::vector<std::string>> log, int* throw_after_commit)
        : inner_(std::move(inner)), log_(std::move(log)), throw_after_commit_(throw_after_commit) {
    }

    void Commit() override {
      inner_->Commit();
      log_->push_back("db:commit");
      // Applied, then reported failed: a COMMIT whose acknowledgement was
      // lost with the connection.
      if (throw_after_commit_ && *throw_after_commit_ > 0 && --*throw_after_commit_ == 0) {
        throw std::runtime_error("injected: connection lost during COMMIT");
      }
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
    int*                                      throw_after_commit_;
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

// The record as the catalog has it, read past the failing wrapper.
inline payload::db::model::PayloadRecord CatalogRecord(Env& env, const PayloadID& id) {
  auto tx  = env.inner->Begin();
  auto rec = env.inner->GetPayload(*tx, payload::util::FromProto(id));
  tx->Commit();
  return rec.value();
}

inline payload::service::ServiceContext ServiceCtx(const std::shared_ptr<payload::db::Repository>& repo,
                                                   const std::shared_ptr<PayloadManager>&          manager = nullptr) {
  payload::service::ServiceContext ctx;
  ctx.repository = repo;
  ctx.manager    = manager;
  return ctx;
}

} // namespace payload::test
