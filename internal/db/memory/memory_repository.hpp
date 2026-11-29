#pragma once

#include <condition_variable>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "internal/db/api/repository.hpp"
#include "internal/util/uuid.hpp"

namespace payload::db::memory {

class MemoryTransaction;

class MemoryRepository : public db::Repository {
 public:
  MemoryRepository();

  std::unique_ptr<Transaction> Begin() override;

  Result                              InsertPayload(Transaction&, const model::PayloadRecord&) override;
  std::optional<model::PayloadRecord> GetPayload(Transaction&, const payload::util::UUID&) override;
  std::vector<model::PayloadRecord>   ListPayloads(Transaction&, const PayloadListQuery& query = {}) override;
  int32_t                             CountPayloads(Transaction&, const PayloadListQuery& query = {}) override;
  Result SetPayloadLabels(Transaction&, const payload::util::UUID& id, const std::map<std::string, std::string>& labels) override;
  Result UpdatePayload(Transaction&, const model::PayloadRecord&) override;
  Result DeletePayload(Transaction&, const payload::util::UUID&) override;
  std::vector<model::PayloadRecord> ListExpiredPayloads(Transaction&, uint64_t now_ms, std::size_t limit = kNoLimit) override;

  Result LockPayload(Transaction&, const std::string& id) override;

  Result                               UpsertMetadata(Transaction&, const model::MetadataRecord&) override;
  std::optional<model::MetadataRecord> GetMetadata(Transaction&, const std::string&) override;
  Result                               InsertMetadataEvent(Transaction&, const model::MetadataEventRecord&) override;

  Result                            InsertLineage(Transaction&, const model::LineageRecord&) override;
  std::vector<model::LineageRecord> GetParents(Transaction&, const std::string&) override;
  std::vector<model::LineageRecord> GetChildren(Transaction&, const std::string&) override;

  Result                             CreateStream(Transaction&, model::StreamRecord&) override;
  std::optional<model::StreamRecord> GetStreamByName(Transaction&, const std::string& stream_namespace, const std::string& name) override;
  std::optional<model::StreamRecord> GetStreamById(Transaction&, uint64_t stream_id) override;
  Result                             DeleteStreamByName(Transaction&, const std::string& stream_namespace, const std::string& name) override;
  Result                             DeleteStreamById(Transaction&, uint64_t stream_id) override;
  Result                             AppendStreamEntries(Transaction&, uint64_t stream_id, std::vector<model::StreamEntryRecord>& entries) override;
  std::vector<model::StreamEntryRecord> ReadStreamEntries(Transaction&, uint64_t stream_id, uint64_t start_offset,
                                                          std::optional<uint64_t> max_entries, std::optional<uint64_t> min_append_time_ms) override;
  std::optional<uint64_t>               GetMaxStreamOffset(Transaction&, uint64_t stream_id) override;
  std::vector<model::StreamEntryRecord> ReadStreamEntriesRange(Transaction&, uint64_t stream_id, uint64_t start_offset, uint64_t end_offset) override;
  Result                                TrimStreamEntriesToMaxCount(Transaction&, uint64_t stream_id, uint64_t max_entries) override;
  Result                                DeleteStreamEntriesOlderThan(Transaction&, uint64_t stream_id, uint64_t min_append_time_ms) override;
  Result                                CommitConsumerOffset(Transaction&, const model::StreamConsumerOffsetRecord&) override;
  std::optional<model::StreamConsumerOffsetRecord> GetConsumerOffset(Transaction&, uint64_t stream_id, const std::string& consumer_group) override;

 private:
  friend class MemoryTransaction;

  struct State {
    std::unordered_map<payload::util::UUID, model::PayloadRecord> payloads;
    std::unordered_map<std::string, model::MetadataRecord>        metadata;
    std::vector<model::MetadataEventRecord>                       metadata_events;
    std::vector<model::LineageRecord>                             lineage;

    std::unordered_map<uint64_t, model::StreamRecord>                   streams;
    std::unordered_map<std::string, uint64_t>                           stream_name_to_id;
    std::unordered_map<uint64_t, std::vector<model::StreamEntryRecord>> stream_entries;
    std::unordered_map<std::string, model::StreamConsumerOffsetRecord>  consumer_offsets;
    std::unordered_map<uint64_t, uint64_t>                              next_stream_offset;
    uint64_t                                                            next_stream_id = 1;
  };

  // Whether `id` (canonical UUID text) names a payload in `s`. The foreign
  // keys Postgres enforces on metadata, events and lineage, checked here.
  static bool PayloadExists(const State& s, const std::string& id);
  // Keys of stream_name_to_id and consumer_offsets.
  static std::string StreamNameKey(const std::string& stream_namespace, const std::string& name);
  static std::string OffsetKey(uint64_t stream_id, const std::string& consumer_group);
  void               ReleaseLocks(std::unordered_set<payload::util::UUID>& held);

  std::mutex mutex_;
  State      committed_;

  // Payload locks taken by LockPayload, released when the transaction ends.
  std::mutex                              locks_mutex_;
  std::condition_variable                 locks_cv_;
  std::unordered_set<payload::util::UUID> locked_;
  uint64_t                                committed_version_{0};
};

} // namespace payload::db::memory
