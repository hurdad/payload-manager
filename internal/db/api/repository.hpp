#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "internal/db/api/result.hpp"
#include "internal/db/api/transaction.hpp"
#include "internal/db/model/lineage_record.hpp"
#include "internal/db/model/metadata_event_record.hpp"
#include "internal/db/model/metadata_record.hpp"
#include "internal/db/model/payload_record.hpp"
#include "internal/db/model/stream_consumer_offset_record.hpp"
#include "internal/db/model/stream_entry_record.hpp"
#include "internal/db/model/stream_record.hpp"
#include "internal/util/uuid.hpp"

namespace payload::db {

// A position in the payload listing, which is ordered newest first:
// created_at_ms descending, then id descending, so no two rows tie.
struct PayloadListCursor {
  uint64_t            created_at_ms = 0;
  payload::util::UUID id{};
};

struct PayloadListQuery {
  payload::manager::v1::Tier tier  = payload::manager::v1::TIER_UNSPECIFIED; // UNSPECIFIED = every tier
  int32_t                    limit = 0;                                      // 0 = no limit
  // Return only rows after this one in listing order (exclusive). Unlike an
  // offset, rows inserted or deleted earlier in the order do not shift it.
  std::optional<PayloadListCursor> after;
  // Only payloads carrying every one of these labels with these values.
  std::map<std::string, std::string> labels;
};

/*
  Repository abstraction.

  CRITICAL GUARANTEES:

  - All writes require a Transaction
  - Reads inside a transaction see its writes
  - Version increments are atomic
  - Lease/state correctness depends on this behavior

  The DB is the source of truth for:
    payload state
    metadata
    lineage
*/

class Repository {
 public:
  virtual ~Repository() = default;

  // Whether other processes may write this repository too (a tool or another
  // program on the same Postgres; a second server instance is refused at
  // start-up). In-process change notification then misses
  // their writes, so anything waiting on one has to re-read as well.
  virtual bool SharedAcrossProcesses() const {
    return false;
  }

  // ---------------------------------------------------------------------
  // Transactions
  // ---------------------------------------------------------------------

  virtual std::unique_ptr<Transaction> Begin() = 0;

  // ---------------------------------------------------------------------
  // Payload lifecycle
  // ---------------------------------------------------------------------

  virtual Result InsertPayload(Transaction&, const model::PayloadRecord&) = 0;

  virtual std::optional<model::PayloadRecord> GetPayload(Transaction&, const payload::util::UUID& id) = 0;

  // Payloads in listing order (see PayloadListCursor) matching the query.
  virtual std::vector<model::PayloadRecord> ListPayloads(Transaction&, const PayloadListQuery& query = {}) = 0;

  // How many payloads match the query's tier and labels (limit and cursor ignored).
  virtual int32_t CountPayloads(Transaction&, const PayloadListQuery& query = {}) = 0;

  // Replace a payload's labels with exactly `labels`. NotFound if no payload.
  virtual Result SetPayloadLabels(Transaction&, const payload::util::UUID& id, const std::map<std::string, std::string>& labels) = 0;

  virtual Result UpdatePayload(Transaction&, const model::PayloadRecord&) = 0;

  virtual Result DeletePayload(Transaction&, const payload::util::UUID& id) = 0;

  // At most `limit` payloads whose TTL has passed. Expiry takes them a batch
  // at a time, so a backlog (after downtime, or a large batch sharing a TTL)
  // does not stall the tiering loop behind one enormous delete.
  virtual std::vector<model::PayloadRecord> ListExpiredPayloads(Transaction&, uint64_t now_ms, std::size_t limit = kNoLimit) = 0;

  // Run once at startup, before the caches are built. Every payload not
  // DELETED or EXPIRED gets its version bumped, so descriptors cached before
  // the restart are visibly stale; one left SPILLING by a crash mid-copy goes
  // back to ACTIVE or DURABLE on the tier its record names, where its bytes
  // still are (a spill removes the source only after the new tier commits).
  // The default goes payload by payload; the Postgres repository does it in
  // one statement.
  virtual Result PrepareForRestart(Transaction& tx) {
    for (auto r : ListPayloads(tx)) {
      if (!RestartBump(r)) continue;
      const auto res = UpdatePayload(tx, r);
      if (!res && res.code != ErrorCode::NotFound) return res;
    }
    return Result::Ok();
  }

  // What PrepareForRestart does to one record; false for a record it leaves
  // alone. Public so the cache can apply the same change without re-reading.
  static bool RestartBump(model::PayloadRecord& r) {
    using namespace payload::manager::v1;
    if (r.state == PAYLOAD_STATE_DELETED || r.state == PAYLOAD_STATE_EXPIRED) return false;
    ++r.version;
    if (r.state == PAYLOAD_STATE_SPILLING) {
      const bool durable = r.tier == TIER_DISK_HOT || r.tier == TIER_DISK_COLD || r.tier == TIER_OBJECT;
      r.state            = durable ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
    }
    return true;
  }

  static constexpr std::size_t kNoLimit = static_cast<std::size_t>(-1);

  // ---------------------------------------------------------------------
  // Metadata (current snapshot)
  // ---------------------------------------------------------------------

  // Lock payload `id` (canonical UUID text) until this transaction commits
  // or rolls back, waiting for any other holder. Reads of that payload and
  // its metadata after it return the latest committed state, so a
  // read-modify-write under the lock cannot lose a concurrent update.
  // NotFound when there is no such payload.
  virtual Result LockPayload(Transaction&, const std::string& id) = 0;

  virtual Result UpsertMetadata(Transaction&, const model::MetadataRecord&) = 0;

  virtual std::optional<model::MetadataRecord> GetMetadata(Transaction&, const std::string& id) = 0;

  virtual Result InsertMetadataEvent(Transaction&, const model::MetadataEventRecord&) = 0;

  // ---------------------------------------------------------------------
  // Lineage
  // ---------------------------------------------------------------------

  virtual Result InsertLineage(Transaction&, const model::LineageRecord&) = 0;

  virtual std::vector<model::LineageRecord> GetParents(Transaction&, const std::string& id) = 0;

  virtual std::vector<model::LineageRecord> GetChildren(Transaction&, const std::string& id) = 0;

  // ---------------------------------------------------------------------
  // Streams
  // ---------------------------------------------------------------------

  virtual Result CreateStream(Transaction&, model::StreamRecord&) = 0;

  virtual std::optional<model::StreamRecord> GetStreamByName(Transaction&, const std::string& stream_namespace, const std::string& name) = 0;

  virtual std::optional<model::StreamRecord> GetStreamById(Transaction&, uint64_t stream_id) = 0;

  virtual Result DeleteStreamByName(Transaction&, const std::string& stream_namespace, const std::string& name) = 0;

  virtual Result DeleteStreamById(Transaction&, uint64_t stream_id) = 0;

  // Appends entries while assigning contiguous offsets for the stream.
  virtual Result AppendStreamEntries(Transaction&, uint64_t stream_id, std::vector<model::StreamEntryRecord>& entries) = 0;

  virtual std::vector<model::StreamEntryRecord> ReadStreamEntries(Transaction&, uint64_t stream_id, uint64_t start_offset,
                                                                  std::optional<uint64_t> max_entries,
                                                                  std::optional<uint64_t> min_append_time_ms) = 0;

  virtual std::optional<uint64_t> GetMaxStreamOffset(Transaction&, uint64_t stream_id) = 0;

  virtual std::vector<model::StreamEntryRecord> ReadStreamEntriesRange(Transaction&, uint64_t stream_id, uint64_t start_offset,
                                                                       uint64_t end_offset) = 0;

  virtual Result TrimStreamEntriesToMaxCount(Transaction&, uint64_t stream_id, uint64_t max_entries) = 0;

  virtual Result DeleteStreamEntriesOlderThan(Transaction&, uint64_t stream_id, uint64_t min_append_time_ms) = 0;

  virtual Result CommitConsumerOffset(Transaction&, const model::StreamConsumerOffsetRecord& record) = 0;

  virtual std::optional<model::StreamConsumerOffsetRecord> GetConsumerOffset(Transaction&, uint64_t stream_id, const std::string& consumer_group) = 0;
};

} // namespace payload::db
