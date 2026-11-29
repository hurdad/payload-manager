#pragma once

#include <unordered_set>

#include "internal/db/api/transaction.hpp"
#include "internal/util/uuid.hpp"
#include "memory_repository.hpp"

namespace payload::db::memory {

/*
  Transaction = snapshot + write set

  Commit uses per-key merging -- payloads, metadata, and per stream for
  streams and consumer offsets -- so that concurrent transactions operating
  on different keys never conflict.  This matches the
  row-level isolation behaviour of the real Postgres repository.
*/

class MemoryTransaction final : public db::Transaction {
 public:
  explicit MemoryTransaction(MemoryRepository& repo);
  ~MemoryTransaction() override;

  void Commit() override;
  void Rollback() override;
  bool IsCommitted() const override {
    return committed_;
  }

  MemoryRepository::State& Mutable() {
    return working_;
  }
  const MemoryRepository::State& View() const {
    return working_;
  }

  // Write-set tracking: populated by the repository mutation methods so that
  // Commit can merge only the touched keys rather than replacing the whole state.
  std::unordered_set<payload::util::UUID> modified_payload_ids_;
  std::unordered_set<payload::util::UUID> deleted_payload_ids_;
  std::unordered_set<std::string>         modified_metadata_ids_;
  std::unordered_set<std::string>         deleted_metadata_ids_;
  // Streams this transaction created, appended to, trimmed or deleted, and
  // the consumer-offset keys it wrote. Commit applies only these.
  std::unordered_set<uint64_t>    modified_stream_ids_;
  std::unordered_set<std::string> modified_offset_keys_;
  // Where this transaction's own appends start in working_'s event and
  // lineage vectors. Commit appends from here; removals before it move it.
  size_t events_base_  = 0;
  size_t lineage_base_ = 0;
  // Payloads this transaction holds the LockPayload lock on.
  std::unordered_set<payload::util::UUID> held_locks_;

 private:
  void CommitLocked();

  MemoryRepository&       repo_;
  MemoryRepository::State working_;
  bool                    committed_   = false;
  bool                    rolled_back_ = false;
};

} // namespace payload::db::memory
