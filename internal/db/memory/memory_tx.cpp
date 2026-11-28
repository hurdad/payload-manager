#include "memory_tx.hpp"

#include <stdexcept>
#include <vector>

namespace payload::db::memory {

MemoryTransaction::MemoryTransaction(MemoryRepository& repo) : repo_(repo) {
  std::scoped_lock lock(repo_.mutex_);
  working_      = repo_.committed_; // NOLINT(cppcoreguidelines-prefer-member-initializer): the snapshot must be taken under the lock
  events_base_  = working_.metadata_events.size();
  lineage_base_ = working_.lineage.size();
}

MemoryTransaction::~MemoryTransaction() {
  if (!committed_ && !rolled_back_) Rollback();
}

void MemoryTransaction::Commit() {
  CommitLocked();
  repo_.ReleaseLocks(held_locks_);
}

void MemoryTransaction::CommitLocked() {
  std::scoped_lock lock(repo_.mutex_);

  // Per-key merge for payloads: apply only the keys this transaction touched
  // so that concurrent transactions on different keys never conflict.
  // (Mirrors the row-level isolation of the real Postgres back-end.)
  for (const auto& id : modified_payload_ids_) {
    auto it = working_.payloads.find(id);
    if (it != working_.payloads.end()) {
      repo_.committed_.payloads[id] = it->second;
    }
  }
  for (const auto& id : deleted_payload_ids_) {
    repo_.committed_.payloads.erase(id);
  }

  // Per-key merge for metadata.
  for (const auto& id : modified_metadata_ids_) {
    auto it = working_.metadata.find(id);
    if (it != working_.metadata.end()) {
      repo_.committed_.metadata[id] = it->second;
    }
  }
  for (const auto& id : deleted_metadata_ids_) {
    repo_.committed_.metadata.erase(id);
  }

  // Events and lineage: append what this transaction added. New entries are
  // the ones past the snapshot's size, counted from when the transaction
  // began; counting from the committed size instead dropped this
  // transaction's rows whenever another one had committed in between.
  // DeletePayload keeps events_base_/lineage_base_ pointing at that tail.
  auto append_new = [](auto& dst, const auto& src, size_t snapshot, auto&& same) {
    for (size_t i = snapshot; i < src.size(); ++i) {
      bool dup = false;
      for (const auto& e : dst) dup = dup || same(e, src[i]);
      if (!dup) dst.push_back(src[i]);
    }
  };
  append_new(repo_.committed_.metadata_events, working_.metadata_events, events_base_, [](const auto&, const auto&) { return false; });
  append_new(repo_.committed_.lineage, working_.lineage, lineage_base_,
             [](const auto& a, const auto& b) { return a.parent_id == b.parent_id && a.child_id == b.child_id; });
  // Cascade deletes into rows other transactions committed meanwhile.
  for (const auto& id : deleted_payload_ids_) {
    const auto key = payload::util::ToString(id);
    std::erase_if(repo_.committed_.lineage, [&](const auto& e) { return e.parent_id == key || e.child_id == key; });
    std::erase_if(repo_.committed_.metadata_events, [&](const auto& e) { return e.id == key; });
  }

  // Stream state: merge streams / entries that this transaction modified by
  // replacing only keys present in the working_ diff vs. the snapshot.
  // For simplicity, replace the entire stream state (streams are rarely
  // written concurrently in practice).
  repo_.committed_.streams            = working_.streams;
  repo_.committed_.stream_name_to_id  = working_.stream_name_to_id;
  repo_.committed_.stream_entries     = working_.stream_entries;
  repo_.committed_.consumer_offsets   = working_.consumer_offsets;
  repo_.committed_.next_stream_offset = working_.next_stream_offset;
  repo_.committed_.next_stream_id     = working_.next_stream_id;

  repo_.committed_version_++;
  committed_ = true;
}

void MemoryTransaction::Rollback() {
  rolled_back_ = true;
  repo_.ReleaseLocks(held_locks_);
}

} // namespace payload::db::memory