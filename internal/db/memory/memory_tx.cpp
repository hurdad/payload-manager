#include "memory_tx.hpp"

#include <algorithm>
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

  // Whether a payload is there now, with this transaction's own inserts and
  // deletes applied. Metadata, events and lineage were checked against the
  // snapshot when they were written; a Delete that committed since then has
  // already cascaded, and writing them now would leave rows for a payload
  // that no longer exists. Postgres cannot end up there: the writer holds a
  // key-share lock on the payload row, so the delete waits and then cascades
  // over what the writer added. Dropping the rows here is that same order.
  const auto exists = [&](const std::string& id) { return MemoryRepository::PayloadExists(repo_.committed_, id); };

  // Per-key merge for metadata.
  for (const auto& id : modified_metadata_ids_) {
    auto it = working_.metadata.find(id);
    if (it != working_.metadata.end() && exists(id)) {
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
  auto append_new = [](auto& dst, const auto& src, size_t snapshot, auto&& same, auto&& still_wanted) {
    for (size_t i = snapshot; i < src.size(); ++i) {
      if (!still_wanted(src[i])) continue;
      bool dup = false;
      for (const auto& e : dst) dup = dup || same(e, src[i]);
      if (!dup) dst.push_back(src[i]);
    }
  };
  append_new(
      repo_.committed_.metadata_events, working_.metadata_events, events_base_, [](const auto&, const auto&) { return false; },
      [&](const auto& e) { return exists(e.id); });
  append_new(
      repo_.committed_.lineage, working_.lineage, lineage_base_,
      [](const auto& a, const auto& b) { return a.parent_id == b.parent_id && a.child_id == b.child_id; },
      [&](const auto& e) { return exists(e.parent_id) && exists(e.child_id); });
  // Cascade deletes into rows other transactions committed meanwhile.
  for (const auto& id : deleted_payload_ids_) {
    const auto key = payload::util::ToString(id);
    std::erase_if(repo_.committed_.lineage, [&](const auto& e) { return e.parent_id == key || e.child_id == key; });
    std::erase_if(repo_.committed_.metadata_events, [&](const auto& e) { return e.id == key; });
  }

  // Stream state, per stream like payloads above. It used to replace all of
  // it with this transaction's snapshot, so any transaction that committed
  // after an append it had not seen -- a payload Allocate, an append to a
  // different stream -- erased that append, and the next one reused its
  // offsets. Appends to one stream are serialized by StreamService, which
  // holds the stream's lock from before Begin until after Commit, so the
  // snapshot of a stream this transaction writes is current.
  auto& c = repo_.committed_;
  for (const uint64_t id : modified_stream_ids_) {
    const auto it = working_.streams.find(id);
    if (it == working_.streams.end()) { // deleted here
      if (const auto cit = c.streams.find(id); cit != c.streams.end()) {
        const auto key = MemoryRepository::StreamNameKey(cit->second.stream_namespace, cit->second.name);
        if (const auto nit = c.stream_name_to_id.find(key); nit != c.stream_name_to_id.end() && nit->second == id) c.stream_name_to_id.erase(nit);
        c.streams.erase(cit);
      }
      c.stream_entries.erase(id);
      c.next_stream_offset.erase(id);
      std::erase_if(c.consumer_offsets, [&](const auto& kv) { return kv.second.stream_id == id; });
      continue;
    }
    c.streams[id]                                                                                      = it->second;
    c.stream_name_to_id[MemoryRepository::StreamNameKey(it->second.stream_namespace, it->second.name)] = id;
    if (const auto eit = working_.stream_entries.find(id); eit != working_.stream_entries.end()) {
      c.stream_entries[id] = eit->second;
    } else {
      c.stream_entries.erase(id);
    }
    if (const auto oit = working_.next_stream_offset.find(id); oit != working_.next_stream_offset.end()) {
      c.next_stream_offset[id] = std::max(c.next_stream_offset[id], oit->second);
    }
  }
  for (const auto& key : modified_offset_keys_) {
    const auto it = working_.consumer_offsets.find(key);
    // Skip a group whose stream another transaction deleted meanwhile.
    if (it != working_.consumer_offsets.end() && c.streams.contains(it->second.stream_id)) c.consumer_offsets[key] = it->second;
  }
  c.next_stream_id = std::max(c.next_stream_id, working_.next_stream_id);

  repo_.committed_version_++;
  committed_ = true;
}

void MemoryTransaction::Rollback() {
  rolled_back_ = true;
  repo_.ReleaseLocks(held_locks_);
}

} // namespace payload::db::memory