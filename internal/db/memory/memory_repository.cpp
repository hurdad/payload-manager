#include "memory_repository.hpp"

#include <algorithm>
#include <chrono>
#include <tuple>

#include "internal/db/api/input_checks.hpp"
#include "internal/util/uuid.hpp"
#include "memory_tx.hpp"

namespace payload::db::memory {

namespace {

uint64_t NowMs() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
}

} // namespace

// Length-prefixed: "a#b" + "c" and "a" + "b#c" used to share a key.
std::string MemoryRepository::StreamNameKey(const std::string& stream_namespace, const std::string& name) {
  return std::to_string(stream_namespace.size()) + ":" + stream_namespace + "#" + name;
}

std::string MemoryRepository::OffsetKey(uint64_t stream_id, const std::string& consumer_group) {
  return std::to_string(stream_id) + "#" + consumer_group;
}

MemoryRepository::MemoryRepository() = default;

std::unique_ptr<db::Transaction> MemoryRepository::Begin() {
  return std::make_unique<MemoryTransaction>(*this);
}

static MemoryTransaction& TX(db::Transaction& tx) {
  return static_cast<MemoryTransaction&>(tx);
}

bool MemoryRepository::PayloadExists(const State& s, const std::string& id) {
  // Canonical spelling only, as the Postgres backend: metadata and lineage
  // are keyed by this text, so "the same UUID written differently" would be
  // a second key for one payload.
  if (!IsCanonicalUuid(id)) return false;
  return s.payloads.contains(payload::util::FromString(id));
}

Result MemoryRepository::InsertPayload(Transaction& t, const model::PayloadRecord& r) {
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  if (s.payloads.contains(r.id)) return Result::Err(ErrorCode::AlreadyExists);
  s.payloads[r.id] = r;
  tx.modified_payload_ids_.insert(r.id);
  return Result::Ok();
}

std::optional<model::PayloadRecord> MemoryRepository::GetPayload(Transaction& t, const payload::util::UUID& id) {
  auto& s  = TX(t).Mutable();
  auto  it = s.payloads.find(id);
  if (it == s.payloads.end()) return std::nullopt;
  return it->second;
}

namespace {
bool Matches(const model::PayloadRecord& r, const PayloadListQuery& q) {
  if (q.tier != payload::manager::v1::TIER_UNSPECIFIED && r.tier != q.tier) return false;
  for (const auto& [k, v] : q.labels) {
    const auto it = r.labels.find(k);
    if (it == r.labels.end() || it->second != v) return false;
  }
  return true;
}
} // namespace

std::vector<model::PayloadRecord> MemoryRepository::ListPayloads(Transaction& t, const PayloadListQuery& q) {
  const auto&                       s = TX(t).View();
  std::vector<model::PayloadRecord> records;
  records.reserve(s.payloads.size());
  const auto key = [](const auto& created, const auto& id) { return std::tie(created, id); };
  for (const auto& [_, record] : s.payloads) {
    if (!Matches(record, q)) continue;
    if (q.after && !(key(record.created_at_ms, record.id) < key(q.after->created_at_ms, q.after->id))) continue;
    records.push_back(record);
  }
  // Newest first, id breaking ties, exactly as Postgres orders them: UUIDs
  // compare bytewise there and as std::array here.
  std::sort(records.begin(), records.end(), [&](const auto& a, const auto& b) { return key(a.created_at_ms, a.id) > key(b.created_at_ms, b.id); });
  if (q.limit > 0 && records.size() > static_cast<size_t>(q.limit)) records.resize(static_cast<size_t>(q.limit));
  return records;
}

int32_t MemoryRepository::CountPayloads(Transaction& t, const PayloadListQuery& q) {
  int32_t count = 0;
  for (const auto& [_, record] : TX(t).View().payloads) {
    if (Matches(record, q)) ++count;
  }
  return count;
}

Result MemoryRepository::SetPayloadLabels(Transaction& t, const payload::util::UUID& id, const std::map<std::string, std::string>& labels) {
  auto& tx = TX(t);
  auto  it = tx.Mutable().payloads.find(id);
  if (it == tx.Mutable().payloads.end()) return Result::Err(ErrorCode::NotFound);
  it->second.labels = labels;
  tx.modified_payload_ids_.insert(id);
  return Result::Ok();
}

Result MemoryRepository::UpdatePayload(Transaction& t, const model::PayloadRecord& r) {
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  auto  it = s.payloads.find(r.id);
  if (it == s.payloads.end()) return Result::Err(ErrorCode::NotFound);
  auto labels       = std::move(it->second.labels); // as Postgres: UPDATE does not touch labels
  it->second        = r;
  it->second.labels = std::move(labels);
  tx.modified_payload_ids_.insert(r.id);
  return Result::Ok();
}

Result MemoryRepository::DeletePayload(Transaction& t, const payload::util::UUID& id) {
  auto&      tx  = TX(t);
  auto&      s   = tx.Mutable();
  const auto key = payload::util::ToString(id);
  s.payloads.erase(id);
  s.metadata.erase(key);
  // Postgres cascades these through foreign keys; match it. Removing an
  // entry from before this transaction's own appends moves their start back.
  auto erase_tracked = [](auto& vec, size_t& base, auto&& pred) {
    size_t kept = 0, new_base = base;
    for (size_t i = 0; i < vec.size(); ++i) {
      if (pred(vec[i])) {
        if (i < base) --new_base;
        continue;
      }
      if (kept != i) vec[kept] = std::move(vec[i]);
      ++kept;
    }
    vec.resize(kept);
    base = new_base;
  };
  erase_tracked(s.lineage, tx.lineage_base_, [&](const model::LineageRecord& e) { return e.parent_id == key || e.child_id == key; });
  erase_tracked(s.metadata_events, tx.events_base_, [&](const model::MetadataEventRecord& e) { return e.id == key; });
  tx.deleted_payload_ids_.insert(id);
  tx.modified_payload_ids_.erase(id);
  tx.deleted_metadata_ids_.insert(payload::util::ToString(id));
  tx.modified_metadata_ids_.erase(payload::util::ToString(id));
  return Result::Ok();
}

std::vector<model::PayloadRecord> MemoryRepository::ListExpiredPayloads(Transaction& t, uint64_t now_ms, std::size_t limit) {
  std::vector<model::PayloadRecord> out;
  for (const auto& [_, record] : TX(t).View().payloads) {
    if (record.expires_at_ms > 0 && record.expires_at_ms <= now_ms) {
      out.push_back(record);
    }
  }
  // Soonest expired first, as Postgres orders them, so a limited batch is the
  // same batch on both.
  std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) {
    return a.expires_at_ms != b.expires_at_ms ? a.expires_at_ms < b.expires_at_ms : payload::util::ToString(a.id) < payload::util::ToString(b.id);
  });
  if (out.size() > limit) out.resize(limit);
  return out;
}

Result MemoryRepository::LockPayload(Transaction& t, const std::string& id) {
  auto& tx = TX(t);
  if (!IsCanonicalUuid(id)) return Result::Err(ErrorCode::NotFound, "payload " + id + " does not exist");
  const payload::util::UUID uuid = payload::util::FromString(id);
  if (!tx.held_locks_.contains(uuid)) {
    std::unique_lock lock(locks_mutex_);
    locks_cv_.wait(lock, [&] { return !locked_.contains(uuid); });
    locked_.insert(uuid);
    tx.held_locks_.insert(uuid);
  }
  // The snapshot was taken when the transaction began, possibly before the
  // previous holder committed. Re-read this payload's rows, as Postgres's
  // READ COMMITTED does for a statement after SELECT ... FOR UPDATE, unless
  // this transaction has already written them.
  std::scoped_lock lock(mutex_);
  auto&            w = tx.Mutable();
  if (!tx.modified_payload_ids_.contains(uuid) && !tx.deleted_payload_ids_.contains(uuid)) {
    if (auto it = committed_.payloads.find(uuid); it != committed_.payloads.end()) {
      w.payloads[uuid] = it->second;
    } else {
      w.payloads.erase(uuid);
    }
  }
  if (!tx.modified_metadata_ids_.contains(id) && !tx.deleted_metadata_ids_.contains(id)) {
    if (auto it = committed_.metadata.find(id); it != committed_.metadata.end()) {
      w.metadata[id] = it->second;
    } else {
      w.metadata.erase(id);
    }
  }
  if (!w.payloads.contains(uuid)) return Result::Err(ErrorCode::NotFound, "payload " + id + " does not exist");
  return Result::Ok();
}

void MemoryRepository::ReleaseLocks(std::unordered_set<payload::util::UUID>& held) {
  if (held.empty()) return;
  {
    std::scoped_lock lock(locks_mutex_);
    for (const auto& id : held) locked_.erase(id);
  }
  held.clear();
  locks_cv_.notify_all();
}

Result MemoryRepository::UpsertMetadata(Transaction& t, const model::MetadataRecord& r) {
  auto& tx = TX(t);
  // Throws InvalidArgument for a document that is not JSON; see
  // NormalizeMetadataJson. Before the existence check, as in Postgres, where
  // the foreign key is only consulted by the statement itself.
  std::string json = NormalizeMetadataJson(r.json);
  if (!PayloadExists(tx.View(), r.id)) return Result::Err(ErrorCode::NotFound, "payload " + r.id + " does not exist");
  auto& stored = tx.Mutable().metadata[r.id];
  stored       = r;
  stored.json  = std::move(json);
  tx.modified_metadata_ids_.insert(r.id);
  tx.deleted_metadata_ids_.erase(r.id);
  return Result::Ok();
}

std::optional<model::MetadataRecord> MemoryRepository::GetMetadata(Transaction& t, const std::string& id) {
  auto& s  = TX(t).Mutable();
  auto  it = s.metadata.find(id);
  if (it == s.metadata.end()) return std::nullopt;
  return it->second;
}

Result MemoryRepository::InsertMetadataEvent(Transaction& t, const model::MetadataEventRecord& r) {
  auto& s = TX(t).Mutable();
  if (!PayloadExists(s, r.id)) return Result::Err(ErrorCode::NotFound, "payload " + r.id + " does not exist");
  s.metadata_events.push_back(r);
  return Result::Ok();
}

Result MemoryRepository::InsertLineage(Transaction& t, const model::LineageRecord& r) {
  auto& s = TX(t).Mutable();
  if (!PayloadExists(s, r.parent_id)) return Result::Err(ErrorCode::NotFound, "parent payload " + r.parent_id + " does not exist");
  if (!PayloadExists(s, r.child_id)) return Result::Err(ErrorCode::NotFound, "child payload " + r.child_id + " does not exist");
  // An edge is (parent, child): adding it again is a no-op, as in Postgres.
  for (const auto& e : s.lineage) {
    if (e.parent_id == r.parent_id && e.child_id == r.child_id) return Result::Ok();
  }
  s.lineage.push_back(r);
  return Result::Ok();
}

std::vector<model::LineageRecord> MemoryRepository::GetParents(Transaction& t, const std::string& id) {
  std::vector<model::LineageRecord> out;
  for (auto& e : TX(t).View().lineage)
    if (e.child_id == id) out.push_back(e);
  return out;
}

std::vector<model::LineageRecord> MemoryRepository::GetChildren(Transaction& t, const std::string& id) {
  std::vector<model::LineageRecord> out;
  for (auto& e : TX(t).View().lineage)
    if (e.parent_id == id) out.push_back(e);
  return out;
}

Result MemoryRepository::CreateStream(Transaction& t, model::StreamRecord& r) {
  CheckStreamRetention(r);
  auto&      tx  = TX(t);
  auto&      s   = tx.Mutable();
  const auto key = StreamNameKey(r.stream_namespace, r.name);
  if (s.stream_name_to_id.contains(key)) {
    return Result::Err(ErrorCode::AlreadyExists);
  }

  if (r.stream_id == 0) {
    r.stream_id = s.next_stream_id++;
  } else {
    s.next_stream_id = std::max(s.next_stream_id, r.stream_id + 1);
  }
  if (r.created_at_ms == 0) {
    r.created_at_ms = NowMs();
  }

  s.streams[r.stream_id]   = r;
  s.stream_name_to_id[key] = r.stream_id;
  s.next_stream_offset.try_emplace(r.stream_id, 0);
  tx.modified_stream_ids_.insert(r.stream_id);
  return Result::Ok();
}

std::optional<model::StreamRecord> MemoryRepository::GetStreamByName(Transaction& t, const std::string& stream_namespace, const std::string& name) {
  auto&      s   = TX(t).View();
  const auto key = StreamNameKey(stream_namespace, name);
  const auto it  = s.stream_name_to_id.find(key);
  if (it == s.stream_name_to_id.end()) {
    return std::nullopt;
  }
  return GetStreamById(t, it->second);
}

std::optional<model::StreamRecord> MemoryRepository::GetStreamById(Transaction& t, uint64_t stream_id) {
  auto&      s  = TX(t).View();
  const auto it = s.streams.find(stream_id);
  if (it == s.streams.end()) {
    return std::nullopt;
  }
  return it->second;
}

Result MemoryRepository::DeleteStreamByName(Transaction& t, const std::string& stream_namespace, const std::string& name) {
  auto&      s   = TX(t).Mutable();
  const auto key = StreamNameKey(stream_namespace, name);
  const auto it  = s.stream_name_to_id.find(key);
  if (it == s.stream_name_to_id.end()) {
    return Result::Ok();
  }
  return DeleteStreamById(t, it->second);
}

Result MemoryRepository::DeleteStreamById(Transaction& t, uint64_t stream_id) {
  auto&      tx  = TX(t);
  auto&      s   = tx.Mutable();
  const auto sit = s.streams.find(stream_id);
  if (sit == s.streams.end()) {
    return Result::Ok();
  }
  tx.modified_stream_ids_.insert(stream_id);

  s.stream_name_to_id.erase(StreamNameKey(sit->second.stream_namespace, sit->second.name));
  s.streams.erase(stream_id);
  s.stream_entries.erase(stream_id);
  s.next_stream_offset.erase(stream_id);

  for (auto it = s.consumer_offsets.begin(); it != s.consumer_offsets.end();) {
    if (it->second.stream_id == stream_id) {
      it = s.consumer_offsets.erase(it);
    } else {
      ++it;
    }
  }
  return Result::Ok();
}

Result MemoryRepository::AppendStreamEntries(Transaction& t, uint64_t stream_id, std::vector<model::StreamEntryRecord>& entries) {
  for (const auto& entry : entries) CheckStreamEntry(entry);
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  if (!s.streams.contains(stream_id)) {
    return Result::Err(ErrorCode::NotFound);
  }
  tx.modified_stream_ids_.insert(stream_id);

  uint64_t next_offset    = s.next_stream_offset[stream_id];
  auto&    stream_entries = s.stream_entries[stream_id];
  for (auto& entry : entries) {
    entry.stream_id = stream_id;
    entry.offset    = next_offset++;
    if (entry.append_time_ms == 0) {
      entry.append_time_ms = NowMs();
    }
    stream_entries.push_back(entry);
  }
  s.next_stream_offset[stream_id] = next_offset;
  return Result::Ok();
}

std::vector<model::StreamEntryRecord> MemoryRepository::ReadStreamEntries(Transaction& t, uint64_t stream_id, uint64_t start_offset,
                                                                          std::optional<uint64_t> max_entries,
                                                                          std::optional<uint64_t> min_append_time_ms) {
  std::vector<model::StreamEntryRecord> out;
  const auto&                           s  = TX(t).View();
  const auto                            it = s.stream_entries.find(stream_id);
  if (it == s.stream_entries.end()) {
    return out;
  }

  for (const auto& entry : it->second) {
    if (entry.offset < start_offset) {
      continue;
    }
    if (min_append_time_ms.has_value() && entry.append_time_ms < *min_append_time_ms) {
      continue;
    }
    out.push_back(entry);
    if (max_entries.has_value() && out.size() >= *max_entries) {
      break;
    }
  }
  return out;
}

std::optional<uint64_t> MemoryRepository::GetMaxStreamOffset(Transaction& t, uint64_t stream_id) {
  const auto& s  = TX(t).View();
  const auto  it = s.stream_entries.find(stream_id);
  if (it == s.stream_entries.end() || it->second.empty()) {
    return std::nullopt;
  }
  return it->second.back().offset;
}

std::vector<model::StreamEntryRecord> MemoryRepository::ReadStreamEntriesRange(Transaction& t, uint64_t stream_id, uint64_t start_offset,
                                                                               uint64_t end_offset) {
  std::vector<model::StreamEntryRecord> out;
  const auto&                           s  = TX(t).View();
  const auto                            it = s.stream_entries.find(stream_id);
  if (it == s.stream_entries.end()) {
    return out;
  }

  for (const auto& entry : it->second) {
    if (entry.offset < start_offset || entry.offset > end_offset) {
      continue;
    }
    out.push_back(entry);
  }
  return out;
}

Result MemoryRepository::TrimStreamEntriesToMaxCount(Transaction& t, uint64_t stream_id, uint64_t max_entries) {
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  auto  it = s.stream_entries.find(stream_id);
  if (it == s.stream_entries.end() || max_entries == 0) {
    return Result::Ok();
  }

  auto& entries = it->second;
  if (entries.size() <= max_entries) {
    return Result::Ok();
  }

  tx.modified_stream_ids_.insert(stream_id);
  const auto remove_count = entries.size() - static_cast<size_t>(max_entries);
  entries.erase(entries.begin(), entries.begin() + static_cast<std::ptrdiff_t>(remove_count));
  return Result::Ok();
}

Result MemoryRepository::DeleteStreamEntriesOlderThan(Transaction& t, uint64_t stream_id, uint64_t min_append_time_ms) {
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  auto  it = s.stream_entries.find(stream_id);
  if (it == s.stream_entries.end()) {
    return Result::Ok();
  }
  tx.modified_stream_ids_.insert(stream_id);

  auto& entries = it->second;
  entries.erase(std::remove_if(entries.begin(), entries.end(),
                               [&](const model::StreamEntryRecord& entry) { return entry.append_time_ms < min_append_time_ms; }),
                entries.end());
  return Result::Ok();
}

Result MemoryRepository::CommitConsumerOffset(Transaction& t, const model::StreamConsumerOffsetRecord& record) {
  CheckConsumerOffset(record);
  auto& tx = TX(t);
  auto& s  = tx.Mutable();
  if (!s.streams.contains(record.stream_id)) {
    return Result::Err(ErrorCode::NotFound);
  }

  auto updated = record;
  if (updated.updated_at_ms == 0) {
    updated.updated_at_ms = NowMs();
  }
  const auto key          = OffsetKey(updated.stream_id, updated.consumer_group);
  s.consumer_offsets[key] = std::move(updated);
  tx.modified_offset_keys_.insert(key);
  return Result::Ok();
}

std::optional<model::StreamConsumerOffsetRecord> MemoryRepository::GetConsumerOffset(Transaction& t, uint64_t stream_id,
                                                                                     const std::string& consumer_group) {
  const auto& s  = TX(t).View();
  const auto  it = s.consumer_offsets.find(OffsetKey(stream_id, consumer_group));
  if (it == s.consumer_offsets.end()) {
    return std::nullopt;
  }
  return it->second;
}

} // namespace payload::db::memory
