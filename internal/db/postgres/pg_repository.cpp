#include "pg_repository.hpp"

#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>

#include <algorithm>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>

#include "internal/db/api/input_checks.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"
#include "labels_json.hpp"
#include "payload/manager/v1.hpp"

namespace payload::db::postgres {

namespace {

/*
  Validate against the enum's own descriptor rather than a hardcoded range.

  The bounds used to be written out by hand (Tier was 0..4), so adding a value
  silently broke reading any row that used it: TIER_VOID = 5 already could not
  round-trip, and TIER_RAM_RING = 6 would have been the second instance of the
  same bug. protoc generates <Enum>_IsValid for exactly this, and it tracks the
  proto definition automatically.
*/
template <typename Enum, typename IsValidFn>
Enum CheckedEnumCast(int raw, IsValidFn is_valid, const char* field_name) {
  if (!is_valid(raw)) {
    throw std::runtime_error(std::string("pg_repository: out-of-range value for ") + field_name + ": " + std::to_string(raw));
  }
  return static_cast<Enum>(raw);
}

uint64_t ClampToBigint(uint64_t v) {
  return std::min(v, static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
}

// to_timestamp() ends in the year 294276. Nothing is appended after a time
// this far out (about the year 255000), so comparing against it instead of a
// larger value changes no answer.
constexpr uint64_t kMaxTimestampMs = 8'000'000'000'000'000ull;

} // namespace

PgRepository::PgRepository(std::shared_ptr<PgPool> pool) : pool_(std::move(pool)) {
}

std::unique_ptr<db::Transaction> PgRepository::Begin() {
  return std::make_unique<PgTransaction>(pool_);
}

PgTransaction& PgRepository::TX(Transaction& t) {
  return static_cast<PgTransaction&>(t);
}

// One payload row, in the column order every payload SELECT here uses:
// id,tier,state,size_bytes,version,expires_at_ms,no_evict,eviction_priority,
// spill_target,created_at_ms,min_residency_tier,require_durable,labels::text.
// GetPayload, ListPayloads and ListExpiredPayloads each had a copy of this.
template <typename Row>
model::PayloadRecord PayloadFromRow(const Row& row) {
  model::PayloadRecord r;
  r.id         = payload::util::FromString(row[0].c_str());
  r.tier       = CheckedEnumCast<payload::manager::v1::Tier>(row[1].template as<int>(), payload::manager::v1::Tier_IsValid, "tier");
  r.state      = CheckedEnumCast<payload::manager::v1::PayloadState>(row[2].template as<int>(), payload::manager::v1::PayloadState_IsValid, "state");
  r.size_bytes = row[3].template as<uint64_t>();
  r.version    = row[4].template as<uint64_t>();
  r.expires_at_ms      = row[5].is_null() ? 0 : row[5].template as<uint64_t>();
  r.no_evict           = row[6].template as<int>() != 0;
  r.eviction_priority  = row[7].template as<int>();
  r.spill_target       = row[8].template as<int>();
  r.created_at_ms      = row[9].is_null() ? 0 : row[9].template as<uint64_t>();
  r.min_residency_tier = row[10].is_null() ? 0 : row[10].template as<int>();
  r.require_durable    = row[11].is_null() ? false : (row[11].template as<int>() != 0);
  r.labels             = LabelsFromJson(row[12].is_null() ? "{}" : row[12].c_str());
  return r;
}

Result PgRepository::Translate(const std::exception& e) {
  // A missing referenced payload (metadata, events, lineage) is the caller's
  // NotFound, and a duplicate key is AlreadyExists, as the in-memory backend
  // reports them; anything else is ours.
  if (dynamic_cast<const pqxx::foreign_key_violation*>(&e)) return Result::Err(ErrorCode::NotFound, e.what());
  if (dynamic_cast<const pqxx::unique_violation*>(&e)) return Result::Err(ErrorCode::AlreadyExists, e.what());
  return Result::Err(ErrorCode::InternalError, e.what());
}

Result PgRepository::InsertPayload(Transaction& t, const model::PayloadRecord& r) {
  try {
    TX(t).Work().exec(
        pqxx::prepped{"insert_payload"},
        pqxx::params{payload::util::ToString(r.id), (int)r.tier, (int)r.state, r.size_bytes, r.version, r.expires_at_ms, (int)r.no_evict,
                     r.eviction_priority, r.spill_target, r.created_at_ms, r.min_residency_tier, (int)r.require_durable, LabelsToJson(r.labels)});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::optional<model::PayloadRecord> PgRepository::GetPayload(Transaction& t, const payload::util::UUID& id) {
  try {
    auto res = TX(t).Work().exec(pqxx::prepped{"get_payload"}, pqxx::params{payload::util::ToString(id)});
    if (res.empty()) return std::nullopt;

    return PayloadFromRow(res[0]);
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetPayload failed: ") + e.what());
  }
}

std::vector<model::PayloadRecord> PgRepository::ListPayloads(Transaction& t, const PayloadListQuery& q) {
  try {
    std::string sql =
        "SELECT "
        "id,tier,state,size_bytes,version,expires_at_ms,no_evict,eviction_priority,spill_target,created_at_ms,min_residency_tier,require_durable,"
        "labels::text FROM payload WHERE TRUE";
    pqxx::params params;
    int          n = 0;
    if (q.tier != payload::manager::v1::TIER_UNSPECIFIED) {
      sql += " AND tier=$" + std::to_string(++n);
      params.append(static_cast<int>(q.tier));
    }
    if (!q.labels.empty()) {
      // Containment, served by the GIN (jsonb_path_ops) index on labels.
      sql += " AND labels @> $" + std::to_string(++n) + "::jsonb";
      params.append(LabelsToJson(q.labels));
    }
    if (q.after) {
      // A row comparison, so (created_at_ms DESC, id DESC) indexes serve it.
      sql += " AND (created_at_ms, id) < ($" + std::to_string(n + 1) + ", $" + std::to_string(n + 2) + "::uuid)";
      n += 2;
      params.append(static_cast<int64_t>(q.after->created_at_ms));
      params.append(payload::util::ToString(q.after->id));
    }
    sql += " ORDER BY created_at_ms DESC, id DESC";
    if (q.limit > 0) {
      sql += " LIMIT $" + std::to_string(++n);
      params.append(static_cast<int64_t>(q.limit));
    }
    const pqxx::result res = TX(t).Work().exec(sql, params);

    std::vector<model::PayloadRecord> records;
    records.reserve(res.size());
    for (const auto& row : res) records.push_back(PayloadFromRow(row));
    return records;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("ListPayloads failed: ") + e.what());
  }
}

int32_t PgRepository::CountPayloads(Transaction& t, const PayloadListQuery& q) {
  try {
    std::string  sql = "SELECT COUNT(*) FROM payload WHERE TRUE";
    pqxx::params params;
    int          n = 0;
    if (q.tier != payload::manager::v1::TIER_UNSPECIFIED) {
      sql += " AND tier=$" + std::to_string(++n);
      params.append(static_cast<int>(q.tier));
    }
    if (!q.labels.empty()) {
      sql += " AND labels @> $" + std::to_string(++n) + "::jsonb";
      params.append(LabelsToJson(q.labels));
    }
    const auto res = TX(t).Work().exec(sql, params);
    return res.empty() ? 0 : res[0][0].as<int32_t>();
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("CountPayloads failed: ") + e.what());
  }
}

Result PgRepository::SetPayloadLabels(Transaction& t, const payload::util::UUID& id, const std::map<std::string, std::string>& labels) {
  try {
    const auto res =
        TX(t).Work().exec("UPDATE payload SET labels=$2::jsonb WHERE id=$1;", pqxx::params{payload::util::ToString(id), LabelsToJson(labels)});
    if (res.affected_rows() == 0) return Result::Err(ErrorCode::NotFound);
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}
Result PgRepository::UpdatePayload(Transaction& t, const model::PayloadRecord& r) {
  try {
    const auto res =
        TX(t).Work().exec(pqxx::prepped{"update_payload"},
                          pqxx::params{payload::util::ToString(r.id), (int)r.tier, (int)r.state, r.size_bytes, r.version, r.expires_at_ms,
                                       (int)r.no_evict, r.eviction_priority, r.spill_target, r.min_residency_tier, (int)r.require_durable});
    // An UPDATE that matches nothing is not an error to Postgres. It is to
    // the caller: the payload it meant to change is gone (deleted or expired
    // meanwhile), and the in-memory backend has always said so.
    if (res.affected_rows() == 0) return Result::Err(ErrorCode::NotFound, "payload " + payload::util::ToString(r.id) + " does not exist");
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::vector<model::PayloadRecord> PgRepository::ListExpiredPayloads(Transaction& t, uint64_t now_ms, std::size_t limit) {
  try {
    // No limit is INT64_MAX: LIMIT takes a bigint.
    const auto bound = static_cast<int64_t>(std::min<std::size_t>(limit, static_cast<std::size_t>(std::numeric_limits<int64_t>::max())));
    auto       res   = TX(t).Work().exec(
        "SELECT "
                "id,tier,state,size_bytes,version,expires_at_ms,no_evict,eviction_priority,spill_target,created_at_ms,min_residency_tier,require_durable,"
                "labels::text FROM payload"
                " WHERE expires_at_ms > 0 AND expires_at_ms <= $1 ORDER BY expires_at_ms, id::text LIMIT $2;",
        pqxx::params{now_ms, bound});

    std::vector<model::PayloadRecord> records;
    records.reserve(res.size());
    for (const auto& row : res) records.push_back(PayloadFromRow(row));
    return records;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("ListExpiredPayloads failed: ") + e.what());
  }
}

Result PgRepository::PrepareForRestart(Transaction& t) {
  try {
    // Repository::RestartBump, as one statement: a million payloads used to
    // be a million UPDATE round trips before the server listened.
    TX(t).Work().exec(
        "UPDATE payload SET version = version + 1,"
        " state = CASE WHEN state = 3 THEN (CASE WHEN tier IN (3, 4, 7) THEN 4 ELSE 2 END) ELSE state END"
        " WHERE state NOT IN (7, 8);");
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::DeletePayload(Transaction& t, const payload::util::UUID& id) {
  try {
    TX(t).Work().exec(pqxx::prepped{"delete_payload"}, pqxx::params{payload::util::ToString(id)});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::UpsertMetadata(Transaction& t, const model::MetadataRecord& r) {
  // Throws InvalidArgument for a document that is not JSON; see
  // NormalizeMetadataJson. An empty document is kept as a JSONB null (the
  // column is NOT NULL) and read back as empty by GetMetadata.
  const std::string json = NormalizeMetadataJson(r.json);
  if (!IsCanonicalUuid(r.id)) return Result::Err(ErrorCode::NotFound, "payload " + r.id + " does not exist");
  try {
    TX(t).Work().exec(
        "INSERT INTO payload_metadata(id,json,schema,updated_at_ms) VALUES($1,$2::jsonb,$3,$4) "
        "ON CONFLICT(id) DO UPDATE SET json=EXCLUDED.json,schema=EXCLUDED.schema,updated_at_ms=EXCLUDED.updated_at_ms;",
        pqxx::params{r.id, json.empty() ? std::string("null") : json, r.schema, r.updated_at_ms});
    return Result::Ok();
  } catch (const pqxx::data_exception& e) {
    // The id is a UUID and the document passed the check above, so what
    // Postgres still refuses to convert is in the document or the schema
    // name: the caller's data, not a database fault.
    throw payload::util::InvalidArgument(std::string("metadata cannot be stored: ") + e.what());
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::optional<model::MetadataRecord> PgRepository::GetMetadata(Transaction& t, const std::string& id) {
  if (!IsCanonicalUuid(id)) return std::nullopt; // names no payload; Postgres would fail the cast to uuid
  try {
    auto res = TX(t).Work().exec("SELECT id,json::text,schema,updated_at_ms FROM payload_metadata WHERE id=$1;", pqxx::params{id});
    if (res.empty()) {
      return std::nullopt;
    }

    model::MetadataRecord r;
    r.id   = res[0][0].c_str();
    r.json = res[0][1].c_str();
    if (r.json == "null") r.json.clear(); // "no document"; see UpsertMetadata
    r.schema        = res[0][2].is_null() ? "" : res[0][2].c_str();
    r.updated_at_ms = res[0][3].as<uint64_t>();
    return r;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetMetadata failed: ") + e.what());
  }
}

Result PgRepository::LockPayload(Transaction& t, const std::string& id) {
  // Not a UUID as the repositories spell one: there is no such payload.
  if (!IsCanonicalUuid(id)) return Result::Err(ErrorCode::NotFound, "payload " + id + " does not exist");
  try {
    // The payload row, not the metadata row: it always exists (metadata
    // references it), so even a first write of metadata is serialised.
    const auto res = TX(t).Work().exec("SELECT 1 FROM payload WHERE id=$1 FOR UPDATE;", pqxx::params{id});
    if (res.empty()) return Result::Err(ErrorCode::NotFound, "payload " + id + " does not exist");
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::InsertMetadataEvent(Transaction& t, const model::MetadataEventRecord& r) {
  if (!IsCanonicalUuid(r.id)) return Result::Err(ErrorCode::NotFound, "payload " + r.id + " does not exist");
  try {
    // data is the event's bytes (a serialized message, typically) and the
    // column is BYTEA, so it is bound as binary. Bound as a std::string it
    // went as text, which Postgres reads in bytea *escape syntax*: a
    // backslash started an escape (failing the insert, or changing the bytes
    // when what followed happened to be one), and the value ended at the
    // first NUL.
    TX(t).Work().exec("INSERT INTO payload_metadata_events(id,data,schema,source,version,ts_ms) VALUES($1,$2,$3,$4,$5,$6);",
                      pqxx::params{r.id, pqxx::binary_cast(r.data), r.schema, r.source, r.version, r.ts_ms});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::InsertLineage(Transaction& t, const model::LineageRecord& r) {
  if (!IsCanonicalUuid(r.parent_id)) return Result::Err(ErrorCode::NotFound, "parent payload " + r.parent_id + " does not exist");
  if (!IsCanonicalUuid(r.child_id)) return Result::Err(ErrorCode::NotFound, "child payload " + r.child_id + " does not exist");
  try {
    TX(t).Work().exec(
        "INSERT INTO payload_lineage(parent_id,child_id,operation,role,parameters,created_at_ms) VALUES($1,$2,$3,$4,$5,$6) "
        "ON CONFLICT (parent_id, child_id) DO NOTHING;",
        pqxx::params{r.parent_id, r.child_id, r.operation, r.role, r.parameters, r.created_at_ms});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::vector<model::LineageRecord> PgRepository::GetParents(Transaction& t, const std::string& id) {
  if (!IsCanonicalUuid(id)) return {}; // names no payload, so it has no edges
  try {
    auto res = TX(t).Work().exec(
        "SELECT parent_id,child_id,operation,role,parameters,created_at_ms FROM payload_lineage WHERE child_id=$1 ORDER BY created_at_ms ASC;",
        pqxx::params{id});

    std::vector<model::LineageRecord> out;
    out.reserve(res.size());
    for (const auto& row : res) {
      model::LineageRecord r;
      r.parent_id     = row[0].c_str();
      r.child_id      = row[1].c_str();
      r.operation     = row[2].is_null() ? "" : row[2].c_str();
      r.role          = row[3].is_null() ? "" : row[3].c_str();
      r.parameters    = row[4].is_null() ? "" : row[4].c_str();
      r.created_at_ms = row[5].as<uint64_t>();
      out.push_back(std::move(r));
    }
    return out;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetParents failed: ") + e.what());
  }
}

std::vector<model::LineageRecord> PgRepository::GetChildren(Transaction& t, const std::string& id) {
  if (!IsCanonicalUuid(id)) return {};
  try {
    auto res = TX(t).Work().exec(
        "SELECT parent_id,child_id,operation,role,parameters,created_at_ms FROM payload_lineage WHERE parent_id=$1 ORDER BY created_at_ms ASC;",
        pqxx::params{id});

    std::vector<model::LineageRecord> out;
    out.reserve(res.size());
    for (const auto& row : res) {
      model::LineageRecord r;
      r.parent_id     = row[0].c_str();
      r.child_id      = row[1].c_str();
      r.operation     = row[2].is_null() ? "" : row[2].c_str();
      r.role          = row[3].is_null() ? "" : row[3].c_str();
      r.parameters    = row[4].is_null() ? "" : row[4].c_str();
      r.created_at_ms = row[5].as<uint64_t>();
      out.push_back(std::move(r));
    }
    return out;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetChildren failed: ") + e.what());
  }
}

Result PgRepository::CreateStream(Transaction& t, model::StreamRecord& r) {
  CheckStreamRetention(r);
  try {
    auto res = TX(t).Work().exec(
        "INSERT INTO streams(namespace,name,retention_max_entries,retention_max_age_sec,created_at) "
        "VALUES($1,$2,NULLIF($3::bigint,0),NULLIF($4::bigint,0),"
        "CASE WHEN $5::bigint=0 THEN now() ELSE to_timestamp($5::bigint / 1000.0) END) "
        "RETURNING stream_id, floor(EXTRACT(EPOCH FROM created_at) * 1000)::bigint;",
        pqxx::params{r.stream_namespace, r.name, r.retention_max_entries, r.retention_max_age_sec, r.created_at_ms});
    r.stream_id     = res[0][0].as<uint64_t>();
    r.created_at_ms = res[0][1].as<uint64_t>();
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::optional<model::StreamRecord> PgRepository::GetStreamByName(Transaction& t, const std::string& stream_namespace, const std::string& name) {
  try {
    auto res = TX(t).Work().exec(
        "SELECT stream_id, namespace, name, COALESCE(retention_max_entries,0), "
        "COALESCE(retention_max_age_sec,0), floor(EXTRACT(EPOCH FROM created_at) * 1000)::bigint "
        "FROM streams WHERE namespace=$1 AND name=$2;",
        pqxx::params{stream_namespace, name});
    if (res.empty()) {
      return std::nullopt;
    }

    model::StreamRecord r;
    r.stream_id             = res[0][0].as<uint64_t>();
    r.stream_namespace      = res[0][1].c_str();
    r.name                  = res[0][2].c_str();
    r.retention_max_entries = res[0][3].as<uint64_t>();
    r.retention_max_age_sec = res[0][4].as<uint64_t>();
    r.created_at_ms         = res[0][5].as<uint64_t>();
    return r;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetStreamByName failed: ") + e.what());
  }
}

std::optional<model::StreamRecord> PgRepository::GetStreamById(Transaction& t, uint64_t stream_id) {
  try {
    auto res = TX(t).Work().exec(
        "SELECT stream_id, namespace, name, COALESCE(retention_max_entries,0), "
        "COALESCE(retention_max_age_sec,0), floor(EXTRACT(EPOCH FROM created_at) * 1000)::bigint "
        "FROM streams WHERE stream_id=$1;",
        pqxx::params{stream_id});
    if (res.empty()) {
      return std::nullopt;
    }

    model::StreamRecord r;
    r.stream_id             = res[0][0].as<uint64_t>();
    r.stream_namespace      = res[0][1].c_str();
    r.name                  = res[0][2].c_str();
    r.retention_max_entries = res[0][3].as<uint64_t>();
    r.retention_max_age_sec = res[0][4].as<uint64_t>();
    r.created_at_ms         = res[0][5].as<uint64_t>();
    return r;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetStreamById failed: ") + e.what());
  }
}

Result PgRepository::DeleteStreamByName(Transaction& t, const std::string& stream_namespace, const std::string& name) {
  try {
    TX(t).Work().exec("DELETE FROM streams WHERE namespace=$1 AND name=$2;", pqxx::params{stream_namespace, name});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::DeleteStreamById(Transaction& t, uint64_t stream_id) {
  try {
    TX(t).Work().exec("DELETE FROM streams WHERE stream_id=$1;", pqxx::params{stream_id});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::AppendStreamEntries(Transaction& t, uint64_t stream_id, std::vector<model::StreamEntryRecord>& entries) {
  for (const auto& e : entries) CheckStreamEntry(e);
  try {
    if (entries.empty()) return Result::Ok();
    // Reserves the offsets and locks the stream row until commit, so appends
    // to one stream serialize here even across server instances.
    auto reserved = TX(t).Work().exec("UPDATE streams SET next_offset = next_offset + $2 WHERE stream_id=$1 RETURNING next_offset - $2;",
                                      pqxx::params{stream_id, static_cast<int64_t>(entries.size())});
    if (reserved.empty()) return Result::Err(ErrorCode::NotFound);
    uint64_t next_offset = reserved[0][0].as<uint64_t>();

    for (auto& e : entries) {
      e.stream_id = stream_id;
      e.offset    = next_offset++;

      auto insert_res = TX(t).Work().exec(
          "INSERT INTO stream_entries(stream_id,\"offset\",payload_uuid,event_time,append_time,duration_ns,tags) "
          "VALUES($1,$2,$3::uuid,"
          "CASE WHEN $4::bigint=0 THEN NULL ELSE to_timestamp($4::bigint / 1000.0) END,"
          "CASE WHEN $5::bigint=0 THEN now() ELSE to_timestamp($5::bigint / 1000.0) END,"
          "NULLIF($6::bigint,0),CASE WHEN $7='' THEN NULL ELSE $7::jsonb END) "
          "RETURNING floor(EXTRACT(EPOCH FROM append_time) * 1000)::bigint;",
          pqxx::params{e.stream_id, e.offset, e.payload_uuid, e.event_time_ms, e.append_time_ms, e.duration_ns, e.tags});
      e.append_time_ms = insert_res[0][0].as<uint64_t>();
    }
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::vector<model::StreamEntryRecord> PgRepository::ReadStreamEntries(Transaction& t, uint64_t stream_id, uint64_t start_offset,
                                                                      std::optional<uint64_t> max_entries,
                                                                      std::optional<uint64_t> min_append_time_ms) {
  // Offsets and counts are BIGINT columns; a client can ask for any uint64.
  // Past what the column holds there is nothing to find, and a count that
  // large is no limit at all. Sent as they were, Postgres failed the
  // statement ("value out of range for type bigint") and the caller got
  // INTERNAL where the in-memory backend returns an empty read.
  if (!FitsBigint(stream_id) || !FitsBigint(start_offset)) return {};
  if (max_entries) max_entries = ClampToBigint(*max_entries);
  if (min_append_time_ms) min_append_time_ms = std::min(*min_append_time_ms, kMaxTimestampMs);
  try {
    std::vector<model::StreamEntryRecord> out;

    std::string sql =
        "SELECT stream_id,\"offset\",payload_uuid::text,"
        "COALESCE(floor(EXTRACT(EPOCH FROM event_time) * 1000)::bigint,0),"
        "floor(EXTRACT(EPOCH FROM append_time) * 1000)::bigint,"
        "COALESCE(duration_ns,0),COALESCE(tags::text,'') "
        "FROM stream_entries WHERE stream_id=$1 AND \"offset\">=$2";
    if (min_append_time_ms.has_value()) {
      sql += " AND append_time>=to_timestamp($3 / 1000.0)";
    }
    sql += " ORDER BY \"offset\" ASC";
    // Bound as a parameter like every other value in this file. The old form
    // interpolated std::to_string(*max_entries) into the text, which was safe
    // only because the type happens to be uint64_t — one signature change away
    // from being the single injectable statement in the repository.
    if (max_entries.has_value()) {
      sql += min_append_time_ms.has_value() ? " LIMIT $4" : " LIMIT $3";
    }
    sql += ";";

    pqxx::result res;
    if (min_append_time_ms.has_value() && max_entries.has_value()) {
      res = TX(t).Work().exec(sql, pqxx::params{stream_id, start_offset, *min_append_time_ms, *max_entries});
    } else if (min_append_time_ms.has_value()) {
      res = TX(t).Work().exec(sql, pqxx::params{stream_id, start_offset, *min_append_time_ms});
    } else if (max_entries.has_value()) {
      res = TX(t).Work().exec(sql, pqxx::params{stream_id, start_offset, *max_entries});
    } else {
      res = TX(t).Work().exec(sql, pqxx::params{stream_id, start_offset});
    }

    for (const auto& row : res) {
      model::StreamEntryRecord e;
      e.stream_id      = row[0].as<uint64_t>();
      e.offset         = row[1].as<uint64_t>();
      e.payload_uuid   = row[2].c_str();
      e.event_time_ms  = row[3].as<uint64_t>();
      e.append_time_ms = row[4].as<uint64_t>();
      e.duration_ns    = row[5].as<uint64_t>();
      e.tags           = row[6].c_str();
      out.push_back(std::move(e));
    }

    return out;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("ReadStreamEntries failed: ") + e.what());
  }
}

std::optional<uint64_t> PgRepository::GetMaxStreamOffset(Transaction& t, uint64_t stream_id) {
  try {
    auto res = TX(t).Work().exec("SELECT MAX(\"offset\") FROM stream_entries WHERE stream_id=$1;", pqxx::params{stream_id});
    if (res.empty() || res[0][0].is_null()) {
      return std::nullopt;
    }
    return res[0][0].as<uint64_t>();
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetMaxStreamOffset failed: ") + e.what());
  }
}

std::vector<model::StreamEntryRecord> PgRepository::ReadStreamEntriesRange(Transaction& t, uint64_t stream_id, uint64_t start_offset,
                                                                           uint64_t end_offset) {
  if (!FitsBigint(stream_id) || !FitsBigint(start_offset)) return {};
  end_offset = ClampToBigint(end_offset);
  try {
    std::vector<model::StreamEntryRecord> out;

    auto res = TX(t).Work().exec(
        "SELECT stream_id,\"offset\",payload_uuid::text,"
        "COALESCE(floor(EXTRACT(EPOCH FROM event_time) * 1000)::bigint,0),"
        "floor(EXTRACT(EPOCH FROM append_time) * 1000)::bigint,"
        "COALESCE(duration_ns,0),COALESCE(tags::text,'') "
        "FROM stream_entries WHERE stream_id=$1 AND \"offset\">=$2 AND \"offset\"<=$3 "
        "ORDER BY \"offset\" ASC;",
        pqxx::params{stream_id, start_offset, end_offset});

    for (const auto& row : res) {
      model::StreamEntryRecord e;
      e.stream_id      = row[0].as<uint64_t>();
      e.offset         = row[1].as<uint64_t>();
      e.payload_uuid   = row[2].c_str();
      e.event_time_ms  = row[3].as<uint64_t>();
      e.append_time_ms = row[4].as<uint64_t>();
      e.duration_ns    = row[5].as<uint64_t>();
      e.tags           = row[6].c_str();
      out.push_back(std::move(e));
    }

    return out;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("ReadStreamEntriesRange failed: ") + e.what());
  }
}

Result PgRepository::TrimStreamEntriesToMaxCount(Transaction& t, uint64_t stream_id, uint64_t max_entries) {
  if (max_entries == 0 || !FitsBigint(max_entries)) {
    return Result::Ok(); // no stream holds more than a BIGINT's worth to trim
  }

  try {
    // Offsets are contiguous from next_offset down, so the newest max_entries
    // are those at or above next_offset - max_entries: a range delete on the
    // primary key. It used to COUNT(*) the whole stream on every append.
    TX(t).Work().exec(
        "DELETE FROM stream_entries "
        "WHERE stream_id=$1 AND \"offset\" < (SELECT next_offset FROM streams WHERE stream_id=$1) - $2::bigint;",
        pqxx::params{stream_id, max_entries});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::DeleteStreamEntriesOlderThan(Transaction& t, uint64_t stream_id, uint64_t min_append_time_ms) {
  min_append_time_ms = std::min(min_append_time_ms, kMaxTimestampMs);
  try {
    TX(t).Work().exec(
        "DELETE FROM stream_entries "
        "WHERE stream_id=$1 AND append_time < to_timestamp($2 / 1000.0);",
        pqxx::params{stream_id, min_append_time_ms});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

Result PgRepository::CommitConsumerOffset(Transaction& t, const model::StreamConsumerOffsetRecord& record) {
  CheckConsumerOffset(record);
  try {
    TX(t).Work().exec(
        "INSERT INTO stream_consumer_offsets(stream_id,consumer_group,\"offset\",updated_at) "
        "VALUES($1,$2,$3,CASE WHEN $4::bigint=0 THEN now() ELSE to_timestamp($4::bigint / 1000.0) END) "
        "ON CONFLICT(stream_id,consumer_group) DO UPDATE SET "
        "\"offset\"=excluded.\"offset\", updated_at=excluded.updated_at;",
        pqxx::params{record.stream_id, record.consumer_group, record.offset, record.updated_at_ms});
    return Result::Ok();
  } catch (const std::exception& e) {
    return Translate(e);
  }
}

std::optional<model::StreamConsumerOffsetRecord> PgRepository::GetConsumerOffset(Transaction& t, uint64_t stream_id,
                                                                                 const std::string& consumer_group) {
  try {
    auto res = TX(t).Work().exec(
        "SELECT stream_id,consumer_group,\"offset\",floor(EXTRACT(EPOCH FROM updated_at) * 1000)::bigint "
        "FROM stream_consumer_offsets WHERE stream_id=$1 AND consumer_group=$2;",
        pqxx::params{stream_id, consumer_group});
    if (res.empty()) {
      return std::nullopt;
    }

    model::StreamConsumerOffsetRecord r;
    r.stream_id      = res[0][0].as<uint64_t>();
    r.consumer_group = res[0][1].c_str();
    r.offset         = res[0][2].as<uint64_t>();
    r.updated_at_ms  = res[0][3].as<uint64_t>();
    return r;
  } catch (const std::exception& e) {
    throw std::runtime_error(std::string("GetConsumerOffset failed: ") + e.what());
  }
}

} // namespace payload::db::postgres
