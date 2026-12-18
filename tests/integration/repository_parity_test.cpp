// Every check in this suite is an assert(). Keep them live in any build type:
// under NDEBUG (Release, RelWithDebInfo) they would compile to nothing and the
// suite would pass without checking anything.
#undef NDEBUG
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "internal/db/api/repository.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/db/model/lineage_record.hpp"
#include "internal/db/model/metadata_event_record.hpp"
#include "internal/db/model/metadata_record.hpp"
#include "internal/db/model/payload_record.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"

#if PAYLOAD_DB_POSTGRES
#include "internal/db/postgres/pg_pool.hpp"
#include "internal/db/postgres/pg_repository.hpp"
#include "internal/db/postgres/pg_schema.hpp"
#endif

namespace {

using payload::db::ErrorCode;
using payload::db::PayloadListCursor;
using payload::db::Repository;
using payload::db::memory::MemoryRepository;
using payload::db::model::LineageRecord;
using payload::db::model::MetadataEventRecord;
using payload::db::model::MetadataRecord;
using payload::db::model::PayloadRecord;
using payload::db::model::StreamConsumerOffsetRecord;
using payload::db::model::StreamEntryRecord;
using payload::db::model::StreamRecord;
using payload::manager::v1::PAYLOAD_STATE_ACTIVE;
using payload::manager::v1::PAYLOAD_STATE_ALLOCATED;
using payload::manager::v1::TIER_DISK_COLD;
using payload::manager::v1::TIER_DISK_HOT;
using payload::manager::v1::TIER_OBJECT;
using payload::manager::v1::TIER_RAM;
using payload::manager::v1::TIER_UNSPECIFIED;

uint64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

struct BackendFactory {
  std::string                                       name;
  std::function<std::shared_ptr<Repository>()>      make_repository;
  std::function<bool()>                             supports_restart;
  std::function<void(std::shared_ptr<Repository>&)> restart;
  std::function<void()>                             cleanup;
  bool                                              supports_parallel_transactions = true;
};

void VerifyAllocateCommitResolveDelete(Repository& repo, const payload::util::UUID& id) {
  auto tx = repo.Begin();

  PayloadRecord payload;
  payload.id         = id;
  payload.tier       = TIER_RAM;
  payload.state      = PAYLOAD_STATE_ALLOCATED;
  payload.size_bytes = 2048;
  payload.version    = 1;

  auto insert = repo.InsertPayload(*tx, payload);
  assert(insert);

  auto resolved = repo.GetPayload(*tx, id);
  assert(resolved.has_value());
  assert(resolved->state == PAYLOAD_STATE_ALLOCATED);

  resolved->state   = PAYLOAD_STATE_ACTIVE;
  resolved->version = 2;
  auto update       = repo.UpdatePayload(*tx, *resolved);
  assert(update);

  auto committed = repo.GetPayload(*tx, id);
  assert(committed.has_value());
  assert(committed->state == PAYLOAD_STATE_ACTIVE);
  assert(committed->version == 2);

  auto del = repo.DeletePayload(*tx, id);
  assert(del);
  assert(!repo.GetPayload(*tx, id).has_value());

  tx->Commit();
}

// Postgres stores metadata as JSONB, which reparses and re-serialises: it drops
// insignificant whitespace, normalises separators and does not promise key
// order. The in-memory backend keeps the string it was handed. Comparing raw
// text therefore fails on a difference that carries no meaning — `{"a":1}` from
// one backend against `{"a": 1}` from the other.
//
// Parity here means the same *data* survives a round trip, so compare with
// whitespace outside string literals removed. That is the whole of the
// difference JSONB introduces for these fixtures, and it avoids pulling in a
// JSON parser for one assertion.
std::string CanonicalJson(const std::string& json) {
  std::string out;
  out.reserve(json.size());
  bool in_string = false;
  bool escaped   = false;
  for (char c : json) {
    if (in_string) {
      out.push_back(c);
      if (escaped) {
        escaped = false;
      } else if (c == '\\') {
        escaped = true;
      } else if (c == '"') {
        in_string = false;
      }
      continue;
    }
    if (c == '"') {
      in_string = true;
      out.push_back(c);
      continue;
    }
    if (c == ' ' || c == '\t' || c == '\n' || c == '\r') continue;
    out.push_back(c);
  }
  return out;
}

void VerifyMetadataReadWrite(Repository& repo, const payload::util::UUID& id) {
  auto tx = repo.Begin();

  PayloadRecord payload;
  payload.id         = id;
  payload.tier       = TIER_RAM;
  payload.state      = PAYLOAD_STATE_ACTIVE;
  payload.size_bytes = 128;
  payload.version    = 1;
  assert(repo.InsertPayload(*tx, payload));

  MetadataRecord metadata;
  metadata.id            = payload::util::ToString(id);
  metadata.json          = R"({"stage":"raw"})";
  metadata.schema        = "schema.v1";
  metadata.updated_at_ms = NowMs();
  assert(repo.UpsertMetadata(*tx, metadata));

  auto read = repo.GetMetadata(*tx, payload::util::ToString(id));
  assert(read.has_value());
  assert(CanonicalJson(read->json) == CanonicalJson(metadata.json));
  assert(read->schema == metadata.schema);

  metadata.json          = R"({"stage":"processed"})";
  metadata.updated_at_ms = NowMs() + 1000;
  assert(repo.UpsertMetadata(*tx, metadata));

  auto updated = repo.GetMetadata(*tx, payload::util::ToString(id));
  assert(updated.has_value());
  assert(CanonicalJson(updated->json) == CanonicalJson(metadata.json));

  tx->Commit();
}

void VerifyLineageReadWrite(Repository& repo, const payload::util::UUID& parent_id, const payload::util::UUID& child_id) {
  auto tx = repo.Begin();

  PayloadRecord parent{.id = parent_id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1};
  PayloadRecord child{.id = child_id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1};

  assert(repo.InsertPayload(*tx, parent));
  assert(repo.InsertPayload(*tx, child));

  const auto parent_str = payload::util::ToString(parent_id);
  const auto child_str  = payload::util::ToString(child_id);

  LineageRecord edge;
  edge.parent_id     = parent_str;
  edge.child_id      = child_str;
  edge.operation     = "fft";
  edge.role          = "input";
  edge.parameters    = "{}";
  edge.created_at_ms = NowMs();

  assert(repo.InsertLineage(*tx, edge));

  const auto parents = repo.GetParents(*tx, child_str);
  assert(parents.size() == 1);
  assert(parents[0].parent_id == parent_str);

  const auto children = repo.GetChildren(*tx, parent_str);
  assert(children.size() == 1);
  assert(children[0].child_id == child_str);

  tx->Commit();
}

void VerifyRollbackBehavior(Repository& repo, const payload::util::UUID& id) {
  {
    auto          tx = repo.Begin();
    PayloadRecord payload{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ALLOCATED, .size_bytes = 64, .version = 1};
    assert(repo.InsertPayload(*tx, payload));
    tx->Rollback();
  }

  auto check_tx = repo.Begin();
  assert(!repo.GetPayload(*check_tx, id).has_value());
  check_tx->Commit();
}

void VerifyStreamReadWrite(Repository& repo, const std::string& stream_namespace, const std::string& stream_name) {
  StreamRecord stream;
  stream.stream_namespace      = stream_namespace;
  stream.name                  = stream_name;
  stream.retention_max_entries = 100;
  stream.retention_max_age_sec = 3600;

  {
    auto tx = repo.Begin();
    assert(repo.CreateStream(*tx, stream));
    assert(stream.stream_id != 0);
    tx->Commit();
  }

  {
    auto tx      = repo.Begin();
    auto by_name = repo.GetStreamByName(*tx, stream_namespace, stream_name);
    assert(by_name.has_value());
    assert(by_name->stream_id == stream.stream_id);

    auto by_id = repo.GetStreamById(*tx, stream.stream_id);
    assert(by_id.has_value());
    assert(by_id->name == stream_name);
    tx->Commit();
  }

  // Real UUIDs, not "<stream>-entry-N": stream_entries.payload_uuid is typed
  // UUID and the insert casts to it, so anything else is rejected by Postgres.
  // The in-memory backend keeps whatever string it is given, which is how a
  // fixture that could never have worked against the real schema survived.
  std::vector<StreamEntryRecord> entries;
  entries.push_back(StreamEntryRecord{.payload_uuid   = payload::util::ToString(payload::util::GenerateUUID()),
                                      .event_time_ms  = 1000,
                                      .append_time_ms = 2000,
                                      .duration_ns    = 10,
                                      .tags           = R"({"kind":"seed"})"});
  entries.push_back(StreamEntryRecord{.payload_uuid   = payload::util::ToString(payload::util::GenerateUUID()),
                                      .event_time_ms  = 1750,
                                      .append_time_ms = 2250,
                                      .duration_ns    = 12,
                                      .tags           = R"({"kind":"seed"})"});
  entries.push_back(StreamEntryRecord{.payload_uuid   = payload::util::ToString(payload::util::GenerateUUID()),
                                      .event_time_ms  = 2000,
                                      .append_time_ms = 3500,
                                      .duration_ns    = 14,
                                      .tags           = R"({"kind":"seed"})"});

  {
    auto tx = repo.Begin();
    assert(repo.AppendStreamEntries(*tx, stream.stream_id, entries));
    assert(entries[0].offset == 0);
    assert(entries[1].offset == 1);
    assert(entries[2].offset == 2);

    auto max_offset = repo.GetMaxStreamOffset(*tx, stream.stream_id);
    assert(max_offset.has_value());
    assert(*max_offset == 2);
    tx->Commit();
  }

  {
    auto tx = repo.Begin();

    auto full_read = repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt);
    assert(full_read.size() == 3);
    // Millisecond values survive the round trip. Postgres used to cast the
    // epoch to bigint before scaling, rounding to the nearest second: 1750
    // came back as 2000 and 2250 as 2000.
    assert(full_read[1].event_time_ms == 1750);
    assert(full_read[1].append_time_ms == 2250);
    assert(full_read[2].append_time_ms == 3500);

    auto limited_read = repo.ReadStreamEntries(*tx, stream.stream_id, 1, 1, std::nullopt);
    assert(limited_read.size() == 1);
    assert(limited_read[0].offset == 1);

    auto time_filtered = repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, 2600);
    assert(time_filtered.size() == 1);
    assert(time_filtered[0].offset == 2);

    auto ranged = repo.ReadStreamEntriesRange(*tx, stream.stream_id, 1, 2);
    assert(ranged.size() == 2);
    assert(ranged[0].offset == 1);
    assert(ranged[1].offset == 2);

    tx->Commit();
  }

  {
    auto tx = repo.Begin();
    assert(repo.TrimStreamEntriesToMaxCount(*tx, stream.stream_id, 2));
    auto remaining = repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt);
    assert(remaining.size() == 2);
    assert(remaining[0].offset == 1);
    assert(remaining[1].offset == 2);
    tx->Commit();
  }

  {
    auto tx = repo.Begin();
    assert(repo.DeleteStreamEntriesOlderThan(*tx, stream.stream_id, 3000));
    auto remaining = repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt);
    assert(remaining.size() == 1);
    assert(remaining[0].offset == 2);
    tx->Commit();
  }

  {
    // Age retention empties the stream; the next append still continues the
    // numbering. Postgres derived offsets from the entries left, and reused 0.
    auto tx = repo.Begin();
    assert(repo.DeleteStreamEntriesOlderThan(*tx, stream.stream_id, 4102444800000 /* 2100-01-01 */));
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt).empty());
    std::vector<StreamEntryRecord> next{StreamEntryRecord{.payload_uuid = payload::util::ToString(payload::util::GenerateUUID())}};
    assert(repo.AppendStreamEntries(*tx, stream.stream_id, next));
    assert(next[0].offset == 3);
    // Count retention after the gap keeps the newest entry only.
    assert(repo.TrimStreamEntriesToMaxCount(*tx, stream.stream_id, 1));
    auto remaining = repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt);
    assert(remaining.size() == 1 && remaining[0].offset == 3);
    tx->Commit();
  }

  {
    auto tx = repo.Begin();

    StreamConsumerOffsetRecord offset{.stream_id = stream.stream_id, .consumer_group = stream_name + "-cg", .offset = 2, .updated_at_ms = 4500};
    assert(repo.CommitConsumerOffset(*tx, offset));

    auto read_offset = repo.GetConsumerOffset(*tx, stream.stream_id, offset.consumer_group);
    assert(read_offset.has_value());
    assert(read_offset->offset == 2);

    offset.offset = 7;
    assert(repo.CommitConsumerOffset(*tx, offset));

    auto updated_offset = repo.GetConsumerOffset(*tx, stream.stream_id, offset.consumer_group);
    assert(updated_offset.has_value());
    assert(updated_offset->offset == 7);

    tx->Commit();
  }

  {
    auto tx = repo.Begin();
    assert(repo.DeleteStreamByName(*tx, stream_namespace, stream_name));
    assert(!repo.GetStreamById(*tx, stream.stream_id).has_value());
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt).empty());
    assert(!repo.GetConsumerOffset(*tx, stream.stream_id, stream_name + "-cg").has_value());
    tx->Commit();
  }
}

void VerifyConcurrentUpdates(Repository& repo, const payload::util::UUID& id, bool supports_parallel_transactions) {
  {
    auto          tx = repo.Begin();
    PayloadRecord seed{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ALLOCATED, .size_bytes = 64, .version = 1};
    assert(repo.InsertPayload(*tx, seed));
    tx->Commit();
  }

  auto tx1 = repo.Begin();
  if (!supports_parallel_transactions) {
    bool threw = false;
    try {
      auto tx2 = repo.Begin();
      (void)tx2;
    } catch (const std::exception&) {
      threw = true;
    }
    assert(threw);
    tx1->Rollback();
    return;
  }

  auto tx2 = repo.Begin();

  auto r1 = repo.GetPayload(*tx1, id);
  auto r2 = repo.GetPayload(*tx2, id);
  assert(r1.has_value() && r2.has_value());

  r1->version = 2;
  r2->version = 3;

  assert(repo.UpdatePayload(*tx1, *r1));
  tx1->Commit();

  bool second_commit_succeeded = false;
  try {
    second_commit_succeeded = static_cast<bool>(repo.UpdatePayload(*tx2, *r2));
    if (second_commit_succeeded) {
      tx2->Commit();
    } else {
      tx2->Rollback();
    }
  } catch (const std::exception&) {
    tx2->Rollback();
    second_commit_succeeded = false;
  }

  auto verify_tx = repo.Begin();
  auto final     = repo.GetPayload(*verify_tx, id);
  assert(final.has_value());
  if (second_commit_succeeded) {
    assert(final->version == 3);
  } else {
    assert(final->version == 2);
  }
  verify_tx->Commit();
}

void VerifyRestartDurability(BackendFactory& backend, const payload::util::UUID& id) {
  if (!backend.supports_restart()) {
    return;
  }

  const auto id_str    = payload::util::ToString(id);
  const auto child_id  = payload::util::GenerateUUID();
  const auto child_str = payload::util::ToString(child_id);

  auto repo = backend.make_repository();
  {
    auto tx = repo->Begin();

    PayloadRecord payload{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1024, .version = 11};
    assert(repo->InsertPayload(*tx, payload));

    MetadataRecord metadata{.id = id_str, .json = R"({"k":"v"})", .schema = "schema.v1", .updated_at_ms = NowMs()};
    assert(repo->UpsertMetadata(*tx, metadata));

    LineageRecord lineage{
        .parent_id = id_str, .child_id = child_str, .operation = "copy", .role = "parent", .parameters = "{}", .created_at_ms = NowMs()};

    PayloadRecord child{.id = child_id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 512, .version = 1};
    assert(repo->InsertPayload(*tx, child));
    assert(repo->InsertLineage(*tx, lineage));

    tx->Commit();
  }

  backend.restart(repo);

  auto tx = repo->Begin();
  auto p  = repo->GetPayload(*tx, id);
  assert(p.has_value());
  assert(p->version == 11);

  auto m = repo->GetMetadata(*tx, id_str);
  assert(m.has_value());
  assert(CanonicalJson(m->json) == CanonicalJson(R"({"k":"v"})"));

  auto children = repo->GetChildren(*tx, id_str);
  assert(children.size() == 1);
  assert(children[0].child_id == child_str);
  tx->Commit();

  backend.cleanup();
}

BackendFactory MakeMemoryFactory() {
  return BackendFactory{
      .name                           = "memory",
      .make_repository                = []() { return std::make_shared<MemoryRepository>(); },
      .supports_restart               = []() { return false; },
      .restart                        = [](std::shared_ptr<Repository>&) {},
      .cleanup                        = []() {},
      .supports_parallel_transactions = true,
  };
}

#if PAYLOAD_DB_POSTGRES
BackendFactory MakePostgresFactory() {
  const char* uri = std::getenv("PAYLOAD_TEST_POSTGRES_URI");
  if (uri == nullptr || std::string(uri).empty()) {
    throw std::runtime_error("PAYLOAD_TEST_POSTGRES_URI is not set");
  }

  auto conninfo  = std::string(uri);
  auto make_repo = [conninfo]() {
    // Use the service's own schema rather than a copy maintained here. The
    // copy that used to live in this file had drifted: no min_residency_tier
    // or require_durable, TEXT ids where the service uses UUID, and an
    // unquoted `offset`. Parity against a schema the service never creates
    // tests nothing useful.
    payload::db::postgres::BootstrapSchema(conninfo);
    auto pool = std::make_shared<payload::db::postgres::PgPool>(conninfo);
    return std::make_shared<payload::db::postgres::PgRepository>(std::move(pool));
  };

  return BackendFactory{
      .name                           = "postgres",
      .make_repository                = make_repo,
      .supports_restart               = []() { return true; },
      .restart                        = [make_repo](std::shared_ptr<Repository>& repo) { repo = make_repo(); },
      .cleanup                        = []() {},
      .supports_parallel_transactions = true,
  };
}
#endif

// ListPayloads, CountPayloads and ListExpiredPayloads, which back the catalog's
// listing RPCs and TTL expiry. A Postgres database outlives the process, so
// everything here is relative: counts are compared against a baseline, the
// fixtures sort first by having created_at_ms far in the future, expiry
// results are filtered to these ids, and the transaction is rolled back.
void VerifyListingCountingAndExpiry(Repository& repo) {
  auto           tx   = repo.Begin();
  const uint64_t base = NowMs() + 1'000'000'000'000ull;

  const int32_t all_before  = repo.CountPayloads(*tx);
  const int32_t cold_before = repo.CountPayloads(*tx, {.tier = TIER_DISK_COLD});

  // ids[4] is newest. Odd indices are on DISK_COLD; 0 and 1 have expired.
  std::vector<payload::util::UUID> ids;
  for (int i = 0; i < 5; ++i) {
    PayloadRecord r;
    r.id                 = payload::util::GenerateUUID();
    r.tier               = (i % 2 == 1) ? TIER_DISK_COLD : TIER_RAM;
    r.state              = PAYLOAD_STATE_ACTIVE;
    r.size_bytes         = 100 + i;
    r.version            = 1;
    r.created_at_ms      = base + i;
    r.expires_at_ms      = (i < 2) ? 1'000 + i : (i == 2 ? base * 2 : 0);
    r.no_evict           = (i == 1);
    r.eviction_priority  = 2;
    r.spill_target       = TIER_OBJECT;
    r.min_residency_tier = (i == 3) ? TIER_DISK_HOT : 0;
    r.require_durable    = (i == 4);
    assert(repo.InsertPayload(*tx, r));
    ids.push_back(r.id);
  }

  assert(repo.CountPayloads(*tx) == all_before + 5);
  assert(repo.CountPayloads(*tx, {.tier = TIER_DISK_COLD}) == cold_before + 2);

  // Newest first, paged by cursor.
  auto       after = [](const PayloadRecord& r) { return PayloadListCursor{r.created_at_ms, r.id}; };
  const auto page1 = repo.ListPayloads(*tx, {.limit = 2});
  assert(page1.size() == 2 && page1[0].id == ids[4] && page1[1].id == ids[3]);
  const auto page2 = repo.ListPayloads(*tx, {.limit = 2, .after = after(page1[1])});
  assert(page2.size() == 2 && page2[0].id == ids[2] && page2[1].id == ids[1]);

  // Every field survives the round trip.
  assert(page1[0].require_durable && page1[0].size_bytes == 104 && page1[0].created_at_ms == base + 4);
  assert(page1[1].min_residency_tier == TIER_DISK_HOT && page1[1].tier == TIER_DISK_COLD);
  assert(page2[0].expires_at_ms == base * 2 && page2[0].spill_target == TIER_OBJECT && page2[0].eviction_priority == 2);
  assert(page2[1].no_evict && page2[1].state == PAYLOAD_STATE_ACTIVE);

  // Tier filter, no limit; a cursor composes with it.
  const auto cold = repo.ListPayloads(*tx, {.tier = TIER_DISK_COLD});
  assert(cold.size() == static_cast<size_t>(cold_before + 2) && cold[0].id == ids[3] && cold[1].id == ids[1]);
  const auto cold_rest = repo.ListPayloads(*tx, {.tier = TIER_DISK_COLD, .limit = 10, .after = after(cold[0])});
  assert(cold_rest.size() == static_cast<size_t>(cold_before + 1) && cold_rest[0].id == ids[1]);

  // Past the end is empty.
  assert(repo.ListPayloads(*tx, {.limit = 10, .after = PayloadListCursor{0, {}}}).empty());

  // A limit near INT32_MAX is just no limit.
  assert(repo.ListPayloads(*tx, {.tier = TIER_DISK_COLD, .limit = std::numeric_limits<int32_t>::max()}).size() ==
         static_cast<size_t>(cold_before + 2));

  // Rows created in the same millisecond come back in id order and the
  // cursor steps through them one at a time: with created_at_ms alone their
  // order was arbitrary, so pages could skip or repeat them.
  const uint64_t                   tie = base + 100;
  std::vector<payload::util::UUID> tied;
  for (int i = 0; i < 4; ++i) {
    PayloadRecord r{.id = payload::util::GenerateUUID(), .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1};
    r.created_at_ms = tie;
    assert(repo.InsertPayload(*tx, r));
    tied.push_back(r.id);
  }
  std::sort(tied.begin(), tied.end(), std::greater<>());
  std::optional<PayloadListCursor> cursor;
  for (int i = 0; i < 4; ++i) {
    const auto page = repo.ListPayloads(*tx, {.limit = 1, .after = cursor});
    assert(page.size() == 1 && page[0].id == tied[i]);
    cursor = after(page[0]);
    if (i == 1) {
      // A newer row arriving mid-listing does not shift the next page.
      PayloadRecord r{.id = payload::util::GenerateUUID(), .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1};
      r.created_at_ms = tie + 1;
      assert(repo.InsertPayload(*tx, r));
    }
  }
  assert(repo.ListPayloads(*tx, {.limit = 1, .after = cursor})[0].id == ids[4]);

  // Expiry: only rows with a TTL that has passed, never a zero TTL.
  std::vector<payload::util::UUID> expired;
  for (const auto& r : repo.ListExpiredPayloads(*tx, 5'000)) {
    for (const auto& id : ids) {
      if (r.id == id) expired.push_back(id);
    }
  }
  assert(expired.size() == 2);
  assert((expired[0] == ids[0] && expired[1] == ids[1]) || (expired[0] == ids[1] && expired[1] == ids[0]));

  // A limited batch is the soonest expired, in order, on both backends.
  const auto all_expired = repo.ListExpiredPayloads(*tx, 5'000);
  assert(std::is_sorted(all_expired.begin(), all_expired.end(), [](const auto& a, const auto& b) { return a.expires_at_ms < b.expires_at_ms; }));
  const auto batch = repo.ListExpiredPayloads(*tx, 5'000, 1);
  assert(batch.size() == 1 && batch[0].id == all_expired[0].id);

  tx->Rollback();
}

// PrepareForRestart: every live payload's version goes up, a payload left
// SPILLING returns to the state its tier implies, and DELETED and EXPIRED rows
// are left alone. Postgres does it in one statement, the default payload by
// payload, so this is the check that the two agree.
void VerifyPrepareForRestart(Repository& repo) {
  auto tx = repo.Begin();
  struct Case {
    payload::manager::v1::Tier         tier;
    payload::manager::v1::PayloadState state;
    payload::manager::v1::PayloadState after;
    uint64_t                           version_after;
  };
  using namespace payload::manager::v1;
  const std::vector<Case> cases = {
      {TIER_RAM, PAYLOAD_STATE_ACTIVE, PAYLOAD_STATE_ACTIVE, 2},         {TIER_RAM, PAYLOAD_STATE_SPILLING, PAYLOAD_STATE_ACTIVE, 2},
      {TIER_DISK_HOT, PAYLOAD_STATE_SPILLING, PAYLOAD_STATE_DURABLE, 2}, {TIER_DISK_COLD, PAYLOAD_STATE_SPILLING, PAYLOAD_STATE_DURABLE, 2},
      {TIER_DISK_HOT, PAYLOAD_STATE_DURABLE, PAYLOAD_STATE_DURABLE, 2},  {TIER_RAM, PAYLOAD_STATE_ALLOCATED, PAYLOAD_STATE_ALLOCATED, 2},
      {TIER_RAM, PAYLOAD_STATE_DELETED, PAYLOAD_STATE_DELETED, 1},       {TIER_RAM, PAYLOAD_STATE_EXPIRED, PAYLOAD_STATE_EXPIRED, 1},
  };
  std::vector<payload::util::UUID> ids;
  for (const auto& c : cases) {
    PayloadRecord r{.id = payload::util::GenerateUUID(), .tier = c.tier, .state = c.state, .size_bytes = 1, .version = 1};
    assert(repo.InsertPayload(*tx, r));
    ids.push_back(r.id);
  }
  assert(repo.PrepareForRestart(*tx));
  for (std::size_t i = 0; i < cases.size(); ++i) {
    const auto r = repo.GetPayload(*tx, ids[i]);
    assert(r.has_value());
    assert(r->state == cases[i].after);
    assert(r->tier == cases[i].tier);
    assert(r->version == cases[i].version_after);
  }
  tx->Rollback();
}

// Metadata, events and lineage reference payloads. Postgres enforces that
// with foreign keys; the in-memory backend used to accept rows for payloads
// that did not exist and kept a deleted payload's lineage. Each refused
// write gets its own transaction: a failed statement aborts a Postgres one.
void VerifyReferentialIntegrity(Repository& repo) {
  const auto parent  = payload::util::GenerateUUID();
  const auto child   = payload::util::GenerateUUID();
  const auto missing = payload::util::ToString(payload::util::GenerateUUID());
  const auto p_str   = payload::util::ToString(parent);
  const auto c_str   = payload::util::ToString(child);
  {
    auto tx = repo.Begin();
    assert(repo.InsertPayload(*tx, PayloadRecord{.id = parent, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1}));
    assert(repo.InsertPayload(*tx, PayloadRecord{.id = child, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1}));
    tx->Commit();
  }
  auto refused = [&](auto&& write) {
    auto       tx = repo.Begin();
    const auto r  = write(*tx);
    tx->Rollback();
    return r.code;
  };
  LineageRecord edge{.parent_id = p_str, .child_id = c_str, .operation = "op", .role = "in", .parameters = "{}", .created_at_ms = NowMs()};
  assert(refused([&](auto& tx) {
           auto e      = edge;
           e.parent_id = missing;
           return repo.InsertLineage(tx, e);
         }) == ErrorCode::NotFound);
  assert(refused([&](auto& tx) {
           auto e     = edge;
           e.child_id = missing;
           return repo.InsertLineage(tx, e);
         }) == ErrorCode::NotFound);
  assert(refused([&](auto& tx) {
           return repo.InsertMetadataEvent(
               tx, MetadataEventRecord{.id = missing, .data = "{}", .schema = "s", .source = "t", .version = "1", .ts_ms = 1});
         }) == ErrorCode::NotFound);
  assert(refused([&](auto& tx) { return repo.UpsertMetadata(tx, MetadataRecord{.id = missing, .json = "{}", .schema = "s", .updated_at_ms = 1}); }) ==
         ErrorCode::NotFound);

  // Adding an edge twice keeps one.
  {
    auto tx = repo.Begin();
    assert(repo.InsertLineage(*tx, edge));
    assert(repo.InsertLineage(*tx, edge));
    tx->Commit();
  }
  {
    auto tx = repo.Begin();
    assert(repo.GetParents(*tx, c_str).size() == 1);
    tx->Rollback();
  }

  // Edges another transaction commits while this one is open are kept: the
  // in-memory backend used to drop the later committer's new rows.
  const auto third = payload::util::GenerateUUID();
  const auto t_str = payload::util::ToString(third);
  {
    auto tx = repo.Begin();
    assert(repo.InsertPayload(*tx, PayloadRecord{.id = third, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1}));
    assert(repo.InsertMetadataEvent(*tx, MetadataEventRecord{.id = p_str, .data = "{}", .schema = "s", .source = "t", .version = "1", .ts_ms = 1}));
    tx->Commit();
  }
  {
    auto first  = repo.Begin();
    auto second = repo.Begin();
    auto e1     = edge;
    e1.child_id = t_str;
    assert(repo.InsertLineage(*second, e1));
    second->Commit();
    auto e2      = edge;
    e2.parent_id = c_str;
    e2.child_id  = t_str;
    assert(repo.InsertLineage(*first, e2));
    first->Commit();
  }
  {
    auto tx = repo.Begin();
    assert(repo.GetParents(*tx, t_str).size() == 2);
    tx->Rollback();
  }

  // Deleting a payload takes its lineage with it, in both directions.
  {
    auto tx = repo.Begin();
    assert(repo.DeletePayload(*tx, parent));
    tx->Commit();
  }
  {
    auto tx = repo.Begin();
    assert(repo.GetParents(*tx, c_str).empty());
    const auto left = repo.GetParents(*tx, t_str);
    assert(left.size() == 1 && left[0].parent_id == c_str);
    assert(repo.DeletePayload(*tx, child));
    assert(repo.DeletePayload(*tx, third));
    tx->Commit();
  }
}

// LockPayload serialises read-modify-write on a payload. A second
// transaction that began before the first committed still sees the first's
// write once it holds the lock; without it, both read the old metadata and
// the later write silently discards the earlier one.
void VerifyPayloadLock(Repository& repo) {
  const auto id  = payload::util::GenerateUUID();
  const auto key = payload::util::ToString(id);
  {
    auto tx = repo.Begin();
    assert(repo.InsertPayload(*tx, PayloadRecord{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1}));
    tx->Commit();
  }
  {
    auto tx = repo.Begin();
    assert(repo.LockPayload(*tx, payload::util::ToString(payload::util::GenerateUUID())).code == ErrorCode::NotFound);
    tx->Rollback();
  }

  auto first = repo.Begin();
  assert(repo.LockPayload(*first, key));
  assert(!repo.GetMetadata(*first, key));

  std::atomic<bool>          second_locked{false};
  std::optional<std::string> second_saw;
  std::thread                second([&] {
    auto tx = repo.Begin();
    assert(repo.LockPayload(*tx, key));
    second_locked = true;
    if (auto m = repo.GetMetadata(*tx, key)) second_saw = m->json;
    assert(repo.UpsertMetadata(*tx, MetadataRecord{.id = key, .json = R"({"by":"second"})", .schema = "s", .updated_at_ms = 2}));
    tx->Commit();
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  assert(!second_locked && "LockPayload did not wait for the holder");
  assert(repo.UpsertMetadata(*first, MetadataRecord{.id = key, .json = R"({"by":"first"})", .schema = "s", .updated_at_ms = 1}));
  first->Commit();
  second.join();

  assert(second_saw && CanonicalJson(*second_saw) == CanonicalJson(R"({"by":"first"})"));
  auto tx = repo.Begin();
  assert(CanonicalJson(repo.GetMetadata(*tx, key)->json) == CanonicalJson(R"({"by":"second"})"));
  assert(repo.DeletePayload(*tx, id));
  tx->Commit();
}

// Labels round-trip, survive ordinary updates, and select rows by subset
// match in ListPayloads and CountPayloads, the same on both backends.
void VerifyLabels(Repository& repo) {
  const std::string run = "run-" + payload::util::ToString(payload::util::GenerateUUID()); // unique per run: Postgres outlives the process
  const auto        a   = payload::util::GenerateUUID();
  const auto        b   = payload::util::GenerateUUID();
  const auto        c   = payload::util::GenerateUUID();
  {
    auto tx  = repo.Begin();
    auto add = [&](const payload::util::UUID& id, std::map<std::string, std::string> labels) {
      PayloadRecord r{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1};
      r.labels = std::move(labels);
      assert(repo.InsertPayload(*tx, r));
    };
    add(a, {{"run", run}, {"sensor", "radio0"}, {"quote", "it's \"x\" \\ {}"}});
    add(b, {{"run", run}, {"sensor", "radio1"}});
    add(c, {});
    tx->Commit();
  }
  auto tx = repo.Begin();
  {
    const auto got = repo.GetPayload(*tx, a);
    assert(got && got->labels.size() == 3 && got->labels.at("quote") == "it's \"x\" \\ {}");
    assert(repo.GetPayload(*tx, c)->labels.empty());
  }
  // UpdatePayload does not touch labels, whatever the record carries.
  {
    auto r = *repo.GetPayload(*tx, a);
    r.version++;
    r.labels.clear();
    assert(repo.UpdatePayload(*tx, r));
    assert(repo.GetPayload(*tx, a)->labels.size() == 3);
  }
  auto ids = [&](const payload::db::PayloadListQuery& q) {
    std::vector<payload::util::UUID> out;
    for (const auto& r : repo.ListPayloads(*tx, q)) out.push_back(r.id);
    std::sort(out.begin(), out.end());
    return out;
  };
  auto sorted = [](std::vector<payload::util::UUID> v) {
    std::sort(v.begin(), v.end());
    return v;
  };
  assert(ids({.labels = {{"run", run}}}) == sorted({a, b}));
  assert(ids({.labels = {{"run", run}, {"sensor", "radio1"}}}) == sorted({b}));
  assert(ids({.labels = {{"run", run}, {"sensor", "nope"}}}).empty());
  assert(ids({.labels = {{"no-such-key", run}}}).empty());
  assert(ids({.tier = TIER_DISK_COLD, .labels = {{"run", run}}}).empty());
  assert(repo.CountPayloads(*tx, {.labels = {{"run", run}}}) == 2);
  assert(repo.CountPayloads(*tx, {.labels = {{"run", run}, {"sensor", "radio0"}}}) == 1);

  // SetPayloadLabels replaces the whole set.
  assert(repo.SetPayloadLabels(*tx, b, {{"stage", "decoded"}}));
  assert(repo.GetPayload(*tx, b)->labels == (std::map<std::string, std::string>{{"stage", "decoded"}}));
  assert(ids({.labels = {{"run", run}}}) == sorted({a}));
  tx->Commit();
  {
    auto t2 = repo.Begin();
    assert(repo.SetPayloadLabels(*t2, payload::util::GenerateUUID(), {}).code == ErrorCode::NotFound);
    t2->Rollback();
  }
  auto cleanup = repo.Begin();
  for (const auto& id : {a, b, c}) assert(repo.DeletePayload(*cleanup, id));
  cleanup->Commit();
}

// Input the service does not produce itself, where the two backends used to
// part ways: Postgres failed the statement (INTERNAL to the caller) and the
// in-memory backend stored or ignored it. Both now give the caller's answer.
template <typename F>
bool ThrowsInvalidArgument(F&& f) {
  try {
    f();
  } catch (const payload::util::InvalidArgument&) {
    return true;
  } catch (const std::exception& e) {
    std::cout << "expected InvalidArgument, got: " << e.what() << "\n";
  }
  return false;
}

void VerifyInputTheBackendsMustAgreeOn(Repository& repo) {
  const auto        id  = payload::util::GenerateUUID();
  const std::string sid = payload::util::ToString(id);
  {
    auto tx = repo.Begin();
    assert(repo.InsertPayload(*tx, PayloadRecord{.id = id, .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 1}));
    tx->Commit();
  }

  // --- metadata is a JSON document, or empty ---
  for (const char* bad :
       {"not json", "{'single':1}", "{unquoted:1}", "{\"a\":1,}", "[1,2", "\"\\u0000\"", "\"\\ud800\"", "{} trailing", "\xff\xfe"}) {
    auto tx = repo.Begin();
    assert(ThrowsInvalidArgument([&] { (void)repo.UpsertMetadata(*tx, MetadataRecord{.id = sid, .json = bad, .schema = "s", .updated_at_ms = 1}); }));
    tx->Rollback();
  }
  // Not JSON wins over "no such payload", on both.
  {
    auto tx = repo.Begin();
    assert(ThrowsInvalidArgument([&] {
      (void)repo.UpsertMetadata(*tx,
                                MetadataRecord{.id = payload::util::ToString(payload::util::GenerateUUID()), .json = "nope", .updated_at_ms = 1});
    }));
    tx->Rollback();
  }
  for (const char* good : {"{}", "[]", "\"text\"", "42", "-1.5", "true", " {\"a\":[1,{\"b\":null}],\"c\":\"caf\xc3\xa9\"} "}) {
    auto tx = repo.Begin();
    assert(repo.UpsertMetadata(*tx, MetadataRecord{.id = sid, .json = good, .schema = "s", .updated_at_ms = 1}));
    const auto read = repo.GetMetadata(*tx, sid);
    assert(read && CanonicalJson(read->json) == CanonicalJson(good));
    tx->Rollback();
  }
  // Empty is "no document", and so is a JSON null: both read back empty.
  for (const char* none : {"", "null", "  null "}) {
    auto tx = repo.Begin();
    assert(repo.UpsertMetadata(*tx, MetadataRecord{.id = sid, .json = none, .schema = "only-a-schema", .updated_at_ms = 1}));
    const auto read = repo.GetMetadata(*tx, sid);
    assert(read && read->json.empty() && read->schema == "only-a-schema");
    tx->Rollback();
  }

  // --- ids that are not UUIDs name nothing ---
  for (const std::string& bad : {std::string("not-a-uuid"), std::string(), std::string(64, 'a'), std::string("'; DROP TABLE payload; --"),
                                 sid.substr(0, 35), sid + "0", std::string("{") + sid + "}"}) {
    auto tx = repo.Begin();
    assert(!repo.GetMetadata(*tx, bad).has_value());
    assert(repo.GetParents(*tx, bad).empty());
    assert(repo.GetChildren(*tx, bad).empty());
    assert(repo.LockPayload(*tx, bad).code == ErrorCode::NotFound);
    assert(repo.UpsertMetadata(*tx, MetadataRecord{.id = bad, .json = "{}", .updated_at_ms = 1}).code == ErrorCode::NotFound);
    assert(repo.InsertMetadataEvent(*tx, MetadataEventRecord{.id = bad, .data = "x", .ts_ms = 1}).code == ErrorCode::NotFound);
    assert(repo.InsertLineage(*tx, LineageRecord{.parent_id = bad, .child_id = sid, .created_at_ms = 1}).code == ErrorCode::NotFound);
    assert(repo.InsertLineage(*tx, LineageRecord{.parent_id = sid, .child_id = bad, .created_at_ms = 1}).code == ErrorCode::NotFound);
    // Still usable: none of that reached the database as a failed statement.
    assert(repo.GetPayload(*tx, id).has_value());
    tx->Rollback();
  }

  // --- updating a payload that is not there ---
  {
    auto tx = repo.Begin();
    assert(repo.UpdatePayload(
                   *tx,
                   PayloadRecord{.id = payload::util::GenerateUUID(), .tier = TIER_RAM, .state = PAYLOAD_STATE_ACTIVE, .size_bytes = 1, .version = 2})
               .code == ErrorCode::NotFound);
    tx->Rollback();
  }

  // --- offsets and counts past what a BIGINT holds ---
  const uint64_t huge = std::numeric_limits<uint64_t>::max();
  StreamRecord   stream{.stream_namespace = "integration", .name = "agree-" + sid};
  {
    auto tx = repo.Begin();
    assert(repo.CreateStream(*tx, stream));
    std::vector<StreamEntryRecord> entries{StreamEntryRecord{.payload_uuid = sid}, StreamEntryRecord{.payload_uuid = sid}};
    assert(repo.AppendStreamEntries(*tx, stream.stream_id, entries));
    tx->Commit();
  }
  {
    auto tx = repo.Begin();
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, huge, std::nullopt, std::nullopt).empty());
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, huge - 1, 10, std::nullopt).empty());
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, huge, std::nullopt).size() == 2);
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, huge).empty());
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, huge, huge).empty());
    assert(repo.ReadStreamEntriesRange(*tx, stream.stream_id, huge, huge).empty());
    assert(repo.ReadStreamEntriesRange(*tx, stream.stream_id, 0, huge).size() == 2);
    assert(repo.TrimStreamEntriesToMaxCount(*tx, stream.stream_id, huge));
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt).size() == 2);
    assert(ThrowsInvalidArgument([&] {
      (void)repo.CommitConsumerOffset(*tx, StreamConsumerOffsetRecord{.stream_id = stream.stream_id, .consumer_group = "g", .offset = huge});
    }));
    std::vector<StreamEntryRecord> not_a_uuid{StreamEntryRecord{.payload_uuid = "short"}};
    assert(ThrowsInvalidArgument([&] { (void)repo.AppendStreamEntries(*tx, stream.stream_id, not_a_uuid); }));
    StreamRecord unbounded{.stream_namespace = "integration", .name = "agree-huge-" + sid, .retention_max_entries = huge};
    assert(ThrowsInvalidArgument([&] { (void)repo.CreateStream(*tx, unbounded); }));
    // Deleting "everything older than the end of time" empties the stream.
    assert(repo.DeleteStreamEntriesOlderThan(*tx, stream.stream_id, huge));
    assert(repo.ReadStreamEntries(*tx, stream.stream_id, 0, std::nullopt, std::nullopt).empty());
    tx->Rollback();
  }
  {
    auto tx = repo.Begin();
    assert(repo.DeleteStreamById(*tx, stream.stream_id));
    assert(repo.DeletePayload(*tx, id));
    tx->Commit();
  }
}

void RunBackendSuite(BackendFactory& backend) {
  std::cout << "running backend suite: " << backend.name << "\n";
  auto repo = backend.make_repository();

  VerifyAllocateCommitResolveDelete(*repo, payload::util::GenerateUUID());
  VerifyMetadataReadWrite(*repo, payload::util::GenerateUUID());
  VerifyLineageReadWrite(*repo, payload::util::GenerateUUID(), payload::util::GenerateUUID());
  VerifyRollbackBehavior(*repo, payload::util::GenerateUUID());
  VerifyListingCountingAndExpiry(*repo);
  VerifyPrepareForRestart(*repo);
  VerifyReferentialIntegrity(*repo);
  VerifyPayloadLock(*repo);
  VerifyLabels(*repo);
  VerifyInputTheBackendsMustAgreeOn(*repo);
  VerifyConcurrentUpdates(*repo, payload::util::GenerateUUID(), backend.supports_parallel_transactions);
  // Unique per run: (namespace, name) is UNIQUE, and a Postgres database
  // outlives the process, so a fixed name makes the second run of the suite
  // against the same database fail on a constraint rather than on anything
  // it is trying to test.
  VerifyStreamReadWrite(*repo, "integration", backend.name + "-stream-" + payload::util::ToString(payload::util::GenerateUUID()));

  VerifyRestartDurability(backend, payload::util::GenerateUUID());

  backend.cleanup();
}

} // namespace

int main() {
  std::vector<BackendFactory> backends;
  backends.push_back(MakeMemoryFactory());

#if PAYLOAD_DB_POSTGRES
  try {
    backends.push_back(MakePostgresFactory());
  } catch (const std::exception& ex) {
    std::cout << "skipping postgres integration suite: " << ex.what() << "\n";
  }
#endif

  for (auto& backend : backends) {
    RunBackendSuite(backend);
  }

  std::cout << "payload_manager_integration_repository_parity: pass\n";
  return 0;
}
