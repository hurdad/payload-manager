// The in-memory repository at commit, and the input checks it shares with
// the Postgres backend (tests/integration/repository_parity_test.cpp holds
// the two to the same answers against a real database).

#include <gtest/gtest.h>

#include <cctype>
#include <string>

#include "internal/db/api/input_checks.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::db::ErrorCode;
using payload::db::memory::MemoryRepository;
namespace model = payload::db::model;

model::PayloadRecord Record(const payload::util::UUID& id) {
  model::PayloadRecord r;
  r.id         = id;
  r.tier       = payload::manager::v1::TIER_RAM;
  r.state      = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r.size_bytes = 8;
  r.version    = 1;
  return r;
}

void Insert(MemoryRepository& repo, const payload::util::UUID& id) {
  auto tx = repo.Begin();
  ASSERT_TRUE(repo.InsertPayload(*tx, Record(id)));
  tx->Commit();
}

TEST(MemoryRepositoryCommit, RowsWrittenForAPayloadDeletedMeanwhileAreNotKept) {
  // Metadata, an event and lineage are checked against the transaction's
  // snapshot. A Delete that commits between that check and this commit has
  // already cascaded, so writing them afterwards left rows for a payload
  // that no longer exists -- which Postgres' foreign keys rule out.
  MemoryRepository repo;
  const auto       doomed = payload::util::GenerateUUID();
  const auto       other  = payload::util::GenerateUUID();
  const auto       keeper = payload::util::GenerateUUID();
  const auto       d      = payload::util::ToString(doomed);
  const auto       o      = payload::util::ToString(other);
  const auto       k      = payload::util::ToString(keeper);
  Insert(repo, doomed);
  Insert(repo, other);
  Insert(repo, keeper);

  auto writer = repo.Begin();
  ASSERT_TRUE(repo.UpsertMetadata(*writer, model::MetadataRecord{.id = d, .json = R"({"a":1})", .schema = "s", .updated_at_ms = 1}));
  ASSERT_TRUE(repo.UpsertMetadata(*writer, model::MetadataRecord{.id = k, .json = R"({"b":2})", .schema = "s", .updated_at_ms = 1}));
  ASSERT_TRUE(repo.InsertMetadataEvent(*writer, model::MetadataEventRecord{.id = d, .data = "e", .ts_ms = 1}));
  ASSERT_TRUE(repo.InsertLineage(*writer, model::LineageRecord{.parent_id = d, .child_id = o, .created_at_ms = 1}));
  ASSERT_TRUE(repo.InsertLineage(*writer, model::LineageRecord{.parent_id = o, .child_id = d, .created_at_ms = 1}));
  ASSERT_TRUE(repo.InsertLineage(*writer, model::LineageRecord{.parent_id = k, .child_id = o, .created_at_ms = 1}));

  {
    auto deleter = repo.Begin();
    ASSERT_TRUE(repo.DeletePayload(*deleter, doomed));
    deleter->Commit();
  }
  writer->Commit();

  auto tx = repo.Begin();
  EXPECT_FALSE(repo.GetPayload(*tx, doomed).has_value());
  EXPECT_FALSE(repo.GetMetadata(*tx, d).has_value()) << "metadata for a deleted payload";
  EXPECT_TRUE(repo.GetChildren(*tx, d).empty()) << "an edge from a deleted payload";
  EXPECT_TRUE(repo.GetParents(*tx, d).empty()) << "an edge to a deleted payload";
  for (const auto& e : repo.GetParents(*tx, o)) EXPECT_NE(e.parent_id, d);
  // What the same transaction wrote for payloads that are still there stays.
  ASSERT_TRUE(repo.GetMetadata(*tx, k).has_value());
  EXPECT_EQ(repo.GetMetadata(*tx, k)->json, R"({"b":2})");
  ASSERT_EQ(repo.GetChildren(*tx, k).size(), 1u);
  EXPECT_EQ(repo.GetChildren(*tx, k)[0].child_id, o);

  // And the id is free to be used again without inheriting anything.
  tx->Rollback();
  Insert(repo, doomed);
  auto again = repo.Begin();
  EXPECT_FALSE(repo.GetMetadata(*again, d).has_value());
  EXPECT_TRUE(repo.GetChildren(*again, d).empty());
}

TEST(MemoryRepositoryCommit, RowsForAPayloadInsertedInTheSameTransactionAreKept) {
  MemoryRepository repo;
  const auto       parent = payload::util::GenerateUUID();
  const auto       child  = payload::util::GenerateUUID();
  const auto       p      = payload::util::ToString(parent);
  const auto       c      = payload::util::ToString(child);

  auto tx = repo.Begin();
  ASSERT_TRUE(repo.InsertPayload(*tx, Record(parent)));
  ASSERT_TRUE(repo.InsertPayload(*tx, Record(child)));
  ASSERT_TRUE(repo.UpsertMetadata(*tx, model::MetadataRecord{.id = p, .json = "{}", .schema = "s", .updated_at_ms = 1}));
  ASSERT_TRUE(repo.InsertLineage(*tx, model::LineageRecord{.parent_id = p, .child_id = c, .created_at_ms = 1}));
  tx->Commit();

  auto read = repo.Begin();
  EXPECT_TRUE(repo.GetMetadata(*read, p).has_value());
  EXPECT_EQ(repo.GetChildren(*read, p).size(), 1u);
}

// ---------------------------------------------------------------------------
// Shared input checks
// ---------------------------------------------------------------------------

TEST(MetadataJson, AcceptsJsonAndNothingElse) {
  using payload::db::NormalizeMetadataJson;
  for (const char* good :
       {"{}", "[]", "0", "-0", "1.5e-3", "1E+2", "\"s\"", "true", "false", " [1, 2,\t3]\n", R"({"a":{"b":[null,true,"\u00e9\ud83d\ude00\n\/"]}})"}) {
    EXPECT_EQ(NormalizeMetadataJson(good), good) << good;
  }
  for (const char* bad : {"x",         "{",         "}",        "[1,]",        "{\"a\":1,}",  "{'a':1}",     "{a:1}",        "01",    "1.",
                          ".5",        "+1",        "1e",       "0x10",        "NaN",         "Infinity",    "tru",          "nul",   "\"a",
                          "\"\\x41\"", "\"\\u12\"", "\"\t\"",   "\"\\u0000\"", "\"\\ud800\"", "\"\\udc00\"", "\"\\ud800x\"", "{} {}", "[] x",
                          "// c\n{}",  "{\"a\" 1}", "{\"a\":}", "[1 2]",       "1e999999",    " ",           "\xc3"}) {
    EXPECT_THROW((void)NormalizeMetadataJson(bad), payload::util::InvalidArgument) << bad;
  }
  EXPECT_THROW((void)NormalizeMetadataJson(std::string("{}\0", 3)), payload::util::InvalidArgument) << "a NUL after the document";
}

TEST(MetadataJson, EmptyAndNullAreNoDocument) {
  using payload::db::NormalizeMetadataJson;
  EXPECT_EQ(NormalizeMetadataJson(""), "");
  EXPECT_EQ(NormalizeMetadataJson("null"), "");
  EXPECT_EQ(NormalizeMetadataJson(" null\n"), "");
  EXPECT_EQ(NormalizeMetadataJson("[null]"), "[null]") << "only a top-level null";
  EXPECT_EQ(NormalizeMetadataJson("\"null\""), "\"null\"");
}

TEST(MetadataJson, DeepNestingIsRefusedNotOverflowed) {
  using payload::db::NormalizeMetadataJson;
  const auto nested = [](int depth) { return std::string(static_cast<size_t>(depth), '[') + std::string(static_cast<size_t>(depth), ']'); };
  EXPECT_NO_THROW((void)NormalizeMetadataJson(nested(100)));
  EXPECT_THROW((void)NormalizeMetadataJson(nested(100000)), payload::util::InvalidArgument);
}

TEST(MemoryRepositoryInput, MetadataMustBeJsonAndIdsMustBeCanonical) {
  MemoryRepository repo;
  const auto       id  = payload::util::GenerateUUID();
  const auto       sid = payload::util::ToString(id);
  Insert(repo, id);

  auto tx = repo.Begin();
  EXPECT_THROW((void)repo.UpsertMetadata(*tx, model::MetadataRecord{.id = sid, .json = "not json", .updated_at_ms = 1}),
               payload::util::InvalidArgument);
  ASSERT_TRUE(repo.UpsertMetadata(*tx, model::MetadataRecord{.id = sid, .json = "null", .schema = "s", .updated_at_ms = 1}));
  EXPECT_EQ(repo.GetMetadata(*tx, sid)->json, "");

  // The same UUID spelled another way is not a second key for the payload.
  std::string upper = sid;
  for (auto& c : upper) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  if (upper != sid) {
    EXPECT_EQ(repo.UpsertMetadata(*tx, model::MetadataRecord{.id = upper, .json = "{}", .updated_at_ms = 1}).code, ErrorCode::NotFound);
    EXPECT_EQ(repo.LockPayload(*tx, upper).code, ErrorCode::NotFound);
  }
  std::string undashed = sid;
  std::erase(undashed, '-');
  EXPECT_EQ(repo.InsertMetadataEvent(*tx, model::MetadataEventRecord{.id = undashed, .data = "x", .ts_ms = 1}).code, ErrorCode::NotFound);
  EXPECT_EQ(repo.LockPayload(*tx, " " + sid.substr(1)).code, ErrorCode::NotFound);
  EXPECT_TRUE(repo.LockPayload(*tx, sid));
}

} // namespace
