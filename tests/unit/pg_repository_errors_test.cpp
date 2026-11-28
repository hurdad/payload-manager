// PgRepository when the database refuses: every method's error path.
//
// The parity suite holds the two backends to the same answers when things
// work. What it cannot reach is the half of each Postgres method that turns a
// database error into the repository's own: a Result carrying an ErrorCode,
// or a runtime_error naming the call. A duplicate insert aborts the
// transaction, after which Postgres refuses every statement in it until
// rollback, so one aborted transaction drives every method down that path.
//
// Needs PAYLOAD_TEST_POSTGRES_URI (labelled parity, as CI provides it there);
// skips without it.

#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "internal/db/postgres/pg_pool.hpp"
#include "internal/db/postgres/pg_repository.hpp"
#include "internal/db/postgres/pg_schema.hpp"
#include "internal/util/uuid.hpp"

namespace {

using payload::db::ErrorCode;
namespace model = payload::db::model;

class PgErrors : public ::testing::Test {
 protected:
  void SetUp() override {
    const char* uri = std::getenv("PAYLOAD_TEST_POSTGRES_URI");
    if (uri == nullptr || *uri == '\0') GTEST_SKIP() << "PAYLOAD_TEST_POSTGRES_URI not set";
    payload::db::postgres::BootstrapSchema(uri);
    repo_ = std::make_shared<payload::db::postgres::PgRepository>(std::make_shared<payload::db::postgres::PgPool>(uri, 2));
  }

  model::PayloadRecord Record() const {
    model::PayloadRecord r;
    r.id         = payload::util::GenerateUUID();
    r.tier       = payload::manager::v1::TIER_RAM;
    r.state      = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
    r.size_bytes = 8;
    return r;
  }

  std::shared_ptr<payload::db::postgres::PgRepository> repo_;
};

// Throwing methods must say which call failed.
template <typename F>
void ExpectThrowNaming(F&& f, const std::string& name) {
  try {
    f();
    ADD_FAILURE() << name << " did not throw on an aborted transaction";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find(name + " failed"), std::string::npos) << e.what();
  }
}

} // namespace

TEST_F(PgErrors, ConstraintViolationsMapToTheRepositorysCodes) {
  const auto r = Record();
  {
    auto tx = repo_->Begin();
    ASSERT_TRUE(repo_->InsertPayload(*tx, r));
    tx->Commit();
  }
  {
    auto tx = repo_->Begin();
    EXPECT_EQ(repo_->InsertPayload(*tx, r).code, ErrorCode::AlreadyExists) << "unique_violation";
  }
  {
    // Metadata for a payload that does not exist: foreign_key_violation.
    auto                  tx = repo_->Begin();
    model::MetadataRecord m;
    m.id   = payload::util::ToString(payload::util::GenerateUUID());
    m.json = "{}";
    EXPECT_EQ(repo_->UpsertMetadata(*tx, m).code, ErrorCode::NotFound);
  }
  {
    auto tx = repo_->Begin();
    EXPECT_EQ(repo_->LockPayload(*tx, "not-a-uuid").code, ErrorCode::NotFound);
    EXPECT_EQ(repo_->LockPayload(*tx, payload::util::ToString(payload::util::GenerateUUID())).code, ErrorCode::NotFound);
  }
  auto tx = repo_->Begin();
  ASSERT_TRUE(repo_->DeletePayload(*tx, r.id));
  tx->Commit();
}

TEST_F(PgErrors, EveryMethodFailsCleanlyOnAnAbortedTransaction) {
  const auto existing = Record();
  {
    auto tx = repo_->Begin();
    ASSERT_TRUE(repo_->InsertPayload(*tx, existing));
    tx->Commit();
  }

  auto tx = repo_->Begin();
  ASSERT_EQ(repo_->InsertPayload(*tx, existing).code, ErrorCode::AlreadyExists); // aborts tx
  const auto id  = existing.id;
  const auto sid = payload::util::ToString(id);

  // Result-returning: an error, never Ok and never an escaped exception.
  EXPECT_FALSE(repo_->InsertPayload(*tx, Record()));
  EXPECT_FALSE(repo_->SetPayloadLabels(*tx, id, {{"k", "v"}}));
  EXPECT_FALSE(repo_->UpdatePayload(*tx, existing));
  EXPECT_FALSE(repo_->DeletePayload(*tx, id));
  EXPECT_FALSE(repo_->LockPayload(*tx, sid));
  model::MetadataRecord meta;
  meta.id   = sid;
  meta.json = "{}";
  EXPECT_FALSE(repo_->UpsertMetadata(*tx, meta));
  model::MetadataEventRecord event;
  event.id   = sid;
  event.data = "x";
  EXPECT_FALSE(repo_->InsertMetadataEvent(*tx, event));
  model::LineageRecord edge;
  edge.parent_id = sid;
  edge.child_id  = sid;
  EXPECT_FALSE(repo_->InsertLineage(*tx, edge));
  model::StreamRecord stream;
  stream.stream_namespace = "ns";
  stream.name             = "s";
  EXPECT_FALSE(repo_->CreateStream(*tx, stream));
  EXPECT_FALSE(repo_->DeleteStreamByName(*tx, "ns", "s"));
  EXPECT_FALSE(repo_->DeleteStreamById(*tx, 1));
  std::vector<model::StreamEntryRecord> entries(1);
  entries[0].payload_uuid = sid;
  EXPECT_FALSE(repo_->AppendStreamEntries(*tx, 1, entries));
  EXPECT_FALSE(repo_->TrimStreamEntriesToMaxCount(*tx, 1, 10));
  EXPECT_FALSE(repo_->DeleteStreamEntriesOlderThan(*tx, 1, 1000));
  model::StreamConsumerOffsetRecord offset;
  offset.stream_id      = 1;
  offset.consumer_group = "g";
  EXPECT_FALSE(repo_->CommitConsumerOffset(*tx, offset));

  // Value-returning: a runtime_error naming the call.
  ExpectThrowNaming([&] { (void)repo_->GetPayload(*tx, id); }, "GetPayload");
  ExpectThrowNaming([&] { (void)repo_->ListPayloads(*tx, {}); }, "ListPayloads");
  ExpectThrowNaming([&] { (void)repo_->CountPayloads(*tx, {}); }, "CountPayloads");
  ExpectThrowNaming([&] { (void)repo_->ListExpiredPayloads(*tx, 1); }, "ListExpiredPayloads");
  ExpectThrowNaming([&] { (void)repo_->GetMetadata(*tx, sid); }, "GetMetadata");
  ExpectThrowNaming([&] { (void)repo_->GetParents(*tx, sid); }, "GetParents");
  ExpectThrowNaming([&] { (void)repo_->GetChildren(*tx, sid); }, "GetChildren");
  ExpectThrowNaming([&] { (void)repo_->GetStreamByName(*tx, "ns", "s"); }, "GetStreamByName");
  ExpectThrowNaming([&] { (void)repo_->GetStreamById(*tx, 1); }, "GetStreamById");
  // These four let the driver's exception through unwrapped; still an
  // exception, never a wrong answer.
  EXPECT_ANY_THROW((void)repo_->ReadStreamEntries(*tx, 1, 0, 10, std::nullopt));
  EXPECT_ANY_THROW((void)repo_->GetMaxStreamOffset(*tx, 1));
  EXPECT_ANY_THROW((void)repo_->ReadStreamEntriesRange(*tx, 1, 0, 10));
  EXPECT_ANY_THROW((void)repo_->GetConsumerOffset(*tx, 1, "g"));
  tx.reset(); // rolls back

  auto cleanup = repo_->Begin();
  ASSERT_TRUE(repo_->DeletePayload(*cleanup, id));
  cleanup->Commit();
}
