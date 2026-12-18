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
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <pqxx/pqxx>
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

// ---------------------------------------------------------------------------
// Event data is bytes
// ---------------------------------------------------------------------------

namespace {

std::string Hex(const std::string& bytes) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string           out;
  for (const unsigned char c : bytes) {
    out.push_back(kHex[c >> 4]);
    out.push_back(kHex[c & 0x0f]);
  }
  return out;
}

} // namespace

TEST_F(PgErrors, EventDataIsStoredByteForByte) {
  // The column is BYTEA and the value is a serialized message. Sent as text
  // it was read in bytea escape syntax: "\101" became "A", a lone backslash
  // failed the insert, and everything after a NUL was dropped.
  const auto                     r   = Record();
  const auto                     sid = payload::util::ToString(r.id);
  const std::vector<std::string> samples{
      std::string("\\101 was three bytes, not one"),
      std::string("a lone \\ backslash"),
      std::string("ends in one\\"),
      std::string("\\x4142 is not hex input"),
      std::string("before\0after", 12),
      std::string("\x00\x01\xff\xfe\x80'\"", 7),
      std::string(),
  };
  {
    auto tx = repo_->Begin();
    ASSERT_TRUE(repo_->InsertPayload(*tx, r));
    uint64_t ts = 1;
    for (const auto& data : samples) {
      model::MetadataEventRecord event;
      event.id       = sid;
      event.data     = data;
      event.ts_ms    = ts++;
      const auto res = repo_->InsertMetadataEvent(*tx, event);
      ASSERT_TRUE(res) << Hex(data) << ": " << res.message;
    }
    tx->Commit();
  }
  {
    pqxx::connection conn(std::getenv("PAYLOAD_TEST_POSTGRES_URI"));
    pqxx::work       tx(conn);
    const auto       rows =
        tx.exec("SELECT encode(data, 'hex'), data IS NULL FROM payload_metadata_events WHERE id=$1::uuid ORDER BY ts_ms;", pqxx::params{sid});
    ASSERT_EQ(rows.size(), samples.size());
    for (size_t i = 0; i < samples.size(); ++i) {
      EXPECT_EQ(std::string(rows[static_cast<int>(i)][0].c_str()), Hex(samples[i])) << "sample " << i;
      EXPECT_FALSE(rows[static_cast<int>(i)][1].as<bool>()) << "sample " << i << " (empty is not NULL)";
    }
  }
  auto cleanup = repo_->Begin();
  ASSERT_TRUE(repo_->DeletePayload(*cleanup, r.id));
  cleanup->Commit();
}

// ---------------------------------------------------------------------------
// Schema bootstrap
// ---------------------------------------------------------------------------

namespace {

// A schema of its own, so a test can build an old database or hold locks
// without touching the tables every other suite shares. `uri` selects it.
class ScratchSchema {
 public:
  explicit ScratchSchema(const std::string& base_uri, const std::string& tag) : base_uri_(base_uri) {
    name_ = "pm_" + tag + "_" + std::to_string(::getpid());
    Exec("DROP SCHEMA IF EXISTS " + name_ + " CASCADE; CREATE SCHEMA " + name_ + ";");
    uri = base_uri + (base_uri.find('?') == std::string::npos ? "?" : "&") + "options=-csearch_path%3D" + name_;
  }
  ~ScratchSchema() {
    try {
      Exec("DROP SCHEMA IF EXISTS " + name_ + " CASCADE;");
    } catch (...) {
      // best-effort: the database is the test run's own
    }
  }

  std::string uri;

 private:
  void Exec(const std::string& sql) {
    pqxx::connection     conn(base_uri_);
    pqxx::nontransaction tx(conn);
    tx.exec(sql);
  }

  std::string base_uri_;
  std::string name_;
};

} // namespace

TEST_F(PgErrors, BootstrapUpgradesADatabaseThatStillHasThePersistColumn) {
  // The oldest schema: `persist` where no_evict is now. The rename used to
  // run after no_evict had been added, so it failed and the server could not
  // start against such a database. This also runs with a second `payload`
  // table in the same database (the shared one, in public), which the
  // unscoped information_schema lookups used to trip over.
  ScratchSchema scratch(std::getenv("PAYLOAD_TEST_POSTGRES_URI"), "legacy");
  const auto    id = payload::util::ToString(payload::util::GenerateUUID());
  {
    pqxx::connection conn(scratch.uri);
    pqxx::work       tx(conn);
    tx.exec(
        "CREATE TABLE payload (id UUID PRIMARY KEY, tier SMALLINT NOT NULL, state SMALLINT NOT NULL, size_bytes BIGINT NOT NULL, "
        "version BIGINT NOT NULL, expires_at_ms BIGINT, persist SMALLINT NOT NULL DEFAULT 0);");
    tx.exec("INSERT INTO payload(id,tier,state,size_bytes,version,persist) VALUES($1::uuid,2,2,8,1,1);", pqxx::params{id});
    tx.commit();
  }

  ASSERT_NO_THROW(payload::db::postgres::BootstrapSchema(scratch.uri));
  ASSERT_NO_THROW(payload::db::postgres::BootstrapSchema(scratch.uri)) << "and again, as every start does";

  pqxx::connection conn(scratch.uri);
  pqxx::work       tx(conn);
  const auto       columns = tx.exec(
      "SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='payload' "
            "AND column_name IN ('persist','no_evict') ORDER BY 1;");
  ASSERT_EQ(columns.size(), 1);
  EXPECT_STREQ(columns[0][0].c_str(), "no_evict");
  const auto row = tx.exec("SELECT no_evict, labels::text FROM payload WHERE id=$1::uuid;", pqxx::params{id});
  ASSERT_EQ(row.size(), 1);
  EXPECT_EQ(row[0][0].as<int>(), 1) << "the old persist flag is the new no_evict";
  EXPECT_STREQ(row[0][1].c_str(), "{}");

  // The repository works against it.
  auto       repo = std::make_shared<payload::db::postgres::PgRepository>(std::make_shared<payload::db::postgres::PgPool>(scratch.uri, 1));
  auto       rtx  = repo->Begin();
  const auto got  = repo->GetPayload(*rtx, payload::util::FromString(id));
  ASSERT_TRUE(got.has_value());
  EXPECT_TRUE(got->no_evict);
}

TEST_F(PgErrors, BootstrapOfACurrentSchemaDoesNotWaitForWriters) {
  // What a second instance does on start, while the first is mid-transaction.
  // Every ALTER TABLE ... ADD COLUMN IF NOT EXISTS used to need ACCESS
  // EXCLUSIVE on payload, so this waited for the writer (and stalled every
  // other query behind itself meanwhile).
  ScratchSchema scratch(std::getenv("PAYLOAD_TEST_POSTGRES_URI"), "quiet");
  payload::db::postgres::BootstrapSchema(scratch.uri);

  pqxx::connection writer(scratch.uri);
  pqxx::work       open_tx(writer);
  open_tx.exec("INSERT INTO payload(id,tier,state,size_bytes,version) VALUES($1::uuid,2,2,8,1);",
               pqxx::params{payload::util::ToString(payload::util::GenerateUUID())});
  open_tx.exec("INSERT INTO streams(namespace,name) VALUES('ns','open');");

  const auto started = std::chrono::steady_clock::now();
  EXPECT_NO_THROW(payload::db::postgres::BootstrapSchema(scratch.uri, std::chrono::milliseconds(2000)));
  EXPECT_LT(std::chrono::steady_clock::now() - started, std::chrono::milliseconds(1500)) << "it waited on the open transaction";
  open_tx.abort();
}

TEST_F(PgErrors, BootstrapGivesUpOnALockInsteadOfQueueing) {
  ScratchSchema scratch(std::getenv("PAYLOAD_TEST_POSTGRES_URI"), "locked");
  payload::db::postgres::BootstrapSchema(scratch.uri);

  pqxx::connection holder(scratch.uri);
  pqxx::work       open_tx(holder);
  open_tx.exec("LOCK TABLE payload IN ACCESS EXCLUSIVE MODE;");

  const auto started = std::chrono::steady_clock::now();
  try {
    payload::db::postgres::BootstrapSchema(scratch.uri, std::chrono::milliseconds(300));
    ADD_FAILURE() << "bootstrap went through a table locked ACCESS EXCLUSIVE";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("could not lock a table within 300 ms"), std::string::npos) << e.what();
  }
  EXPECT_LT(std::chrono::steady_clock::now() - started, std::chrono::seconds(10));
  open_tx.abort();
}
