// The memory backend's transactions merge stream state per stream. They used
// to replace all of it with their own start-time snapshot, so a transaction
// that committed after an append it had not seen erased that append, and the
// next append reused its offsets.
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "internal/db/memory/memory_repository.hpp"
#include "internal/db/model/payload_record.hpp"
#include "internal/db/model/stream_entry_record.hpp"
#include "internal/db/model/stream_record.hpp"
#include "internal/service/service_context.hpp"
#include "internal/service/stream_service.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace {
namespace pm    = payload::manager::v1;
namespace model = payload::db::model;
using payload::db::memory::MemoryRepository;

uint64_t MakeStream(MemoryRepository& repo, const std::string& name, const std::string& ns = "merge") {
  auto                tx = repo.Begin();
  model::StreamRecord s;
  s.stream_namespace = ns;
  s.name             = name;
  EXPECT_TRUE(repo.CreateStream(*tx, s));
  tx->Commit();
  return s.stream_id;
}

std::vector<model::StreamEntryRecord> Entries(int n) {
  std::vector<model::StreamEntryRecord> v(n);
  for (auto& e : v) e.payload_uuid = payload::util::ToString(payload::util::GenerateUUID());
  return v;
}

size_t Count(MemoryRepository& repo, uint64_t id) {
  auto tx = repo.Begin();
  return repo.ReadStreamEntries(*tx, id, 0, std::nullopt, std::nullopt).size();
}

void InsertPayload(MemoryRepository& repo, payload::db::Transaction& tx) {
  model::PayloadRecord r;
  r.id    = payload::util::GenerateUUID();
  r.tier  = pm::TIER_RAM;
  r.state = pm::PAYLOAD_STATE_ALLOCATED;
  ASSERT_TRUE(repo.InsertPayload(tx, r));
}

TEST(MemoryRepositoryStreamMerge, APayloadTransactionCommittedAfterAnAppendKeepsTheAppend) {
  MemoryRepository repo;
  const auto       x = MakeStream(repo, "x");

  auto payload_tx = repo.Begin(); // an Allocate that began before the append
  {
    auto tx = repo.Begin();
    auto e  = Entries(3);
    ASSERT_TRUE(repo.AppendStreamEntries(*tx, x, e));
    tx->Commit();
  }
  InsertPayload(repo, *payload_tx);
  payload_tx->Commit();

  EXPECT_EQ(Count(repo, x), 3u);
  auto tx = repo.Begin();
  auto e  = Entries(1);
  ASSERT_TRUE(repo.AppendStreamEntries(*tx, x, e));
  tx->Commit();
  EXPECT_EQ(e[0].offset, 3u) << "offsets 0..2 were handed out again";
}

TEST(MemoryRepositoryStreamMerge, AnAppendToOneStreamKeepsAnInterleavedAppendToAnother) {
  MemoryRepository repo;
  const auto       a = MakeStream(repo, "a");
  const auto       b = MakeStream(repo, "b");

  auto ta = repo.Begin();
  auto tb = repo.Begin();
  auto ea = Entries(2);
  auto eb = Entries(5);
  ASSERT_TRUE(repo.AppendStreamEntries(*ta, a, ea));
  ASSERT_TRUE(repo.AppendStreamEntries(*tb, b, eb));
  tb->Commit();
  ta->Commit();

  EXPECT_EQ(Count(repo, a), 2u);
  EXPECT_EQ(Count(repo, b), 5u);
}

TEST(MemoryRepositoryStreamMerge, AnOlderTransactionDoesNotBringBackADeletedStream) {
  MemoryRepository repo;
  const auto       x = MakeStream(repo, "x");

  auto stale = repo.Begin(); // still sees x
  {
    auto tx = repo.Begin();
    ASSERT_TRUE(repo.DeleteStreamById(*tx, x));
    tx->Commit();
  }
  InsertPayload(repo, *stale);
  stale->Commit();

  auto tx = repo.Begin();
  EXPECT_FALSE(repo.GetStreamByName(*tx, "merge", "x").has_value());
  EXPECT_FALSE(repo.GetStreamById(*tx, x).has_value());
}

TEST(MemoryRepositoryStreamMerge, AnOlderTransactionDoesNotEraseAStreamCreatedSinceItBegan) {
  MemoryRepository repo;
  auto             stale = repo.Begin();
  const auto       x     = MakeStream(repo, "x");
  InsertPayload(repo, *stale);
  stale->Commit();

  auto tx = repo.Begin();
  EXPECT_TRUE(repo.GetStreamById(*tx, x).has_value());
  // And the next stream gets a fresh id, not x's again.
  tx->Rollback();
  EXPECT_NE(MakeStream(repo, "y"), x);
}

TEST(MemoryRepositoryStreamMerge, AConsumerOffsetSurvivesAnInterleavedTransaction) {
  MemoryRepository repo;
  const auto       x = MakeStream(repo, "x");

  auto stale = repo.Begin();
  {
    auto tx = repo.Begin();
    ASSERT_TRUE(repo.CommitConsumerOffset(*tx, {.stream_id = x, .consumer_group = "g", .offset = 9}));
    tx->Commit();
  }
  auto e = Entries(1);
  ASSERT_TRUE(repo.AppendStreamEntries(*stale, x, e)); // writes x, not g's offset
  stale->Commit();

  auto       tx = repo.Begin();
  const auto g  = repo.GetConsumerOffset(*tx, x, "g");
  ASSERT_TRUE(g.has_value());
  EXPECT_EQ(g->offset, 9u);
}

TEST(MemoryRepositoryStreamMerge, NamesThatShareASeparatorAreDistinctStreams) {
  MemoryRepository repo;
  const auto       one = MakeStream(repo, "c", "a#b");
  const auto       two = MakeStream(repo, "b#c", "a");
  EXPECT_NE(one, two);
}

TEST(MemoryRepositoryStreamMerge, ParallelAppendsToTwoStreamsAllSurvive) {
  auto                             repo = std::make_shared<MemoryRepository>();
  payload::service::ServiceContext ctx;
  ctx.repository = repo;
  payload::service::StreamService svc(ctx);
  pm::StreamID                    a, b;
  a.set_namespace_("merge");
  a.set_name("a");
  b.set_namespace_("merge");
  b.set_name("b");
  for (const auto& s : {a, b}) {
    pm::CreateStreamRequest c;
    *c.mutable_stream() = s;
    svc.CreateStream(c);
  }
  constexpr int kAppends = 1000;
  auto          run      = [&](const pm::StreamID& s) {
    for (int i = 0; i < kAppends; ++i) {
      pm::AppendRequest req;
      *req.mutable_stream() = s;
      const auto id         = payload::util::GenerateUUID();
      req.add_items()->mutable_payload_id()->set_value(std::string(reinterpret_cast<const char*>(id.data()), id.size()));
      svc.Append(req);
    }
  };
  std::thread ta(run, a), tb(run, b);
  ta.join();
  tb.join();
  for (const auto& s : {a, b}) {
    pm::ReadRequest rr;
    *rr.mutable_stream() = s;
    rr.set_max_entries(10000);
    const auto resp = svc.Read(rr);
    ASSERT_EQ(resp.entries_size(), kAppends) << s.name();
    EXPECT_EQ(resp.entries(kAppends - 1).offset(), static_cast<uint64_t>(kAppends - 1)) << s.name();
  }
}

} // namespace
