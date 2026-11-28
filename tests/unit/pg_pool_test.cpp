// PgPool and PgTransaction against a real database: what happens when the
// server drops connections, when the pool is exhausted, and that a committed
// transaction gives its connection back.
//
// Needs PAYLOAD_TEST_POSTGRES_URI; skips without it.

#include "internal/db/postgres/pg_pool.hpp"

#include <arrow/buffer.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <pqxx/pqxx>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/postgres/pg_repository.hpp"
#include "internal/db/postgres/pg_schema.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/errors.hpp"
#include "payload/manager/v1.hpp"

namespace {

using payload::db::postgres::PgPool;
using payload::db::postgres::PgRepository;
using namespace payload::manager::v1;
using namespace std::chrono_literals;

const char* Uri() {
  const char* uri = std::getenv("PAYLOAD_TEST_POSTGRES_URI");
  return (uri != nullptr && *uri != '\0') ? uri : nullptr;
}

// The pools under test connect under their own application_name, so ending
// "every connection", as a restart or failover would, touches only theirs and
// never another test sharing the database.
constexpr const char* kAppName = "pm-pool-test";

std::string PoolUri() {
  std::string uri = Uri();
  uri += (uri.find('?') == std::string::npos) ? '?' : '&';
  return uri + "application_name=" + kAppName;
}

void TerminateOtherBackends() {
  pqxx::connection c(Uri());
  pqxx::work       w(c);
  w.exec("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1", pqxx::params{kAppName});
  w.commit();
}

class PgPoolTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (Uri() == nullptr) GTEST_SKIP() << "PAYLOAD_TEST_POSTGRES_URI not set";
    payload::db::postgres::BootstrapSchema(Uri());
  }
};

TEST_F(PgPoolTest, UnsetSettingsGetDefaults) {
  auto pool = std::make_shared<PgPool>(PoolUri(), 0, 0ms);
  EXPECT_EQ(pool->GetStats().max, PgPool::kDefaultMaxConnections);
}

TEST_F(PgPoolTest, RecoversAfterTheServerDropsEveryConnection) {
  auto         pool = std::make_shared<PgPool>(PoolUri(), 3);
  PgRepository repo(pool);
  {
    // Three connections, all idle afterwards.
    auto a = repo.Begin();
    auto b = repo.Begin();
    auto c = repo.Begin();
    repo.ListPayloads(*a);
    repo.ListPayloads(*b);
    repo.ListPayloads(*c);
  }
  ASSERT_EQ(pool->GetStats().idle, 3u);

  TerminateOtherBackends();

  // The very next request succeeds: the dead connection is found at BEGIN,
  // the idle list is discarded, and a fresh connection serves it.
  for (int i = 0; i < 3; ++i) {
    auto tx = repo.Begin();
    EXPECT_NO_THROW(repo.ListPayloads(*tx)) << "attempt " << i;
    tx->Commit();
  }
}

TEST_F(PgPoolTest, ConnectionBrokenMidTransactionIsNotReused) {
  auto         pool = std::make_shared<PgPool>(PoolUri(), 1);
  PgRepository repo(pool);
  {
    auto tx = repo.Begin();
    TerminateOtherBackends();
    EXPECT_ANY_THROW(repo.ListPayloads(*tx));
  }
  EXPECT_EQ(pool->GetStats().idle, 0u);
  EXPECT_EQ(pool->GetStats().in_use, 0u);
  auto tx = repo.Begin();
  EXPECT_NO_THROW(repo.ListPayloads(*tx));
}

TEST_F(PgPoolTest, CommitReturnsTheConnectionAtOnce) {
  auto         pool = std::make_shared<PgPool>(PoolUri(), 1, 2000ms);
  PgRepository repo(pool);
  auto         first = repo.Begin();
  repo.ListPayloads(*first);
  first->Commit();
  // `first` is still in scope. With one connection this used to wait forever.
  auto second = repo.Begin();
  EXPECT_NO_THROW(repo.ListPayloads(*second));
  second->Commit();
}

TEST_F(PgPoolTest, UseAfterCommitIsALogicError) {
  auto         pool = std::make_shared<PgPool>(PoolUri(), 1);
  PgRepository repo(pool);
  auto         tx = repo.Begin();
  tx->Commit();
  // The repository wraps what the driver layer throws; the message is what
  // has to name the misuse.
  try {
    repo.ListPayloads(*tx);
    ADD_FAILURE() << "use after commit did not throw";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("used after commit or rollback"), std::string::npos) << e.what();
  }
}

TEST_F(PgPoolTest, ExhaustedPoolFailsWithUnavailableInsteadOfWaitingForever) {
  auto         pool = std::make_shared<PgPool>(PoolUri(), 1, 300ms);
  PgRepository repo(pool);
  auto         held    = repo.Begin();
  const auto   started = std::chrono::steady_clock::now();
  EXPECT_THROW(repo.Begin(), payload::util::Unavailable);
  const auto waited = std::chrono::steady_clock::now() - started;
  EXPECT_GE(waited, 250ms);
  EXPECT_LT(waited, 5s);
}

// The probe that found B2: with one connection, a spill began its second
// transaction while the first still held the only connection.
class MemStore final : public payload::storage::StorageBackend {
 public:
  explicit MemStore(Tier tier) : tier_(tier) {
  }
  std::shared_ptr<arrow::Buffer> Allocate(const PayloadID& id, uint64_t n) override {
    auto b            = std::shared_ptr<arrow::Buffer>(*arrow::AllocateBuffer(static_cast<int64_t>(n)));
    data_[id.value()] = b;
    return b;
  }
  std::shared_ptr<arrow::Buffer> Read(const PayloadID& id) override {
    return data_.at(id.value());
  }
  void Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& b, bool) override {
    data_[id.value()] = b;
  }
  void Remove(const PayloadID& id) override {
    data_.erase(id.value());
  }
  Tier TierType() const override {
    return tier_;
  }

 private:
  Tier                                                            tier_;
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> data_;
};

TEST_F(PgPoolTest, SpillAndExpiryWorkWithASingleConnection) {
  auto                                      repo = std::make_shared<PgRepository>(std::make_shared<PgPool>(PoolUri(), 1, 2000ms));
  payload::storage::StorageFactory::TierMap storage;
  storage[TIER_RAM]      = std::make_shared<MemStore>(TIER_RAM);
  storage[TIER_DISK_HOT] = std::make_shared<MemStore>(TIER_DISK_HOT);
  payload::core::PayloadManager manager(storage, std::make_shared<payload::lease::LeaseManager>(), repo);

  const auto spilled = manager.Allocate(64, TIER_RAM);
  manager.Commit(spilled.payload_id());
  ASSERT_NO_THROW(manager.ExecuteSpill(spilled.payload_id(), TIER_DISK_HOT, false));
  EXPECT_EQ(manager.ResolveSnapshot(spilled.payload_id()).tier(), TIER_DISK_HOT);

  const auto expiring = manager.Allocate(64, TIER_RAM, /*ttl_ms=*/1);
  manager.Commit(expiring.payload_id());
  std::this_thread::sleep_for(20ms);
  ASSERT_NO_THROW(manager.ExpireStale());
  EXPECT_THROW(manager.ResolveSnapshot(expiring.payload_id()), payload::util::NotFound);
}

} // namespace
