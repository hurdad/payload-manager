/*
  Payload labels through CatalogService: set on allocate, changed with
  UpdatePayloadLabels, filtered with ListPayloadsRequest.label_selector, and
  validated before anything is stored. Repository behaviour on both backends
  is covered by the parity suite; this is the service contract.
*/

#include <arrow/buffer.h>
#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/service/catalog_service.hpp"
#include "internal/service/service_context.hpp"
#include "internal/storage/storage_backend.hpp"
#include "internal/util/errors.hpp"
#include "payload/manager/v1.hpp"

namespace {

namespace v1 = payload::manager::v1;

class HeapBackend final : public payload::storage::StorageBackend {
 public:
  std::shared_ptr<arrow::Buffer> Allocate(const v1::PayloadID& id, uint64_t size_bytes) override {
    auto buf             = std::shared_ptr<arrow::Buffer>(*arrow::AllocateBuffer(static_cast<int64_t>(size_bytes)));
    buffers_[id.value()] = buf;
    return buf;
  }
  std::shared_ptr<arrow::Buffer> Read(const v1::PayloadID& id) override {
    return buffers_.at(id.value());
  }
  void Write(const v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buf, bool) override {
    buffers_[id.value()] = buf;
  }
  void Remove(const v1::PayloadID& id) override {
    buffers_.erase(id.value());
  }
  v1::Tier TierType() const override {
    return v1::TIER_DISK_HOT;
  }

 private:
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

struct Fixture {
  Fixture() {
    payload::storage::StorageFactory::TierMap storage;
    storage[v1::TIER_DISK_HOT] = std::make_shared<HeapBackend>();
    repo                       = std::make_shared<payload::db::memory::MemoryRepository>();
    ctx.repository             = repo;
    ctx.lease_mgr              = std::make_shared<payload::lease::LeaseManager>();
    ctx.manager                = std::make_shared<payload::core::PayloadManager>(storage, ctx.lease_mgr, repo);
    catalog                    = std::make_unique<payload::service::CatalogService>(ctx);
  }

  v1::PayloadID Allocate(const std::map<std::string, std::string>& labels) {
    v1::AllocatePayloadRequest req;
    req.set_size_bytes(16);
    req.set_preferred_tier(v1::TIER_DISK_HOT);
    req.mutable_labels()->insert(labels.begin(), labels.end());
    return catalog->Allocate(req).payload_descriptor().payload_id();
  }

  v1::ListPayloadsResponse List(const std::map<std::string, std::string>& selector, int page_size = 50, const std::string& token = "") {
    v1::ListPayloadsRequest req;
    req.set_page_size(page_size);
    req.set_page_token(token);
    req.mutable_label_selector()->insert(selector.begin(), selector.end());
    return catalog->ListPayloads(req);
  }

  std::shared_ptr<payload::db::memory::MemoryRepository> repo;
  payload::service::ServiceContext                       ctx;
  std::unique_ptr<payload::service::CatalogService>      catalog;
};

std::map<std::string, std::string> AsMap(const google::protobuf::Map<std::string, std::string>& m) {
  return {m.begin(), m.end()};
}

} // namespace

TEST(CatalogLabels, AllocateStoresLabelsAndTheDescriptorCarriesThem) {
  Fixture                    f;
  v1::AllocatePayloadRequest req;
  req.set_size_bytes(16);
  req.set_preferred_tier(v1::TIER_DISK_HOT);
  (*req.mutable_labels())["run"] = "r1";
  const auto resp                = f.catalog->Allocate(req);
  EXPECT_EQ(AsMap(resp.payload_descriptor().labels()), (std::map<std::string, std::string>{{"run", "r1"}}));

  const auto listed = f.List({});
  ASSERT_EQ(listed.payloads_size(), 1);
  EXPECT_EQ(AsMap(listed.payloads(0).labels()), (std::map<std::string, std::string>{{"run", "r1"}}));
}

TEST(CatalogLabels, SelectorFiltersPagesAndTotalCount) {
  Fixture f;
  for (int i = 0; i < 5; ++i) f.Allocate({{"run", "r1"}, {"sensor", i % 2 ? "radio1" : "radio0"}});
  f.Allocate({{"run", "r2"}});
  f.Allocate({});

  EXPECT_EQ(f.List({}).total_count(), 7);
  EXPECT_EQ(f.List({{"run", "r1"}}).total_count(), 5);
  EXPECT_EQ(f.List({{"run", "r1"}, {"sensor", "radio0"}}).total_count(), 3);
  EXPECT_EQ(f.List({{"run", "r3"}}).payloads_size(), 0);

  // The cursor composes with the selector: two pages of 2 then 1.
  const auto p1 = f.List({{"run", "r1"}, {"sensor", "radio0"}}, 2);
  ASSERT_EQ(p1.payloads_size(), 2);
  ASSERT_FALSE(p1.next_page_token().empty());
  const auto p2 = f.List({{"run", "r1"}, {"sensor", "radio0"}}, 2, p1.next_page_token());
  EXPECT_EQ(p2.payloads_size(), 1);
  EXPECT_TRUE(p2.next_page_token().empty());
  for (const auto& p : {p1, p2}) {
    for (const auto& s : p.payloads()) EXPECT_EQ(s.labels().at("sensor"), "radio0");
  }
}

TEST(CatalogLabels, UpdateSetsRemovesAndReadsBack) {
  Fixture    f;
  const auto id = f.Allocate({{"run", "r1"}, {"stage", "raw"}});
  f.ctx.manager->Commit(id); // caches its descriptor, which the update must follow

  v1::UpdatePayloadLabelsRequest req;
  *req.mutable_id()                = id;
  (*req.mutable_set())["stage"]    = "decoded";
  (*req.mutable_set())["operator"] = "alice";
  req.add_remove("run");
  req.add_remove("not-there"); // removing an absent key is fine
  const auto                               resp = f.catalog->UpdateLabels(req);
  const std::map<std::string, std::string> want{{"operator", "alice"}, {"stage", "decoded"}};
  EXPECT_EQ(AsMap(resp.labels()), want);

  // An empty request reads them.
  v1::UpdatePayloadLabelsRequest read;
  *read.mutable_id() = id;
  EXPECT_EQ(AsMap(f.catalog->UpdateLabels(read).labels()), want);

  // A key both set and removed is set.
  v1::UpdatePayloadLabelsRequest both;
  *both.mutable_id()         = id;
  (*both.mutable_set())["x"] = "1";
  both.add_remove("x");
  EXPECT_EQ(f.catalog->UpdateLabels(both).labels().at("x"), "1");

  // ResolveSnapshot's cached descriptor follows the change.
  EXPECT_EQ(f.ctx.manager->ResolveSnapshot(id).labels().at("stage"), "decoded");
  EXPECT_EQ(f.List({{"stage", "decoded"}}).total_count(), 1);
  EXPECT_EQ(f.List({{"run", "r1"}}).total_count(), 0);
}

TEST(CatalogLabels, UpdateOfAnUnknownPayloadIsNotFound) {
  Fixture                        f;
  v1::UpdatePayloadLabelsRequest req;
  *req.mutable_id()         = payload::util::ToProto(payload::util::GenerateUUID());
  (*req.mutable_set())["a"] = "b";
  EXPECT_THROW(f.catalog->UpdateLabels(req), payload::util::NotFound);
}

TEST(CatalogLabels, InvalidLabelsAreRefusedBeforeAnythingIsStored) {
  Fixture f;
  auto    allocate_with = [&](const std::map<std::string, std::string>& labels) {
    v1::AllocatePayloadRequest req;
    req.set_size_bytes(16);
    req.set_preferred_tier(v1::TIER_DISK_HOT);
    req.mutable_labels()->insert(labels.begin(), labels.end());
    return f.catalog->Allocate(req);
  };
  for (const std::string& bad_key : std::vector<std::string>{"", "Upper", "has space", "semi;colon", std::string(64, 'k')}) {
    EXPECT_THROW(allocate_with({{bad_key, "v"}}), payload::util::InvalidArgument) << "key '" << bad_key << "'";
  }
  EXPECT_THROW(allocate_with({{"k", std::string(257, 'v')}}), payload::util::InvalidArgument);
  // Not UTF-8: a truncated sequence, a lone continuation byte, an overlong '/',
  // an encoded surrogate. Each used to pass, and the Postgres labels codec then
  // stored something other than what was sent.
  for (const std::string bad_value : {"\xe2\x82", "\x80", "\xc0\xaf", "\xed\xa0\x80"}) {
    EXPECT_THROW(allocate_with({{"k", bad_value}}), payload::util::InvalidArgument);
  }
  std::map<std::string, std::string> too_many;
  for (int i = 0; i < 65; ++i) too_many["k" + std::to_string(i)] = "v";
  EXPECT_THROW(allocate_with(too_many), payload::util::InvalidArgument);
  EXPECT_EQ(f.List({}).total_count(), 0) << "a refused allocation must not reach the catalog";

  // At the limits is fine.
  std::map<std::string, std::string> at_limit;
  for (int i = 0; i < 64; ++i) at_limit["k" + std::to_string(i)] = std::string(256, 'v');
  at_limit.erase("k0");
  at_limit[std::string(63, 'a')] = "v";
  EXPECT_NO_THROW(allocate_with(at_limit));
  EXPECT_NO_THROW(allocate_with({{"city", "Z\xc3\xbcrich \xe2\x82\xac \xf0\x9f\x93\xa6"}})); // multi-byte UTF-8 is fine

  // Selectors are held to the same key rules.
  EXPECT_THROW(f.List({{"Bad Key", "v"}}), payload::util::InvalidArgument);

  // An update that would push the set past 64 is refused and changes nothing.
  const auto                     id = f.Allocate({});
  v1::UpdatePayloadLabelsRequest grow;
  *grow.mutable_id() = id;
  for (int i = 0; i < 64; ++i) (*grow.mutable_set())["a" + std::to_string(i)] = "v";
  f.catalog->UpdateLabels(grow);
  v1::UpdatePayloadLabelsRequest one_more;
  *one_more.mutable_id()             = id;
  (*one_more.mutable_set())["extra"] = "v";
  EXPECT_THROW(f.catalog->UpdateLabels(one_more), payload::util::InvalidArgument);
  v1::UpdatePayloadLabelsRequest read;
  *read.mutable_id() = id;
  EXPECT_EQ(f.catalog->UpdateLabels(read).labels_size(), 64);
}
