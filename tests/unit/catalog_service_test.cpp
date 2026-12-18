#include "internal/service/catalog_service.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <thread>

#include "internal/db/memory/memory_repository.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/service/service_context.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace {

using payload::manager::v1::AddLineageRequest;
using payload::manager::v1::GetLineageRequest;
using payload::manager::v1::METADATA_UPDATE_MODE_MERGE;
using payload::manager::v1::METADATA_UPDATE_MODE_REPLACE;
using payload::manager::v1::UpdatePayloadMetadataRequest;

payload::service::ServiceContext BuildServiceContext(bool with_metadata_cache) {
  payload::service::ServiceContext ctx;
  ctx.repository = std::make_shared<payload::db::memory::MemoryRepository>();
  if (with_metadata_cache) {
    ctx.metadata = std::make_shared<payload::metadata::MetadataCache>();
  }
  return ctx;
}

// Metadata and lineage reference payloads, which must exist (Postgres
// enforces it with foreign keys, the in-memory backend checks the same). Id()
// creates a payload the first time a name is used and returns its id.
std::map<std::string, std::string> g_ids;
payload::service::ServiceContext*  g_ctx = nullptr;

std::string Id(const std::string& name) {
  auto it = g_ids.find(name);
  if (it != g_ids.end()) return it->second;
  const auto                        uuid = payload::util::GenerateUUID();
  auto                              tx   = g_ctx->repository->Begin();
  payload::db::model::PayloadRecord r;
  r.id         = uuid;
  r.tier       = payload::manager::v1::TIER_RAM;
  r.state      = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
  r.size_bytes = 1;
  r.version    = 1;
  EXPECT_TRUE(g_ctx->repository->InsertPayload(*tx, r));
  tx->Commit();
  return g_ids[name] = payload::util::ToString(uuid);
}

// The same payload's id as a request carries it: the 16 raw bytes. The
// repository's metadata and lineage tables are keyed by the text form, Id().
std::string Bin(const std::string& name) {
  return payload::util::ToProto(payload::util::FromString(Id(name))).value();
}

AddLineageRequest MakeLineageRequest(const std::string& child, const std::string& parent, const std::string& op) {
  AddLineageRequest req;
  req.mutable_child()->set_value(Bin(child));
  auto* edge = req.add_parents();
  edge->mutable_parent()->set_value(Bin(parent));
  edge->set_operation(op);
  edge->set_role("test");
  return req;
}

} // namespace

TEST(CatalogService, UpdateMetadataUpsertsIntoRepositoryWithoutCache) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  UpdatePayloadMetadataRequest req;
  req.mutable_id()->set_value(Bin("payload-1"));
  req.set_mode(METADATA_UPDATE_MODE_REPLACE);
  req.mutable_metadata()->set_data("{\"state\":\"new\"}");
  req.mutable_metadata()->set_schema("schema.v1");

  const auto resp = service.UpdateMetadata(req);

  auto       record_tx = ctx.repository->Begin();
  const auto db_record = ctx.repository->GetMetadata(*record_tx, Id("payload-1"));
  ASSERT_TRUE(db_record.has_value());
  EXPECT_EQ(db_record->json, "{\"state\":\"new\"}");
  EXPECT_EQ(db_record->schema, "schema.v1");

  EXPECT_EQ(resp.metadata().data(), "{\"state\":\"new\"}");
  EXPECT_EQ(resp.metadata().schema(), "schema.v1");
}

TEST(CatalogService, UpdateMetadataMergeUsesRepositoryStateAndWritesThroughCache) {
  auto                             ctx = BuildServiceContext(true);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  UpdatePayloadMetadataRequest replace;
  replace.mutable_id()->set_value(Bin("payload-merge"));
  replace.set_mode(METADATA_UPDATE_MODE_REPLACE);
  replace.mutable_metadata()->set_data(R"("initial")");
  replace.mutable_metadata()->set_schema("schema.v1");
  service.UpdateMetadata(replace);

  UpdatePayloadMetadataRequest merge;
  merge.mutable_id()->set_value(Bin("payload-merge"));
  merge.set_mode(METADATA_UPDATE_MODE_MERGE);
  merge.mutable_metadata()->set_schema("schema.v2");

  const auto resp = service.UpdateMetadata(merge);

  auto       record_tx = ctx.repository->Begin();
  const auto db_record = ctx.repository->GetMetadata(*record_tx, Id("payload-merge"));
  ASSERT_TRUE(db_record.has_value());
  EXPECT_EQ(db_record->json, R"("initial")");
  EXPECT_EQ(db_record->schema, "schema.v2");

  const auto cached = ctx.metadata->Get(merge.id());
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(cached->data(), R"("initial")");
  EXPECT_EQ(cached->schema(), "schema.v2");

  EXPECT_EQ(resp.metadata().data(), R"("initial")");
  EXPECT_EQ(resp.metadata().schema(), "schema.v2");
}

TEST(CatalogService, AddLineageInsertsIntoRepositoryWhenGraphIsMissing) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  service.AddLineage(MakeLineageRequest("child", "parent-a", "op-a"));
  service.AddLineage(MakeLineageRequest("child", "parent-b", "op-b"));

  auto       tx      = ctx.repository->Begin();
  const auto parents = ctx.repository->GetParents(*tx, Id("child"));
  EXPECT_EQ(parents.size(), 2u);

  const auto has_op_a = std::any_of(parents.begin(), parents.end(), [](const auto& edge) { return edge.operation == "op-a"; });
  const auto has_op_b = std::any_of(parents.begin(), parents.end(), [](const auto& edge) { return edge.operation == "op-b"; });
  EXPECT_TRUE(has_op_a);
  EXPECT_TRUE(has_op_b);
}

TEST(CatalogService, GetLineageTraversesRepositoryGraph) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  service.AddLineage(MakeLineageRequest("B", "A", "a_to_b"));
  service.AddLineage(MakeLineageRequest("C", "B", "b_to_c"));
  service.AddLineage(MakeLineageRequest("D", "C", "c_to_d"));

  GetLineageRequest upstream_all;
  upstream_all.mutable_id()->set_value(Bin("D"));
  upstream_all.set_upstream(true);
  upstream_all.set_max_depth(0);
  const auto all_edges = service.GetLineage(upstream_all);
  // Ids come back as the 16 bytes every other call takes, not as text.
  for (const auto& edge : all_edges.edges()) {
    EXPECT_EQ(edge.parent().value().size(), 16u);
  }
  EXPECT_EQ(all_edges.edges_size(), 3);

  GetLineageRequest upstream_depth_1;
  upstream_depth_1.mutable_id()->set_value(Bin("D"));
  upstream_depth_1.set_upstream(true);
  upstream_depth_1.set_max_depth(1);
  const auto one_hop = service.GetLineage(upstream_depth_1);
  EXPECT_EQ(one_hop.edges_size(), 1);
  EXPECT_EQ(one_hop.edges(0).operation(), "c_to_d");

  GetLineageRequest downstream;
  downstream.mutable_id()->set_value(Bin("A"));
  downstream.set_upstream(false);
  downstream.set_max_depth(0);
  const auto down_edges = service.GetLineage(downstream);
  EXPECT_EQ(down_edges.edges_size(), 3);
}

// GetLineage on a payload with no recorded edges must return an empty response,
// not throw.
TEST(CatalogService, GetLineageOnUnknownPayloadReturnsEmpty) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  GetLineageRequest req;
  req.mutable_id()->set_value(payload::util::ToProto(payload::util::GenerateUUID()).value());
  req.set_upstream(true);
  req.set_max_depth(0);

  // If GetLineage throws, the test fails with an unhandled exception — which is
  // the "must not throw" assertion.  The separate edges_size check confirms the
  // empty-response contract.
  const auto resp = service.GetLineage(req);
  EXPECT_EQ(resp.edges_size(), 0) << "no edges must be returned for a payload with no lineage";
}

// Diamond DAG: A→B, A→C, B→D, C→D.
// Traversing upstream from D must return each edge exactly once (4 edges total:
// D←B, D←C, B←A, C←A) — the shared ancestor A must not be double-counted.
TEST(CatalogService, GetLineageDiamondDagNoDuplicateEdges) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  service.AddLineage(MakeLineageRequest("B", "A", "a_to_b"));
  service.AddLineage(MakeLineageRequest("C", "A", "a_to_c"));
  service.AddLineage(MakeLineageRequest("D", "B", "b_to_d"));
  service.AddLineage(MakeLineageRequest("D", "C", "c_to_d"));

  GetLineageRequest req;
  req.mutable_id()->set_value(Bin("D"));
  req.set_upstream(true);
  req.set_max_depth(0);

  const auto resp = service.GetLineage(req);
  // 4 distinct edges in the diamond: D←B, D←C, B←A, C←A.
  EXPECT_EQ(resp.edges_size(), 4) << "diamond DAG must return 4 distinct edges with no duplicates";
}

// Two merges on one payload at once, one changing the data and the other the
// schema: both must land. Each used to read the current document, and the
// later write put back the field the earlier one had just changed.
TEST(CatalogService, ConcurrentMergesDoNotLoseEachOthersFields) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx             = &ctx;
  const auto id     = Id("contended");
  const auto bin_id = Bin("contended");

  for (int round = 0; round < 200; ++round) {
    UpdatePayloadMetadataRequest base;
    base.mutable_id()->set_value(bin_id);
    base.set_mode(METADATA_UPDATE_MODE_REPLACE);
    base.mutable_metadata()->set_data(R"("data-0")");
    base.mutable_metadata()->set_schema("schema-0");
    service.UpdateMetadata(base);

    const auto  data   = "\"data-" + std::to_string(round + 1) + "\""; // metadata is a JSON document
    const auto  schema = "schema-" + std::to_string(round + 1);
    std::thread a([&] {
      UpdatePayloadMetadataRequest r;
      r.mutable_id()->set_value(bin_id);
      r.set_mode(METADATA_UPDATE_MODE_MERGE);
      r.mutable_metadata()->set_data(data);
      service.UpdateMetadata(r);
    });
    std::thread b([&] {
      UpdatePayloadMetadataRequest r;
      r.mutable_id()->set_value(bin_id);
      r.set_mode(METADATA_UPDATE_MODE_MERGE);
      r.mutable_metadata()->set_schema(schema);
      service.UpdateMetadata(r);
    });
    a.join();
    b.join();

    auto       tx     = ctx.repository->Begin();
    const auto stored = ctx.repository->GetMetadata(*tx, id);
    ASSERT_TRUE(stored.has_value());
    ASSERT_EQ(stored->json, data) << "round " << round;
    ASSERT_EQ(stored->schema, schema) << "round " << round;
  }
}

TEST(CatalogService, UpdateMetadataForAnUnknownPayloadIsNotFound) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  UpdatePayloadMetadataRequest     req;
  req.mutable_id()->set_value(payload::util::ToProto(payload::util::GenerateUUID()).value());
  req.set_mode(METADATA_UPDATE_MODE_MERGE);
  req.mutable_metadata()->set_data("{}");
  EXPECT_THROW(service.UpdateMetadata(req), payload::util::NotFound);
}

namespace {
// A chain n0 <- n1 <- ... <- n<len-1>, each the parent of the next.
void AddChain(payload::service::CatalogService& service, const std::string& prefix, int len) {
  for (int i = 1; i < len; ++i) {
    service.AddLineage(MakeLineageRequest(prefix + std::to_string(i), prefix + std::to_string(i - 1), "step"));
  }
}
} // namespace

// max_depth 0 used to walk the whole graph; it now means a default depth.
TEST(CatalogService, GetLineageWithNoDepthStopsAtTheDefault) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;
  AddChain(service, "n", 40);

  GetLineageRequest req;
  req.mutable_id()->set_value(Bin("n0"));
  req.set_max_depth(0);
  const auto resp = service.GetLineage(req);
  EXPECT_EQ(resp.edges_size(), 32);
  EXPECT_FALSE(resp.truncated());
}

TEST(CatalogService, GetLineageClampsAHugeDepth) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;
  AddChain(service, "c", 300);

  GetLineageRequest req;
  req.mutable_id()->set_value(Bin("c0"));
  req.set_max_depth(std::numeric_limits<uint32_t>::max());
  EXPECT_EQ(service.GetLineage(req).edges_size(), 256);
}

TEST(CatalogService, GetLineageCapsTheEdgesAndSaysSo) {
  auto                             ctx = BuildServiceContext(false);
  payload::service::CatalogService service(ctx);
  g_ids.clear();
  g_ctx = &ctx;

  // One child with 10,001 parents, the parents created in one transaction.
  constexpr int     kParents = 10'001;
  AddLineageRequest add;
  add.mutable_child()->set_value(Bin("wide-child"));
  {
    auto tx = ctx.repository->Begin();
    for (int i = 0; i < kParents; ++i) {
      payload::db::model::PayloadRecord r;
      r.id         = payload::util::GenerateUUID();
      r.tier       = payload::manager::v1::TIER_RAM;
      r.state      = payload::manager::v1::PAYLOAD_STATE_ACTIVE;
      r.size_bytes = 1;
      r.version    = 1;
      ASSERT_TRUE(ctx.repository->InsertPayload(*tx, r));
      auto* edge = add.add_parents();
      edge->mutable_parent()->set_value(payload::util::ToProto(r.id).value());
      edge->set_operation("fan-in");
    }
    tx->Commit();
  }
  service.AddLineage(add);

  GetLineageRequest req;
  req.mutable_id()->set_value(Bin("wide-child"));
  req.set_upstream(true);
  req.set_max_depth(1);
  const auto resp = service.GetLineage(req);
  EXPECT_EQ(resp.edges_size(), 10'000);
  EXPECT_TRUE(resp.truncated());

  // Under the cap is not truncated.
  GetLineageRequest small;
  small.mutable_id()->set_value(Bin("wide-child"));
  small.set_upstream(false);
  EXPECT_FALSE(service.GetLineage(small).truncated());
}
