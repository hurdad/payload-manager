#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <stdexcept>
#include <unordered_map>

#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/grpc/catalog_server.hpp"
#include "internal/grpc/data_server.hpp"
#include "internal/grpc/stream_server.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/lineage/lineage_graph.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/service/catalog_service.hpp"
#include "internal/service/data_service.hpp"
#include "internal/service/service_context.hpp"
#include "internal/service/stream_service.hpp"
#include "internal/storage/storage_backend.hpp"
#include "payload/manager/v1.hpp"

namespace {

using payload::manager::v1::TIER_RAM;

// Allocate refuses tiers with no store, so the status mapping tests need a RAM
// backend; a heap buffer keeps them free of shm.
class HeapBackend final : public payload::storage::StorageBackend {
 public:
  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) override {
    auto result = arrow::AllocateBuffer(static_cast<int64_t>(size_bytes));
    if (!result.ok()) throw std::runtime_error(result.status().ToString());
    std::shared_ptr<arrow::Buffer> buf(std::move(*result));
    if (size_bytes > 0) std::memset(buf->mutable_data(), 0, static_cast<size_t>(size_bytes));
    buffers_[id.value()] = buf;
    return buf;
  }
  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override {
    return buffers_.at(id.value());
  }
  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buf, bool) override {
    buffers_[id.value()] = buf;
  }
  void Remove(const payload::manager::v1::PayloadID& id) override {
    buffers_.erase(id.value());
  }
  payload::manager::v1::Tier TierType() const override {
    return TIER_RAM;
  }

 private:
  std::unordered_map<std::string, std::shared_ptr<arrow::Buffer>> buffers_;
};

payload::service::ServiceContext BuildServiceContext() {
  payload::service::ServiceContext ctx;
  auto                             repository = std::make_shared<payload::db::memory::MemoryRepository>();
  ctx.manager =
      std::make_shared<payload::core::PayloadManager>(payload::storage::StorageFactory::TierMap{{TIER_RAM, std::make_shared<HeapBackend>()}},
                                                      std::make_shared<payload::lease::LeaseManager>(), repository);
  ctx.repository = repository;
  ctx.metadata   = std::make_shared<payload::metadata::MetadataCache>();
  ctx.lineage    = std::make_shared<payload::lineage::LineageGraph>();
  return ctx;
}

payload::manager::v1::PayloadID AllocateAndCommit(payload::service::ServiceContext& ctx) {
  const auto desc      = ctx.manager->Allocate(128, TIER_RAM);
  const auto committed = ctx.manager->Commit(desc.payload_id());
  (void)committed;
  return desc.payload_id();
}

} // namespace

TEST(GrpcStatus, CommitMissingPayloadReturnsNotFound) {
  auto                         ctx             = BuildServiceContext();
  auto                         catalog_service = std::make_shared<payload::service::CatalogService>(ctx);
  payload::grpc::CatalogServer server(catalog_service);

  payload::manager::v1::CommitPayloadRequest req;
  req.mutable_id()->set_value("missing-payload");
  payload::manager::v1::CommitPayloadResponse resp;
  ::grpc::ServerContext                       grpc_ctx;

  const auto status = server.CommitPayload(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
}

TEST(GrpcStatus, AcquireUnsupportedLeaseModeReturnsFailedPrecondition) {
  auto                      ctx          = BuildServiceContext();
  auto                      data_service = std::make_shared<payload::service::DataService>(ctx);
  payload::grpc::DataServer server(data_service);

  payload::manager::v1::AcquireReadLeaseRequest req;
  req.mutable_id()->set_value("payload-id");
  req.set_mode(static_cast<payload::manager::v1::LeaseMode>(999));

  payload::manager::v1::AcquireReadLeaseResponse resp;
  ::grpc::ServerContext                          grpc_ctx;

  const auto status = server.AcquireReadLease(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
}

TEST(GrpcStatus, DeleteWithActiveLeaseReturnsAborted) {
  auto                         ctx             = BuildServiceContext();
  auto                         catalog_service = std::make_shared<payload::service::CatalogService>(ctx);
  payload::grpc::CatalogServer server(catalog_service);

  const auto id = AllocateAndCommit(ctx);
  ctx.manager->AcquireReadLease(id, TIER_RAM, 10'000);

  payload::manager::v1::DeleteRequest req;
  *req.mutable_id() = id;
  req.set_force(false);

  google::protobuf::Empty resp;
  ::grpc::ServerContext   grpc_ctx;

  const auto status = server.Delete(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::ABORTED);
}

TEST(GrpcStatus, PinMissingPayloadReturnsNotFound) {
  auto                         ctx             = BuildServiceContext();
  auto                         catalog_service = std::make_shared<payload::service::CatalogService>(ctx);
  payload::grpc::CatalogServer server(catalog_service);

  payload::manager::v1::PinRequest req;
  req.mutable_id()->set_value("missing-payload");
  req.set_duration_ms(1000);

  google::protobuf::Empty resp;
  ::grpc::ServerContext   grpc_ctx;

  const auto status = server.Pin(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
}

TEST(GrpcStatus, CreateStreamMissingNameReturnsFailedPrecondition) {
  auto                        ctx            = BuildServiceContext();
  auto                        stream_service = std::make_shared<payload::service::StreamService>(ctx);
  payload::grpc::StreamServer server(stream_service);

  payload::manager::v1::CreateStreamRequest req;
  req.mutable_stream()->set_namespace_("ns");

  google::protobuf::Empty resp;
  ::grpc::ServerContext   grpc_ctx;

  const auto status = server.CreateStream(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
}

TEST(GrpcStatus, DeleteStreamMissingNameReturnsFailedPrecondition) {
  auto                        ctx            = BuildServiceContext();
  auto                        stream_service = std::make_shared<payload::service::StreamService>(ctx);
  payload::grpc::StreamServer server(stream_service);

  payload::manager::v1::DeleteStreamRequest req;
  req.mutable_stream()->set_namespace_("ns");

  google::protobuf::Empty resp;
  ::grpc::ServerContext   grpc_ctx;

  const auto status = server.DeleteStream(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
}

// Fix 3: Allocate with zero bytes must return INVALID_ARGUMENT (not INTERNAL).
TEST(GrpcStatus, AllocateZeroBytesReturnsInvalidArgument) {
  auto                         ctx             = BuildServiceContext();
  auto                         catalog_service = std::make_shared<payload::service::CatalogService>(ctx);
  payload::grpc::CatalogServer server(catalog_service);

  payload::manager::v1::AllocatePayloadRequest req;
  req.set_size_bytes(0);
  req.set_preferred_tier(TIER_RAM);

  payload::manager::v1::AllocatePayloadResponse resp;
  ::grpc::ServerContext                         grpc_ctx;

  const auto status = server.AllocatePayload(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
}

// Fix 3: Allocate with oversized bytes (> 128 GiB) must return INVALID_ARGUMENT.
TEST(GrpcStatus, AllocateOversizedBytesReturnsInvalidArgument) {
  auto                         ctx             = BuildServiceContext();
  auto                         catalog_service = std::make_shared<payload::service::CatalogService>(ctx);
  payload::grpc::CatalogServer server(catalog_service);

  payload::manager::v1::AllocatePayloadRequest req;
  req.set_size_bytes(static_cast<uint64_t>(128) * 1024 * 1024 * 1024 + 1);
  req.set_preferred_tier(TIER_RAM);

  payload::manager::v1::AllocatePayloadResponse resp;
  ::grpc::ServerContext                         grpc_ctx;

  const auto status = server.AllocatePayload(&grpc_ctx, &req, &resp);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
}

// Every unary stream RPC on a stream that does not exist maps the service's
// exception to NOT_FOUND rather than letting it escape the handler or
// reporting INTERNAL.
TEST(GrpcStatus, StreamRpcsOnAMissingStreamReturnNotFound) {
  auto                        ctx            = BuildServiceContext();
  auto                        stream_service = std::make_shared<payload::service::StreamService>(ctx);
  payload::grpc::StreamServer server(stream_service);
  auto                        missing = [](auto& req) {
    req.mutable_stream()->set_namespace_("ns");
    req.mutable_stream()->set_name("absent");
  };

  {
    payload::manager::v1::AppendRequest req;
    missing(req);
    req.add_items()->set_duration_ns(1);
    payload::manager::v1::AppendResponse resp;
    ::grpc::ServerContext                grpc_ctx;
    EXPECT_EQ(server.Append(&grpc_ctx, &req, &resp).error_code(), ::grpc::StatusCode::NOT_FOUND) << "Append";
  }
  {
    payload::manager::v1::ReadRequest req;
    missing(req);
    payload::manager::v1::ReadResponse resp;
    ::grpc::ServerContext              grpc_ctx;
    EXPECT_EQ(server.Read(&grpc_ctx, &req, &resp).error_code(), ::grpc::StatusCode::NOT_FOUND) << "Read";
  }
  {
    payload::manager::v1::CommitRequest req;
    missing(req);
    req.set_consumer_group("g");
    req.set_offset(1);
    google::protobuf::Empty resp;
    ::grpc::ServerContext   grpc_ctx;
    EXPECT_EQ(server.Commit(&grpc_ctx, &req, &resp).error_code(), ::grpc::StatusCode::NOT_FOUND) << "Commit";
  }
  {
    payload::manager::v1::GetCommittedRequest req;
    missing(req);
    req.set_consumer_group("g");
    payload::manager::v1::GetCommittedResponse resp;
    ::grpc::ServerContext                      grpc_ctx;
    EXPECT_EQ(server.GetCommitted(&grpc_ctx, &req, &resp).error_code(), ::grpc::StatusCode::NOT_FOUND) << "GetCommitted";
  }
  {
    payload::manager::v1::GetRangeRequest req;
    missing(req);
    req.set_start_offset(0);
    req.set_end_offset(10);
    payload::manager::v1::GetRangeResponse resp;
    ::grpc::ServerContext                  grpc_ctx;
    EXPECT_EQ(server.GetRange(&grpc_ctx, &req, &resp).error_code(), ::grpc::StatusCode::NOT_FOUND) << "GetRange";
  }
}
