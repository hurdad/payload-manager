// PayloadClient's data path, against real storage tiers over an in-process
// channel.
//
// client_rpc_test drives the RPC wrappers with no storage configured, so it
// never maps a byte: AllocateWritableBuffer, AcquireReadableBuffer, the shm
// and disk mmap helpers, and the object-tier client upload (a heap buffer
// parked in a per-client registry until CommitPayload uploads it and calls
// ImportPayload) were all untested. RAM and disk are local, so the service and
// the client can share them in one process: RAM through a per-run shm prefix,
// disk and the object store through a temporary directory.

#include <arrow/filesystem/localfs.h>
#include <grpcpp/channel.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>

#include "client/cpp/client.h"
#include "internal/core/payload_manager.hpp"
#include "internal/db/memory/memory_repository.hpp"
#include "internal/grpc/admin_server.hpp"
#include "internal/grpc/catalog_server.hpp"
#include "internal/grpc/data_server.hpp"
#include "internal/grpc/stream_server.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/service/admin_service.hpp"
#include "internal/service/catalog_service.hpp"
#include "internal/service/data_service.hpp"
#include "internal/service/service_context.hpp"
#include "internal/service/stream_service.hpp"
#include "internal/storage/disk/disk_arrow_store.hpp"
#include "internal/storage/object/object_arrow_store.hpp"
#include "internal/storage/ram/ram_arrow_store.hpp"
#include "payload/manager/v1.hpp"

namespace payload {
namespace {

namespace fs = std::filesystem;
namespace v1 = payload::manager::v1;
using payload::manager::client::PayloadClient;

class ClientDataPathTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char tmpl[] = "/tmp/pm-client-data-XXXXXX";
    ASSERT_NE(mkdtemp(tmpl), nullptr);
    root_       = tmpl;
    shm_prefix_ = "pmct" + std::to_string(getpid());
    fs::create_directories(root_ / "disk");
    fs::create_directories(root_ / "object");

    storage::StorageFactory::TierMap tiers;
    tiers[v1::TIER_RAM]      = std::make_shared<storage::RamArrowStore>(shm_prefix_);
    tiers[v1::TIER_DISK_HOT] = std::make_shared<storage::DiskArrowStore>(root_ / "disk");
    tiers[v1::TIER_OBJECT] = std::make_shared<storage::ObjectArrowStore>(std::make_shared<arrow::fs::LocalFileSystem>(), (root_ / "object").string(),
                                                                         false, ObjectStoreOptions());

    lease_mgr_ = std::make_shared<lease::LeaseManager>();
    repo_      = std::make_shared<payload::db::memory::MemoryRepository>();
    manager_   = std::make_shared<core::PayloadManager>(std::move(tiers), lease_mgr_, repo_);

    service::ServiceContext ctx;
    ctx.manager    = manager_;
    ctx.repository = repo_;
    ctx.lease_mgr  = lease_mgr_;
    catalog_       = std::make_shared<service::CatalogService>(ctx);
    data_          = std::make_shared<service::DataService>(ctx);
    admin_         = std::make_shared<service::AdminService>(ctx);
    stream_        = std::make_shared<service::StreamService>(ctx);
    catalog_srv_   = std::make_unique<payload::grpc::CatalogServer>(catalog_);
    data_srv_      = std::make_unique<payload::grpc::DataServer>(data_);
    admin_srv_     = std::make_unique<payload::grpc::AdminServer>(admin_);
    stream_srv_    = std::make_unique<payload::grpc::StreamServer>(stream_);

    ::grpc::ServerBuilder builder;
    builder.RegisterService(catalog_srv_.get());
    builder.RegisterService(data_srv_.get());
    builder.RegisterService(admin_srv_.get());
    builder.RegisterService(stream_srv_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
  }

  void TearDown() override {
    if (server_) {
      server_->Shutdown();
      server_->Wait();
    }
    std::error_code ec;
    fs::remove_all(root_, ec);
  }

  virtual storage::ObjectArrowStore::Options ObjectStoreOptions() const {
    return {};
  }

  std::shared_ptr<::grpc::Channel> Channel() {
    return server_->InProcessChannel(::grpc::ChannelArguments());
  }

  PayloadClient Client() {
    return PayloadClient(Channel());
  }
  PayloadClient ObjectClient() {
    return PayloadClient(Channel(), std::make_shared<arrow::fs::LocalFileSystem>());
  }

  static void Fill(const std::shared_ptr<arrow::MutableBuffer>& buffer, uint8_t seed) {
    for (int64_t i = 0; i < buffer->size(); ++i) buffer->mutable_data()[i] = static_cast<uint8_t>(seed + i);
  }
  static bool Matches(const std::shared_ptr<arrow::Buffer>& buffer, uint8_t seed, int64_t size) {
    if (buffer->size() != size) return false;
    for (int64_t i = 0; i < size; ++i) {
      if (buffer->data()[i] != static_cast<uint8_t>(seed + i)) return false;
    }
    return true;
  }
  fs::path ObjectFile(const v1::PayloadID& id) const {
    return root_ / "object" / (payload::util::ToString(payload::util::FromProto(id)) + ".bin");
  }

  fs::path                                               root_;
  std::string                                            shm_prefix_;
  std::shared_ptr<lease::LeaseManager>                   lease_mgr_;
  std::shared_ptr<payload::db::memory::MemoryRepository> repo_;
  std::shared_ptr<core::PayloadManager>                  manager_;
  std::shared_ptr<service::CatalogService>               catalog_;
  std::shared_ptr<service::DataService>                  data_;
  std::shared_ptr<service::AdminService>                 admin_;
  std::shared_ptr<service::StreamService>                stream_;
  std::unique_ptr<payload::grpc::CatalogServer>          catalog_srv_;
  std::unique_ptr<payload::grpc::DataServer>             data_srv_;
  std::unique_ptr<payload::grpc::AdminServer>            admin_srv_;
  std::unique_ptr<payload::grpc::StreamServer>           stream_srv_;
  std::unique_ptr<::grpc::Server>                        server_;
};

// ---------------------------------------------------------------------------
// RAM and disk: the client maps what the service allocated
// ---------------------------------------------------------------------------

TEST_F(ClientDataPathTest, RamPayloadRoundTripsThroughSharedMemory) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(4096 + 17, v1::TIER_RAM); // not page-aligned on purpose
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  ASSERT_TRUE(w->descriptor.has_ram());
  ASSERT_EQ(w->buffer->size(), 4096 + 17);
  Fill(w->buffer, 7);
  ASSERT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());

  auto r = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_RAM);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_TRUE(Matches(r->buffer, 7, 4096 + 17));
  // The expiry the service reported comes through; it used to be dropped.
  EXPECT_GT(r->lease_expires_at.seconds(), std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) - 5);
  EXPECT_TRUE(client.Release(r->lease_id).ok());

  auto resolved = client.Resolve(w->descriptor.payload_id());
  ASSERT_TRUE(resolved.ok());
  EXPECT_EQ(resolved->payload_descriptor().state(), v1::PAYLOAD_STATE_ACTIVE);
}

TEST_F(ClientDataPathTest, DiskPayloadRoundTripsThroughAFileMapping) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(1000, v1::TIER_DISK_HOT);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  ASSERT_TRUE(w->descriptor.has_disk());
  // Not just readable by the same client: before the path was absolute, the
  // client wrote to and read from a stray file in its own working directory,
  // and the service's file stayed all zeros.
  const fs::path file = w->descriptor.disk().path();
  EXPECT_EQ(file.parent_path(), root_ / "disk");
  EXPECT_FALSE(fs::exists(fs::current_path() / file.filename()));
  Fill(w->buffer, 42);
  ASSERT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());
  EXPECT_TRUE(Matches(storage::DiskArrowStore(root_ / "disk").Read(w->descriptor.payload_id()), 42, 1000));

  auto r = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_DISK_HOT);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_TRUE(Matches(r->buffer, 42, 1000));
  EXPECT_TRUE(client.Release(r->lease_id).ok());
}

TEST_F(ClientDataPathTest, ASpilledPayloadIsReadableWhereItIs) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(1000, v1::TIER_RAM);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  Fill(w->buffer, 7);
  const auto id = w->descriptor.payload_id();
  ASSERT_TRUE(client.CommitPayload(id).ok());
  v1::SpillRequest spill;
  *spill.add_ids() = id;
  ASSERT_TRUE(client.Spill(spill).ok());

  auto r = client.AcquireReadableBuffer(id, v1::TIER_DISK_HOT);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_EQ(r->descriptor.tier(), v1::TIER_DISK_HOT);
  EXPECT_TRUE(Matches(r->buffer, 7, 1000));
  EXPECT_TRUE(client.Release(r->lease_id).ok());
}

TEST_F(ClientDataPathTest, ADiskFileThatCannotBeOpenedHoldsNoLease) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(100, v1::TIER_DISK_HOT);
  ASSERT_TRUE(w.ok());
  const auto id = w->descriptor.payload_id();
  ASSERT_TRUE(client.CommitPayload(id).ok());
  fs::remove(w->descriptor.disk().path()); // as if the disk root were not mounted here

  auto r = client.AcquireReadableBuffer(id, v1::TIER_DISK_HOT);
  ASSERT_FALSE(r.ok());
  EXPECT_TRUE(r.status().IsIOError()) << r.status().ToString();
  EXPECT_FALSE(lease_mgr_->HasActiveLeases(id));
}

TEST_F(ClientDataPathTest, ZeroLengthPayloadMapsToAnEmptyBuffer) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(0, v1::TIER_RAM);
  if (!w.ok()) GTEST_SKIP() << "service refuses zero-length payloads: " << w.status().ToString();
  EXPECT_EQ(w->buffer->size(), 0);
}

TEST_F(ClientDataPathTest, AMissingSegmentIsAnIoErrorNotACrash) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(64, v1::TIER_RAM);
  ASSERT_TRUE(w.ok());
  ASSERT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());

  // Remove the segment behind the service's back: the mapping must fail
  // cleanly, and the lease the service granted must not be leaked.
  ASSERT_EQ(shm_unlink(w->descriptor.ram().shm_name().c_str()), 0);
  auto r = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_RAM);
  ASSERT_FALSE(r.ok());
  EXPECT_TRUE(r.status().IsIOError()) << r.status().ToString();
  EXPECT_NE(r.status().message().find("shm_open"), std::string::npos);
}

TEST_F(ClientDataPathTest, LeasingBelowTheRequestedTierIsRefusedUnderBestEffort) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(64, v1::TIER_DISK_HOT);
  ASSERT_TRUE(w.ok());
  ASSERT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());

  auto refused = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_RAM, v1::PROMOTION_POLICY_BEST_EFFORT);
  EXPECT_FALSE(refused.ok());

  auto promoted = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_RAM, v1::PROMOTION_POLICY_BLOCKING);
  ASSERT_TRUE(promoted.ok()) << promoted.status().ToString();
  EXPECT_TRUE(promoted->descriptor.has_ram());
  EXPECT_TRUE(client.Release(promoted->lease_id).ok());
}

// ---------------------------------------------------------------------------
// Object tier: the client uploads, then imports
// ---------------------------------------------------------------------------

TEST_F(ClientDataPathTest, ObjectPayloadIsUploadedOnCommitThroughTheInjectedFilesystem) {
  auto client = ObjectClient();
  auto w      = client.AllocateWritableBuffer(256, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  EXPECT_FALSE(w->descriptor.has_ram());
  EXPECT_FALSE(w->descriptor.has_disk());
  Fill(w->buffer, 3);
  const auto id = w->descriptor.payload_id();

  EXPECT_FALSE(fs::exists(ObjectFile(id))) << "nothing is uploaded before commit";
  ASSERT_TRUE(client.CommitPayload(id).ok());

  ASSERT_TRUE(fs::exists(ObjectFile(id)));
  EXPECT_EQ(fs::file_size(ObjectFile(id)), 256u);
  auto resolved = client.Resolve(id);
  ASSERT_TRUE(resolved.ok());
  EXPECT_EQ(resolved->payload_descriptor().state(), v1::PAYLOAD_STATE_DURABLE);
}

TEST_F(ClientDataPathTest, ObjectUploadWithoutAnInjectedFilesystemResolvesItFromTheUri) {
  auto client = Client(); // no object_fs: the client derives one from the upload URI
  auto w      = client.AllocateWritableBuffer(32, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  Fill(w->buffer, 9);
  const auto committed = client.CommitPayload(w->descriptor.payload_id());
  ASSERT_TRUE(committed.ok()) << committed.ToString();
  EXPECT_EQ(fs::file_size(ObjectFile(w->descriptor.payload_id())), 32u);
}

TEST_F(ClientDataPathTest, AFailedImportRemovesTheUploadedObject) {
  auto client = ObjectClient();
  auto w      = client.AllocateWritableBuffer(64, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok());
  const auto id = w->descriptor.payload_id();

  // Delete the payload between allocate and commit: the upload succeeds, the
  // import is refused, and the client must not leave the bytes orphaned.
  v1::DeleteRequest del;
  *del.mutable_id() = id;
  del.set_force(true);
  ASSERT_TRUE(client.Delete(del).ok());

  auto status = client.CommitPayload(id);
  EXPECT_FALSE(status.ok());
  EXPECT_FALSE(fs::exists(ObjectFile(id))) << "the uploaded object was left behind";
}

TEST_F(ClientDataPathTest, AFailedImportCleansUpWithoutAnInjectedFilesystemToo) {
  auto client = Client();
  auto w      = client.AllocateWritableBuffer(64, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok());
  const auto        id = w->descriptor.payload_id();
  v1::DeleteRequest del;
  *del.mutable_id() = id;
  del.set_force(true);
  ASSERT_TRUE(client.Delete(del).ok());

  EXPECT_FALSE(client.CommitPayload(id).ok());
  EXPECT_FALSE(fs::exists(ObjectFile(id))) << "the uploaded object was left behind";
}

TEST_F(ClientDataPathTest, MovingAClientCarriesItsPendingUploads) {
  auto original = ObjectClient();
  auto w        = original.AllocateWritableBuffer(16, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok());
  Fill(w->buffer, 1);
  const auto id = w->descriptor.payload_id();

  PayloadClient moved(std::move(original));
  ASSERT_TRUE(moved.CommitPayload(id).ok());
  EXPECT_TRUE(fs::exists(ObjectFile(id))) << "the pending upload did not follow the move";
}

TEST_F(ClientDataPathTest, MoveAssignmentCarriesPendingUploadsAndDropsTheTargets) {
  auto source = ObjectClient();
  auto target = ObjectClient();

  auto kept    = source.AllocateWritableBuffer(16, v1::TIER_OBJECT);
  auto dropped = target.AllocateWritableBuffer(16, v1::TIER_OBJECT);
  ASSERT_TRUE(kept.ok());
  ASSERT_TRUE(dropped.ok());

  target = std::move(source);

  ASSERT_TRUE(target.CommitPayload(kept->descriptor.payload_id()).ok());
  EXPECT_TRUE(fs::exists(ObjectFile(kept->descriptor.payload_id())));

  // The overwritten client's own pending upload is gone, so its commit is
  // an ordinary CommitPayload RPC and no object is written for it.
  (void)target.CommitPayload(dropped->descriptor.payload_id());
  EXPECT_FALSE(fs::exists(ObjectFile(dropped->descriptor.payload_id())));
}

TEST_F(ClientDataPathTest, DeletingAnUncommittedObjectPayloadReleasesItsStagedBuffer) {
  auto client = ObjectClient();
  auto w      = client.AllocateWritableBuffer(1 << 20, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok());
  const auto                          id = w->descriptor.payload_id();
  std::weak_ptr<arrow::MutableBuffer> staged(w->buffer);
  w->buffer.reset();
  ASSERT_FALSE(staged.expired()) << "the client stages the buffer until commit";

  v1::DeleteRequest del;
  *del.mutable_id() = id;
  ASSERT_TRUE(client.Delete(del).ok());
  EXPECT_TRUE(staged.expired()) << "held until the client is destroyed";
}

// ---------------------------------------------------------------------------
// Validation and errors
// ---------------------------------------------------------------------------

TEST_F(ClientDataPathTest, MalformedIdsAreRejectedBeforeTheWire) {
  auto          client = Client();
  v1::PayloadID short_id;
  short_id.set_value("abc");
  EXPECT_TRUE(client.CommitPayload(short_id).IsInvalid());
  EXPECT_TRUE(client.Resolve(short_id).status().IsInvalid());
  EXPECT_TRUE(client.AcquireReadableBuffer(short_id).status().IsInvalid());
}

TEST_F(ClientDataPathTest, UnknownLeaseAndStreamCallsReportAnError) {
  auto        client = Client();
  v1::LeaseID lease;
  lease.set_value(std::string(16, '\x01'));
  (void)client.Release(lease); // releasing an unknown lease is idempotent server-side; must not crash

  v1::AppendRequest append;
  append.mutable_stream()->set_namespace_("nope");
  append.mutable_stream()->set_name("missing");
  EXPECT_FALSE(client.Append(append).ok());

  v1::CommitRequest commit;
  commit.mutable_stream()->set_namespace_("nope");
  commit.mutable_stream()->set_name("missing");
  commit.set_consumer_group("g");
  EXPECT_FALSE(client.Commit(commit).ok());

  v1::PromoteRequest promote;
  promote.mutable_id()->set_value(std::string(16, '\x02'));
  promote.set_target_tier(v1::TIER_RAM);
  EXPECT_TRUE(client.Promote(promote).status().IsKeyError());
}

TEST_F(ClientDataPathTest, UnregisteredServiceIsNotImplemented) {
  // The ring service is not registered on this server.
  auto client = Client();
  auto ring   = client.MapRing("absent");
  ASSERT_FALSE(ring.ok());
  EXPECT_TRUE(ring.status().IsNotImplemented()) << ring.status().ToString();
}

TEST_F(ClientDataPathTest, ADeadEndpointIsAnIoErrorWithinTheDeadline) {
  PayloadClient client(::grpc::CreateChannel("unix:///nonexistent/pm.sock", ::grpc::InsecureChannelCredentials()), std::chrono::milliseconds(200));
  auto          id = PayloadClient::PayloadIdFromUuid("00000000-0000-0000-0000-000000000001");
  ASSERT_TRUE(id.ok());
  auto r = client.Resolve(*id);
  ASSERT_FALSE(r.ok());
  EXPECT_TRUE(r.status().IsIOError()) << r.status().ToString();
}

// ---------------------------------------------------------------------------
// Failures between the client and the service
// ---------------------------------------------------------------------------

// A catalog service that is told how to fail, in front of the real one.
class FaultyCatalog final : public v1::PayloadCatalogService::Service {
 public:
  explicit FaultyCatalog(payload::grpc::CatalogServer* real) : real_(real) {
  }
  ::grpc::Status AllocatePayload(::grpc::ServerContext* ctx, const v1::AllocatePayloadRequest* req, v1::AllocatePayloadResponse* resp) override {
    auto status = real_->AllocatePayload(ctx, req, resp);
    if (!disk_path.empty()) resp->mutable_payload_descriptor()->mutable_disk()->set_path(disk_path);
    if (strip_location) resp->mutable_payload_descriptor()->clear_location();
    return status;
  }
  ::grpc::Status ImportPayload(::grpc::ServerContext* ctx, const v1::ImportPayloadRequest* req, v1::ImportPayloadResponse* resp) override {
    if (run_import) {
      auto status = real_->ImportPayload(ctx, req, resp);
      if (!status.ok()) return status;
    }
    return import_reply;
  }
  ::grpc::Status Delete(::grpc::ServerContext* ctx, const v1::DeleteRequest* req, google::protobuf::Empty* resp) override {
    return real_->Delete(ctx, req, resp);
  }

  bool           run_import = true;
  ::grpc::Status import_reply;
  std::string    disk_path;
  bool           strip_location = false;

 private:
  payload::grpc::CatalogServer* real_;
};

class FaultyData final : public v1::PayloadDataService::Service {
 public:
  explicit FaultyData(payload::grpc::DataServer* real) : real_(real) {
  }
  ::grpc::Status ResolveSnapshot(::grpc::ServerContext* ctx, const v1::ResolveSnapshotRequest* req, v1::ResolveSnapshotResponse* resp) override {
    return down ? ::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "down") : real_->ResolveSnapshot(ctx, req, resp);
  }
  // Grants a real lease, then hands the client a descriptor it cannot open.
  ::grpc::Status AcquireReadLease(::grpc::ServerContext* ctx, const v1::AcquireReadLeaseRequest* req, v1::AcquireReadLeaseResponse* resp) override {
    auto status = real_->AcquireReadLease(ctx, req, resp);
    if (strip_location) resp->mutable_payload_descriptor()->clear_location();
    if (ram_length && resp->payload_descriptor().has_ram()) resp->mutable_payload_descriptor()->mutable_ram()->set_length_bytes(*ram_length);
    return status;
  }
  ::grpc::Status ReleaseLease(::grpc::ServerContext* ctx, const v1::ReleaseLeaseRequest* req, google::protobuf::Empty* resp) override {
    return real_->ReleaseLease(ctx, req, resp);
  }
  bool                    down           = false;
  bool                    strip_location = false;
  std::optional<uint64_t> ram_length;

 private:
  payload::grpc::DataServer* real_;
};

class ClientFaultTest : public ClientDataPathTest {
 protected:
  void SetUp() override {
    ClientDataPathTest::SetUp();
    faulty_catalog_ = std::make_unique<FaultyCatalog>(catalog_srv_.get());
    faulty_data_    = std::make_unique<FaultyData>(data_srv_.get());
    ::grpc::ServerBuilder builder;
    builder.RegisterService(faulty_catalog_.get());
    builder.RegisterService(faulty_data_.get());
    faulty_server_ = builder.BuildAndStart();
    ASSERT_NE(faulty_server_, nullptr);
  }
  void TearDown() override {
    if (faulty_server_) {
      faulty_server_->Shutdown();
      faulty_server_->Wait();
    }
    ClientDataPathTest::TearDown();
  }
  PayloadClient FaultyClient() {
    return PayloadClient(faulty_server_->InProcessChannel(::grpc::ChannelArguments()), std::make_shared<arrow::fs::LocalFileSystem>());
  }
  v1::PayloadID AllocateObject(PayloadClient& client) {
    auto w = client.AllocateWritableBuffer(64, v1::TIER_OBJECT);
    EXPECT_TRUE(w.ok()) << w.status().ToString();
    Fill(w->buffer, 5);
    return w->descriptor.payload_id();
  }
  v1::PayloadState StateOf(const v1::PayloadID& id) {
    return manager_->ResolveSnapshot(id).state();
  }
  // Payloads the service knows of, in any state.
  int PayloadCount() {
    auto listed = Client().ListPayloads(v1::ListPayloadsRequest());
    EXPECT_TRUE(listed.ok()) << listed.status().ToString();
    return listed.ok() ? listed->payloads_size() : -1;
  }
  // A committed RAM payload, made through the real services.
  v1::PayloadID CommittedRamPayload() {
    auto client = Client();
    auto w      = client.AllocateWritableBuffer(256, v1::TIER_RAM);
    EXPECT_TRUE(w.ok()) << w.status().ToString();
    EXPECT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());
    return w->descriptor.payload_id();
  }
  static int OpenFds() {
    int n = 0;
    for ([[maybe_unused]] const auto& entry : fs::directory_iterator("/proc/self/fd")) ++n;
    return n;
  }

  std::unique_ptr<FaultyCatalog>  faulty_catalog_;
  std::unique_ptr<FaultyData>     faulty_data_;
  std::unique_ptr<::grpc::Server> faulty_server_;
};

TEST_F(ClientFaultTest, AnImportWhoseReplyWasLostIsASuccess) {
  auto client = FaultyClient();
  for (const auto code : {::grpc::StatusCode::UNAVAILABLE, ::grpc::StatusCode::DEADLINE_EXCEEDED, ::grpc::StatusCode::FAILED_PRECONDITION}) {
    const auto id                 = AllocateObject(client);
    faulty_catalog_->import_reply = ::grpc::Status(code, "lost");
    const auto committed          = client.CommitPayload(id);
    EXPECT_TRUE(committed.ok()) << committed.ToString();
    EXPECT_EQ(StateOf(id), v1::PAYLOAD_STATE_DURABLE);
    EXPECT_TRUE(fs::exists(ObjectFile(id))) << "a durable payload lost its bytes, code " << code;
  }
}

TEST_F(ClientFaultTest, TheObjectIsKeptWhileTheOutcomeIsUnknown) {
  auto       client             = FaultyClient();
  const auto id                 = AllocateObject(client);
  faulty_catalog_->import_reply = ::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "lost");
  faulty_data_->down            = true;
  EXPECT_FALSE(client.CommitPayload(id).ok());
  EXPECT_EQ(StateOf(id), v1::PAYLOAD_STATE_DURABLE);
  EXPECT_TRUE(fs::exists(ObjectFile(id))) << "a durable payload lost its bytes";

  // Deleting the payload, as a caller does after a failed commit, removes both.
  v1::DeleteRequest del;
  *del.mutable_id() = id;
  ASSERT_TRUE(client.Delete(del).ok());
  EXPECT_FALSE(fs::exists(ObjectFile(id)));
}

TEST_F(ClientFaultTest, AnImportThatMayStillRunKeepsTheObject) {
  auto       client             = FaultyClient();
  const auto id                 = AllocateObject(client);
  faulty_catalog_->run_import   = false;
  faulty_catalog_->import_reply = ::grpc::Status(::grpc::StatusCode::DEADLINE_EXCEEDED, "slow");
  EXPECT_FALSE(client.CommitPayload(id).ok());
  EXPECT_EQ(StateOf(id), v1::PAYLOAD_STATE_ALLOCATED);
  EXPECT_TRUE(fs::exists(ObjectFile(id)));

  // The slow call now arrives, and finds the bytes.
  catalog_->Import([&] {
    v1::ImportPayloadRequest req;
    *req.mutable_id() = id;
    req.set_size_bytes(64);
    return req;
  }());
  EXPECT_EQ(StateOf(id), v1::PAYLOAD_STATE_DURABLE);
}

TEST_F(ClientFaultTest, ARefusedImportRemovesTheObject) {
  auto client                 = FaultyClient();
  faulty_catalog_->run_import = false;
  for (const auto code : {::grpc::StatusCode::PERMISSION_DENIED, ::grpc::StatusCode::FAILED_PRECONDITION}) {
    const auto id                 = AllocateObject(client);
    faulty_catalog_->import_reply = ::grpc::Status(code, "no");
    EXPECT_FALSE(client.CommitPayload(id).ok());
    EXPECT_FALSE(fs::exists(ObjectFile(id))) << "orphaned, code " << code;
  }
}

TEST_F(ClientFaultTest, ADiskFileMissingOnTheClientIsAnErrorNotANewFile) {
  // The service's disk root is not mounted here, or mounted elsewhere.
  faulty_catalog_->disk_path = (root_ / "not-the-service's.bin").string();
  auto client                = FaultyClient();
  auto w                     = client.AllocateWritableBuffer(64, v1::TIER_DISK_HOT);
  ASSERT_FALSE(w.ok());
  EXPECT_TRUE(w.status().IsIOError()) << w.status().ToString();
  EXPECT_FALSE(fs::exists(faulty_catalog_->disk_path));
}

// The caller gets an error and no id, so only the client can delete what the
// service allocated. Left there it stays ALLOCATED and holds its space, and a
// producer that retries fills the tier.
TEST_F(ClientFaultTest, APayloadWhoseBufferCannotBeOpenedIsDeletedAgain) {
  faulty_catalog_->disk_path = (root_ / "not-the-service's.bin").string();
  auto client                = FaultyClient();
  for (int i = 0; i < 3; ++i) {
    auto w = client.AllocateWritableBuffer(64, v1::TIER_DISK_HOT);
    ASSERT_FALSE(w.ok());
    EXPECT_TRUE(w.status().IsIOError()) << "the error is the open's, not the cleanup's: " << w.status().ToString();
  }
  EXPECT_EQ(PayloadCount(), 0);
}

TEST_F(ClientFaultTest, AnAllocationWithNoLocationIsDeletedAgain) {
  faulty_catalog_->strip_location = true;
  auto client                     = FaultyClient();
  auto w                          = client.AllocateWritableBuffer(64, v1::TIER_RAM);
  ASSERT_FALSE(w.ok());
  EXPECT_TRUE(w.status().IsInvalid()) << w.status().ToString();
  EXPECT_EQ(PayloadCount(), 0);
}

// The lease is granted before the descriptor is looked at, and the caller
// never learns its id: a descriptor without a location leaked it.
TEST_F(ClientFaultTest, ALeaseOnADescriptorWithNoLocationIsReleased) {
  const auto id                = CommittedRamPayload();
  faulty_data_->strip_location = true;
  auto client                  = FaultyClient();
  auto r                       = client.AcquireReadableBuffer(id, v1::TIER_RAM);
  ASSERT_FALSE(r.ok());
  EXPECT_TRUE(r.status().IsInvalid()) << r.status().ToString();
  EXPECT_FALSE(lease_mgr_->HasActiveLeases(id));
}

// The mmap helpers own the descriptor they are given. An empty payload maps
// nothing and a failed mmap returns the error: both left it open.
TEST_F(ClientFaultTest, AnEmptyOrUnmappableSegmentLeaksNoDescriptor) {
  const auto id     = CommittedRamPayload();
  auto       client = FaultyClient();
  const int  rounds = 64;

  faulty_data_->ram_length = 0;
  {
    auto warm = client.AcquireReadableBuffer(id, v1::TIER_RAM); // gRPC opens its own descriptors on first use
    ASSERT_TRUE(warm.ok()) << warm.status().ToString();
    EXPECT_EQ(warm->buffer->size(), 0);
    EXPECT_TRUE(client.Release(warm->lease_id).ok());
  }
  int before = OpenFds();
  for (int i = 0; i < rounds; ++i) {
    auto r = client.AcquireReadableBuffer(id, v1::TIER_RAM);
    ASSERT_TRUE(r.ok()) << r.status().ToString();
    EXPECT_TRUE(client.Release(r->lease_id).ok());
  }
  EXPECT_LT(OpenFds() - before, rounds) << "one descriptor leaked per empty read";

  faulty_data_->ram_length = uint64_t{1} << 60; // more than any address space maps
  before                   = OpenFds();
  for (int i = 0; i < rounds; ++i) {
    auto r = client.AcquireReadableBuffer(id, v1::TIER_RAM);
    ASSERT_FALSE(r.ok());
    EXPECT_TRUE(r.status().IsIOError()) << r.status().ToString();
  }
  EXPECT_LT(OpenFds() - before, rounds) << "one descriptor leaked per failed mmap";
  EXPECT_FALSE(lease_mgr_->HasActiveLeases(id));
}

} // namespace
} // namespace payload

namespace payload {
namespace {

// storage.object.compression set: the server compresses the objects it writes,
// names the codec in the extension, and the client decompresses on read.
class ClientDataPathZstdTest : public ClientDataPathTest {
 protected:
  storage::ObjectArrowStore::Options ObjectStoreOptions() const override {
    storage::ObjectArrowStore::Options o;
    o.codec = arrow::Compression::ZSTD;
    o.level = 3;
    return o;
  }
};

TEST_F(ClientDataPathZstdTest, ASpilledObjectIsStoredCompressedAndReadsBackAsThePayload) {
  constexpr int64_t kSize  = 1 << 16;
  auto              client = Client();
  // RAM, which the in-process client and server genuinely share (a disk
  // descriptor's path is relative to the client's own disk root).
  auto w = client.AllocateWritableBuffer(kSize, v1::TIER_RAM);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  Fill(w->buffer, 5);
  const auto id = w->descriptor.payload_id();
  ASSERT_TRUE(client.CommitPayload(id).ok());

  manager_->ExecuteSpill(id, v1::TIER_OBJECT, false);
  const fs::path zst = ObjectFile(id).string() + ".zst";
  ASSERT_TRUE(fs::exists(zst));
  EXPECT_FALSE(fs::exists(ObjectFile(id)));
  EXPECT_LT(fs::file_size(zst), static_cast<uintmax_t>(kSize) / 4) << "a repeating pattern should compress well";

  auto r = client.AcquireReadableBuffer(id, v1::TIER_OBJECT);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_EQ(r->descriptor.tier(), v1::TIER_OBJECT);
  EXPECT_EQ(r->descriptor.disk().path(), zst.string()) << "the descriptor carries the object's full path, codec included";
  EXPECT_EQ(r->descriptor.disk().length_bytes(), static_cast<uint64_t>(kSize)) << "the payload's size, not the object's";
  ASSERT_EQ(r->buffer->size(), kSize);
  for (int64_t i = 0; i < kSize; ++i) {
    ASSERT_EQ(r->buffer->data()[i], static_cast<uint8_t>(5 + i)) << "first difference at byte " << i;
  }
  EXPECT_TRUE(client.Release(r->lease_id).ok());
}

TEST_F(ClientDataPathZstdTest, ClientUploadsStayUncompressed) {
  auto client = ObjectClient();
  auto w      = client.AllocateWritableBuffer(256, v1::TIER_OBJECT);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  Fill(w->buffer, 7);
  ASSERT_TRUE(client.CommitPayload(w->descriptor.payload_id()).ok());
  EXPECT_EQ(fs::file_size(ObjectFile(w->descriptor.payload_id())), 256u);

  auto r = client.AcquireReadableBuffer(w->descriptor.payload_id(), v1::TIER_OBJECT);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_TRUE(Matches(r->buffer, 7, 256));
  EXPECT_TRUE(client.Release(r->lease_id).ok());
}

} // namespace
} // namespace payload
