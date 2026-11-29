// Subscribers wait for appends instead of polling, and a server stop ends
// their streams.

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "internal/db/memory/memory_repository.hpp"
#include "internal/grpc/stream_server.hpp"
#include "internal/runtime/server.hpp"
#include "internal/service/stream_service.hpp"
#include "payload/manager/services/v1/payload_stream_service.grpc.pb.h"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

AppendRequest OneEntry(const StreamID& stream) {
  AppendRequest req;
  *req.mutable_stream()                  = stream;
  *req.add_items()->mutable_payload_id() = payload::util::ToProto(payload::util::GenerateUUID());
  return req;
}

TEST(StreamSubscribe, AnAppendWakesAWaitingSubscriber) {
  payload::service::StreamService streams(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("wake");
  streams.CreateStream(create);

  const auto  seen    = streams.AppendSequence(create.stream());
  const auto  started = std::chrono::steady_clock::now();
  std::thread appender([&] {
    std::this_thread::sleep_for(50ms);
    streams.Append(OneEntry(create.stream()));
  });
  const auto  now = streams.WaitForAppend(create.stream(), seen, 10s);
  appender.join();
  EXPECT_NE(now, seen);
  EXPECT_LT(std::chrono::steady_clock::now() - started, 5s);

  // An append to another stream does not wake it.
  CreateStreamRequest other;
  other.mutable_stream()->set_name("other");
  streams.CreateStream(other);
  streams.Append(OneEntry(other.stream()));
  EXPECT_EQ(streams.WaitForAppend(create.stream(), now, 20ms), now);
}

TEST(StreamSubscribe, StoppingTheServerEndsAnOpenSubscribe) {
  auto streams = std::make_shared<payload::service::StreamService>(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest create;
  create.mutable_stream()->set_name("held");
  streams->CreateStream(create);

  const auto socket = std::filesystem::temp_directory_path() / ("subscribe-stop-" + payload::util::ToString(payload::util::GenerateUUID()) + ".sock");
  const auto addr   = "unix:" + socket.string();
  std::vector<std::unique_ptr<::grpc::Service>> services;
  services.push_back(std::make_unique<payload::grpc::StreamServer>(streams));
  payload::runtime::Server server({addr}, ::grpc::InsecureServerCredentials(), std::move(services));
  server.Start();

  auto channel = ::grpc::CreateChannel(addr, ::grpc::InsecureChannelCredentials());
  auto stub    = payload::manager::v1::PayloadStreamService::NewStub(channel);

  std::atomic<bool>               ended{false};
  std::atomic<::grpc::StatusCode> code{::grpc::StatusCode::OK};
  std::thread                     subscriber([&] {
    ::grpc::ClientContext ctx;
    SubscribeRequest      req;
    *req.mutable_stream() = create.stream();
    req.set_from_beginning(true);
    auto              reader = stub->Subscribe(&ctx, req);
    SubscribeResponse resp;
    while (reader->Read(&resp)) {
    }
    code  = reader->Finish().error_code();
    ended = true;
  });
  std::this_thread::sleep_for(300ms); // let it reach the wait

  const auto started = std::chrono::steady_clock::now();
  server.Stop();
  const auto took = std::chrono::steady_clock::now() - started;
  subscriber.join();
  EXPECT_TRUE(ended);
  // UNAVAILABLE, so a client retries; OK read as "the stream is finished".
  EXPECT_EQ(code.load(), ::grpc::StatusCode::UNAVAILABLE);
  // Ends at BeginShutdown, well before the shutdown deadline. It used to hang.
  EXPECT_LT(took, payload::runtime::Server::kShutdownDeadline);
  std::filesystem::remove(socket);
}

TEST(StreamSubscribe, AServerWithAThreadCapRefusesSubscribersPastIt) {
  auto streams = std::make_shared<payload::service::StreamService>(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest create;
  create.mutable_stream()->set_name("capped");
  streams->CreateStream(create);

  const auto socket = std::filesystem::temp_directory_path() / ("subscribe-cap-" + payload::util::ToString(payload::util::GenerateUUID()) + ".sock");
  const auto addr   = "unix:" + socket.string();
  std::vector<std::unique_ptr<::grpc::Service>> services;
  services.push_back(std::make_unique<payload::grpc::StreamServer>(streams));
  payload::runtime::Server server({addr}, ::grpc::InsecureServerCredentials(), std::move(services), /*max_threads=*/8);
  server.Start();

  auto channel = ::grpc::CreateChannel(addr, ::grpc::InsecureChannelCredentials());
  auto stub    = payload::manager::v1::PayloadStreamService::NewStub(channel);

  // Every accepted subscriber holds a server thread until it is cancelled, so
  // with a cap of 8 most of these 32 must be refused, not each given a thread.
  constexpr int                                       kSubscribers = 32;
  std::vector<std::unique_ptr<::grpc::ClientContext>> contexts;
  std::vector<std::thread>                            subscribers;
  std::atomic<int>                                    refused{0};
  for (int i = 0; i < kSubscribers; ++i) contexts.push_back(std::make_unique<::grpc::ClientContext>());
  for (int i = 0; i < kSubscribers; ++i) {
    subscribers.emplace_back([&, i] {
      SubscribeRequest req;
      *req.mutable_stream() = create.stream();
      req.set_from_latest(true);
      auto              reader = stub->Subscribe(contexts[i].get(), req);
      SubscribeResponse resp;
      while (reader->Read(&resp)) {
      }
      if (reader->Finish().error_code() == ::grpc::StatusCode::RESOURCE_EXHAUSTED) ++refused;
    });
  }
  std::this_thread::sleep_for(1s); // let every call land
  for (auto& ctx : contexts) ctx->TryCancel();
  for (auto& t : subscribers) t.join();
  server.Stop();
  std::filesystem::remove(socket);

  EXPECT_GT(refused.load(), kSubscribers / 2) << "the cap did not bound the threads";
}

// Two server instances on one database, as with several payload-managers on
// one Postgres: modelled by two StreamServices over one repository that says
// it is shared.
class SharedMemoryRepository final : public payload::db::memory::MemoryRepository {
 public:
  bool SharedAcrossProcesses() const override {
    return true;
  }
};

TEST(StreamSubscribe, ASubscriberSeesAnAppendMadeThroughAnotherInstance) {
  auto                repo       = std::make_shared<SharedMemoryRepository>();
  auto                instance_a = std::make_shared<payload::service::StreamService>(ServiceCtx(repo));
  auto                instance_b = std::make_shared<payload::service::StreamService>(ServiceCtx(repo));
  CreateStreamRequest create;
  create.mutable_stream()->set_name("shared");
  instance_a->CreateStream(create);

  const auto socket =
      std::filesystem::temp_directory_path() / ("subscribe-shared-" + payload::util::ToString(payload::util::GenerateUUID()) + ".sock");
  const auto                                    addr = "unix:" + socket.string();
  std::vector<std::unique_ptr<::grpc::Service>> services;
  services.push_back(std::make_unique<payload::grpc::StreamServer>(instance_b, 50ms));
  payload::runtime::Server server({addr}, ::grpc::InsecureServerCredentials(), std::move(services));
  server.Start();
  auto stub = payload::manager::v1::PayloadStreamService::NewStub(::grpc::CreateChannel(addr, ::grpc::InsecureChannelCredentials()));

  ::grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  SubscribeRequest req;
  *req.mutable_stream() = create.stream();
  req.set_from_beginning(true);
  auto reader = stub->Subscribe(&ctx, req);

  std::thread       appender([&] {
    std::this_thread::sleep_for(200ms); // the subscriber is waiting by now
    instance_a->Append(OneEntry(create.stream()));
  });
  SubscribeResponse resp;
  const auto        started = std::chrono::steady_clock::now();
  const bool        got     = reader->Read(&resp);
  appender.join();
  ctx.TryCancel();
  (void)reader->Finish();
  server.Stop();
  std::filesystem::remove(socket);

  ASSERT_TRUE(got) << "an append through the other instance never arrived";
  EXPECT_EQ(resp.entry().offset(), 0u);
  EXPECT_LT(std::chrono::steady_clock::now() - started, 5s);
}

} // namespace
