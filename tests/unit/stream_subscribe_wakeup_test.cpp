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

  std::atomic<bool> ended{false};
  std::thread       subscriber([&] {
    ::grpc::ClientContext ctx;
    SubscribeRequest      req;
    *req.mutable_stream() = create.stream();
    req.set_from_beginning(true);
    auto              reader = stub->Subscribe(&ctx, req);
    SubscribeResponse resp;
    while (reader->Read(&resp)) {
    }
    (void)reader->Finish();
    ended = true;
  });
  std::this_thread::sleep_for(300ms); // let it reach the wait

  const auto started = std::chrono::steady_clock::now();
  server.Stop();
  const auto took = std::chrono::steady_clock::now() - started;
  subscriber.join();
  EXPECT_TRUE(ended);
  // Ends at BeginShutdown, well before the shutdown deadline. It used to hang.
  EXPECT_LT(took, payload::runtime::Server::kShutdownDeadline);
  std::filesystem::remove(socket);
}

} // namespace
