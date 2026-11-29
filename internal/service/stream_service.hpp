#pragma once

#include <array>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "payload/manager/services/v1/payload_stream_service.pb.h"
#include "payload/manager/v1.hpp"
#include "service_context.hpp"

namespace payload::service {

class StreamService {
 public:
  explicit StreamService(ServiceContext ctx);

  void CreateStream(const payload::manager::v1::CreateStreamRequest& req);
  void DeleteStream(const payload::manager::v1::DeleteStreamRequest& req);

  payload::manager::v1::AppendResponse Append(const payload::manager::v1::AppendRequest& req);

  payload::manager::v1::ReadResponse Read(const payload::manager::v1::ReadRequest& req);

  // Returned by Subscribe: a batch of entries starting at start_offset, plus
  // the next offset the caller should use on the following poll iteration.
  struct SubscribeBatch {
    std::vector<payload::manager::v1::SubscribeResponse> responses;
    uint64_t                                             next_offset{0};
  };

  // The first batch of a Subscribe: resolves the start position. Observed
  // like any RPC, once per Subscribe call.
  SubscribeBatch Subscribe(const payload::manager::v1::SubscribeRequest& req);

  // The batches after it, from req.offset(). Not observed: a subscriber's
  // follow-up reads are part of its one RPC, not requests of their own, and
  // observing them made each idle subscriber a server span and a request
  // count per poll.
  SubscribeBatch PollSubscribe(const payload::manager::v1::SubscribeRequest& req);

  // Appends to `stream` this process has committed. A subscriber reads it
  // before querying, then waits for it to move instead of polling the
  // database; the server is single-instance, so every append passes here.
  uint64_t AppendSequence(const payload::manager::v1::StreamID& stream);

  // Blocks until the stream's append sequence differs from `seen`, `timeout`
  // passes or BeginShutdown is called; returns the sequence at that moment.
  uint64_t WaitForAppend(const payload::manager::v1::StreamID& stream, uint64_t seen, std::chrono::milliseconds timeout);

  // Wakes every waiting subscriber and makes ShuttingDown() true, so their
  // streams end before the server's shutdown deadline.
  void BeginShutdown();
  bool ShuttingDown();

  // True when appends can arrive through another server instance, which
  // NotifyAppend never sees. A caught-up subscriber then re-reads on each
  // wait timeout instead of only when woken.
  bool AppendsMayComeFromElsewhere() const;

  void Commit(const payload::manager::v1::CommitRequest& req);

  payload::manager::v1::GetCommittedResponse GetCommitted(const payload::manager::v1::GetCommittedRequest& req);

  payload::manager::v1::GetRangeResponse GetRange(const payload::manager::v1::GetRangeRequest& req);

 private:
  static constexpr std::size_t kStreamLockShardCount = 64;

  static std::string Key(const payload::manager::v1::StreamID& stream);
  std::size_t        StreamShardIndex(const payload::manager::v1::StreamID& stream) const;

  std::shared_mutex& StreamShard(const payload::manager::v1::StreamID& stream);

  ServiceContext ctx_;
  // Locking strategy:
  // - global_mu_ protects stream lifecycle transitions (create/delete) from racing
  //   with per-stream operations.
  // - stream_mu_ shards coordinate stream-scoped read/write operations so work on
  //   different streams can proceed concurrently.
  // We always lock global_mu_ first and then a shard lock to avoid deadlocks.
  // This is especially important for the memory backend where transactions commit
  // by swapping a snapshot in memory (see internal/db/memory/memory_tx.cpp).
  std::shared_mutex                                    global_mu_;
  std::array<std::shared_mutex, kStreamLockShardCount> stream_mu_;

  // Append notification (see AppendSequence). Keyed like Key().
  void                                      NotifyAppend(const payload::manager::v1::StreamID& stream);
  std::mutex                                append_mu_;
  std::condition_variable                   append_cv_;
  std::unordered_map<std::string, uint64_t> append_seq_;
  bool                                      shutting_down_ = false;
};

} // namespace payload::service
