#include "stream_service.hpp"

#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>

#include <limits>
#include <optional>
#include <stdexcept>

#include "internal/db/api/repository.hpp"
#include "internal/db/model/stream_consumer_offset_record.hpp"
#include "internal/db/model/stream_entry_record.hpp"
#include "internal/db/model/stream_record.hpp"
#include "internal/observability/logging.hpp"
#include "internal/service/observe_rpc.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/time.hpp"
#include "internal/util/utf8.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::service {

using namespace payload::manager::v1;

namespace {

// Most entries one Read, Subscribe batch or GetRange returns.
constexpr uint64_t kMaxStreamReadBatch = 10'000;

bool IsTimestampSet(const google::protobuf::Timestamp& ts) {
  return ts.seconds() != 0 || ts.nanos() != 0;
}

uint64_t ToMillis(const google::protobuf::Timestamp& ts) {
  return payload::util::ToUnixMillis(payload::util::FromProto(ts));
}

google::protobuf::Timestamp FromMillis(uint64_t ms) {
  return payload::util::ToProto(payload::util::TimePoint{std::chrono::milliseconds(ms)});
}

void ThrowIfError(const payload::db::Result& result, const std::string& prefix) {
  if (!result) {
    const auto message = result.message.empty() ? prefix : prefix + ": " + result.message;
    switch (result.code) {
      case payload::db::ErrorCode::AlreadyExists:
        throw payload::util::AlreadyExists(message);
      case payload::db::ErrorCode::NotFound:
        throw payload::util::NotFound(message);
      case payload::db::ErrorCode::Conflict:
        throw payload::util::InvalidState(message);
      default:
        throw std::runtime_error(message);
    }
  }
}

std::string SerializeTags(const google::protobuf::Map<std::string, std::string>& tags) {
  google::protobuf::Struct as_struct;
  for (const auto& [key, value] : tags) {
    // MessageToJsonString does not reject invalid UTF-8: it writes the
    // string as empty, so the tag was stored blank. gRPC refuses such
    // requests before they arrive, but an in-process caller does not go
    // through it, so check here and refuse.
    if (!payload::util::IsValidUtf8(key) || !payload::util::IsValidUtf8(value)) {
      throw payload::util::InvalidArgument("stream tags: a key or value is not valid UTF-8");
    }
    (*as_struct.mutable_fields())[key].set_string_value(value);
  }

  std::string json;
  // Do not drop the status: returning a partial or empty blob would silently
  // corrupt the stored tags. Throwing matches the other MessageToJsonString
  // call sites (disk_arrow_store, object_arrow_store, config_loader).
  const auto status = google::protobuf::util::MessageToJsonString(as_struct, &json);
  if (!status.ok()) {
    throw std::runtime_error("failed to serialize stream tags to JSON: " + std::string(status.message()));
  }
  return json;
}

void DeserializeTags(const std::string& raw, google::protobuf::Map<std::string, std::string>* tags) {
  if (raw.empty()) {
    return;
  }

  google::protobuf::Struct as_struct;
  if (!google::protobuf::util::JsonStringToMessage(raw, &as_struct).ok()) {
    return;
  }

  for (const auto& [key, value] : as_struct.fields()) {
    if (value.kind_case() == google::protobuf::Value::kStringValue) {
      (*tags)[key] = value.string_value();
    }
  }
}

payload::db::model::StreamEntryRecord ToRecord(const AppendItem& item) {
  // A malformed id is the caller's mistake. FromProto would throw a plain
  // runtime_error for it, which reached the client as INTERNAL.
  if (item.payload_id().value().size() != 16) {
    throw payload::util::InvalidArgument("append: payload_id must be 16 bytes, got " + std::to_string(item.payload_id().value().size()));
  }
  payload::db::model::StreamEntryRecord record;
  record.payload_uuid = payload::util::ToString(payload::util::FromProto(item.payload_id()));
  if (item.has_event_time()) {
    record.event_time_ms = ToMillis(item.event_time());
  }
  record.duration_ns = item.duration_ns();
  record.tags        = SerializeTags(item.tags());
  return record;
}

StreamEntry ToProtoEntry(const StreamID& stream, const payload::db::model::StreamEntryRecord& record) {
  StreamEntry entry;
  *entry.mutable_stream() = stream;
  entry.set_offset(record.offset);
  *entry.mutable_payload_id() = payload::util::ToProto(payload::util::FromString(record.payload_uuid));
  if (record.event_time_ms > 0) {
    *entry.mutable_event_time() = FromMillis(record.event_time_ms);
  }
  *entry.mutable_append_time() = FromMillis(record.append_time_ms);
  entry.set_duration_ns(record.duration_ns);
  DeserializeTags(record.tags, entry.mutable_tags());
  return entry;
}

payload::db::model::StreamRecord GetStreamOrThrow(payload::db::Repository& repo, payload::db::Transaction& tx, const StreamID& stream,
                                                  const std::string& op) {
  auto stream_record = repo.GetStreamByName(tx, stream.namespace_(), stream.name());
  if (!stream_record.has_value()) {
    throw payload::util::NotFound(op + ": stream not found; create the stream before retrying");
  }
  return *stream_record;
}

} // namespace

StreamService::StreamService(ServiceContext ctx) : ctx_(std::move(ctx)) {
}

namespace {
// The stream metrics' label: "namespace/name".
std::string StreamLabel(const StreamID& stream) {
  return stream.namespace_() + "/" + stream.name();
}
} // namespace

std::string StreamService::Key(const StreamID& stream) {
  return stream.namespace_() + "/" + stream.name();
}

std::size_t StreamService::StreamShardIndex(const StreamID& stream) const {
  return std::hash<std::string>{}(Key(stream)) % stream_mu_.size();
}

std::shared_mutex& StreamService::StreamShard(const StreamID& stream) {
  return stream_mu_[StreamShardIndex(stream)];
}

void StreamService::CreateStream(const CreateStreamRequest& req) {
  ObserveRpc("StreamService.CreateStream", req.has_stream() ? &req.stream() : nullptr, nullptr, [&] {
    if (!req.has_stream() || req.stream().name().empty()) {
      throw payload::util::InvalidState("create stream: missing stream name; set stream.name and retry");
    }

    std::unique_lock<std::shared_mutex> global_lock(global_mu_);
    auto                                tx = ctx_.repository->Begin();

    if (ctx_.repository->GetStreamByName(*tx, req.stream().namespace_(), req.stream().name()).has_value()) {
      throw payload::util::AlreadyExists("create stream: stream already exists; choose a different stream name or delete existing stream");
    }

    payload::db::model::StreamRecord stream;
    stream.stream_namespace      = req.stream().namespace_();
    stream.name                  = req.stream().name();
    stream.retention_max_entries = req.retention_max_entries();
    stream.retention_max_age_sec = req.retention_max_age_sec();

    ThrowIfError(ctx_.repository->CreateStream(*tx, stream), "create stream");
    tx->Commit();
  });
}

void StreamService::DeleteStream(const DeleteStreamRequest& req) {
  ObserveRpc("StreamService.DeleteStream", &req.stream(), nullptr, [&] {
    if (!req.has_stream() || req.stream().name().empty()) {
      throw payload::util::InvalidState("delete stream: missing stream name; set stream.name and retry");
    }

    std::unique_lock<std::shared_mutex> global_lock(global_mu_);
    auto                                tx = ctx_.repository->Begin();

    ThrowIfError(ctx_.repository->DeleteStreamByName(*tx, req.stream().namespace_(), req.stream().name()), "delete stream");
    tx->Commit();
    payload::observability::Metrics::Instance().ForgetStream(StreamLabel(req.stream()));
    NotifyAppend(req.stream()); // its subscribers read again, and get NotFound
  });
}

AppendResponse StreamService::Append(const AppendRequest& req) {
  const PayloadID* payload_id = req.items().empty() ? nullptr : &req.items().begin()->payload_id();
  return ObserveRpc("StreamService.Append", &req.stream(), payload_id, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::unique_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "append");

    AppendResponse resp;
    if (req.items().empty()) {
      return resp;
    }

    std::vector<payload::db::model::StreamEntryRecord> records;
    records.reserve(req.items().size());
    for (const auto& item : req.items()) {
      records.push_back(ToRecord(item));
    }

    ThrowIfError(ctx_.repository->AppendStreamEntries(*tx, stream.stream_id, records), "append");

    if (stream.retention_max_entries > 0) {
      ThrowIfError(ctx_.repository->TrimStreamEntriesToMaxCount(*tx, stream.stream_id, stream.retention_max_entries), "append retention max entries");
    }

    if (stream.retention_max_age_sec > 0) {
      const auto     now_ms      = payload::util::ToUnixMillis(payload::util::Now());
      constexpr auto kMaxSecToMs = std::numeric_limits<uint64_t>::max() / 1000;
      const auto     retention_ms =
          stream.retention_max_age_sec > kMaxSecToMs ? std::numeric_limits<uint64_t>::max() : stream.retention_max_age_sec * 1000;
      const auto cutoff_ms = now_ms > retention_ms ? now_ms - retention_ms : 0;
      ThrowIfError(ctx_.repository->DeleteStreamEntriesOlderThan(*tx, stream.stream_id, cutoff_ms), "append retention max age");
    }

    tx->Commit();
    NotifyAppend(req.stream());

    resp.set_first_offset(records.front().offset);
    resp.set_last_offset(records.back().offset);
    payload::observability::Metrics::Instance().RecordStreamAppend(StreamLabel(req.stream()), records.size(), records.back().offset);
    return resp;
  });
}

ReadResponse StreamService::Read(const ReadRequest& req) {
  return ObserveRpc("StreamService.Read", &req.stream(), nullptr, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::shared_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    const auto stream      = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "read");
    const auto max_entries = req.max_entries() == 0 ? std::make_optional<uint64_t>(kMaxStreamReadBatch)
                                                    : std::make_optional<uint64_t>(std::min<uint64_t>(req.max_entries(), kMaxStreamReadBatch));

    const auto min_append_time =
        IsTimestampSet(req.not_before()) ? std::make_optional<uint64_t>(ToMillis(req.not_before())) : std::optional<uint64_t>{};

    const auto entries = ctx_.repository->ReadStreamEntries(*tx, stream.stream_id, req.start_offset(), max_entries, min_append_time);

    ReadResponse resp;
    for (const auto& entry : entries) {
      *resp.add_entries() = ToProtoEntry(req.stream(), entry);
    }
    return resp;
  });
}

StreamService::SubscribeBatch StreamService::PollSubscribe(const SubscribeRequest& req) {
  std::shared_lock<std::shared_mutex> global_lock(global_mu_);
  std::shared_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
  auto                                tx = ctx_.repository->Begin();

  const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "subscribe");
  const auto entries =
      ctx_.repository->ReadStreamEntries(*tx, stream.stream_id, req.offset(), std::make_optional<uint64_t>(kMaxStreamReadBatch), std::nullopt);
  tx->Commit();

  SubscribeBatch batch;
  batch.next_offset = req.offset();
  batch.responses.reserve(entries.size());
  for (const auto& entry : entries) {
    SubscribeResponse response;
    *response.mutable_entry() = ToProtoEntry(req.stream(), entry);
    batch.responses.push_back(std::move(response));
    batch.next_offset = entry.offset + 1;
  }
  return batch;
}

void StreamService::NotifyAppend(const StreamID& stream) {
  {
    // Never erased, DeleteStream included: a recreated stream restarting at a
    // value a waiter already saw would leave that waiter asleep. It is one
    // integer per stream name.
    std::lock_guard lock(append_mu_);
    ++append_seq_[Key(stream)];
  }
  append_cv_.notify_all();
}

uint64_t StreamService::AppendSequence(const StreamID& stream) {
  std::lock_guard lock(append_mu_);
  const auto      it = append_seq_.find(Key(stream));
  return it == append_seq_.end() ? 0 : it->second;
}

uint64_t StreamService::WaitForAppend(const StreamID& stream, uint64_t seen, std::chrono::milliseconds timeout) {
  const auto       key = Key(stream);
  std::unique_lock lock(append_mu_);
  const auto       current = [&] {
    const auto it = append_seq_.find(key);
    return it == append_seq_.end() ? uint64_t{0} : it->second;
  };
  append_cv_.wait_for(lock, timeout, [&] { return shutting_down_ || current() != seen; });
  return current();
}

void StreamService::BeginShutdown() {
  {
    std::lock_guard lock(append_mu_);
    shutting_down_ = true;
  }
  append_cv_.notify_all();
}

bool StreamService::AppendsMayComeFromElsewhere() const {
  return ctx_.repository && ctx_.repository->SharedAcrossProcesses();
}

bool StreamService::ShuttingDown() {
  std::lock_guard lock(append_mu_);
  return shutting_down_;
}

StreamService::SubscribeBatch StreamService::Subscribe(const SubscribeRequest& req) {
  return ObserveRpc("StreamService.Subscribe", &req.stream(), nullptr, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::shared_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "subscribe");

    uint64_t start_offset = 0;
    if (req.has_offset()) {
      start_offset = req.offset();
    } else if (req.has_from_latest() && req.from_latest()) {
      const auto max_offset = ctx_.repository->GetMaxStreamOffset(*tx, stream.stream_id);
      if (max_offset.has_value()) {
        start_offset = *max_offset + 1;
      }
      // If the stream is empty (no max_offset), start_offset stays 0 and the
      // subscriber will block until the first entry is appended.
    }

    const auto entries =
        ctx_.repository->ReadStreamEntries(*tx, stream.stream_id, start_offset, std::make_optional<uint64_t>(kMaxStreamReadBatch), std::nullopt);

    SubscribeBatch batch;
    batch.next_offset = start_offset;
    batch.responses.reserve(entries.size());
    for (const auto& entry : entries) {
      SubscribeResponse response;
      *response.mutable_entry() = ToProtoEntry(req.stream(), entry);
      batch.responses.push_back(std::move(response));
      batch.next_offset = entry.offset + 1;
    }

    return batch;
  });
}

void StreamService::Commit(const CommitRequest& req) {
  ObserveRpc("StreamService.Commit", &req.stream(), nullptr, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::unique_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    if (req.consumer_group().empty()) {
      throw payload::util::InvalidArgument("commit: missing consumer_group; set the group whose position this is");
    }
    const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "commit");

    payload::db::model::StreamConsumerOffsetRecord offset;
    offset.stream_id      = stream.stream_id;
    offset.consumer_group = req.consumer_group();
    offset.offset         = req.offset();
    ThrowIfError(ctx_.repository->CommitConsumerOffset(*tx, offset), "commit");
    tx->Commit();
    payload::observability::Metrics::Instance().SetStreamCommitted(StreamLabel(req.stream()), req.consumer_group(), req.offset());
  });
}

GetCommittedResponse StreamService::GetCommitted(const GetCommittedRequest& req) {
  return ObserveRpc("StreamService.GetCommitted", &req.stream(), nullptr, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::shared_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    if (req.consumer_group().empty()) {
      throw payload::util::InvalidArgument("get committed: missing consumer_group");
    }
    const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "get committed");

    GetCommittedResponse resp;
    const auto           committed = ctx_.repository->GetConsumerOffset(*tx, stream.stream_id, req.consumer_group());
    if (committed.has_value()) {
      resp.set_offset(committed->offset);
      resp.set_committed(true);
    }
    return resp;
  });
}

GetRangeResponse StreamService::GetRange(const GetRangeRequest& req) {
  return ObserveRpc("StreamService.GetRange", &req.stream(), nullptr, [&] {
    std::shared_lock<std::shared_mutex> global_lock(global_mu_);
    std::shared_lock<std::shared_mutex> stream_lock(StreamShard(req.stream()));
    auto                                tx = ctx_.repository->Begin();

    const auto stream = GetStreamOrThrow(*ctx_.repository, *tx, req.stream(), "get range");

    // The same ceiling Read applies. GetRange(0, UINT64_MAX) used to load the
    // whole stream into memory before gRPC refused the response as too big.
    if (req.end_offset() < req.start_offset()) {
      throw payload::util::InvalidArgument("get range: end_offset is before start_offset");
    }
    if (req.end_offset() - req.start_offset() >= kMaxStreamReadBatch) {
      throw payload::util::InvalidArgument("get range: at most " + std::to_string(kMaxStreamReadBatch) +
                                           " entries per request; split the range or use Read");
    }
    const auto entries = ctx_.repository->ReadStreamEntriesRange(*tx, stream.stream_id, req.start_offset(), req.end_offset());

    GetRangeResponse resp;
    for (const auto& entry : entries) {
      *resp.add_entries() = ToProtoEntry(req.stream(), entry);
    }
    return resp;
  });
}

} // namespace payload::service
