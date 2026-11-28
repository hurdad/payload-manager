#include "object_arrow_store.hpp"

#include <arrow/filesystem/s3fs.h>
#include <arrow/io/compressed.h>
#include <arrow/io/interfaces.h>
#include <arrow/io/memory.h>
#include <arrow/result.h>
#include <google/protobuf/util/json_util.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <vector>

#include "internal/observability/spans.hpp"
#include "internal/storage/common/arrow_utils.hpp"
#include "internal/storage/common/path_utils.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

namespace {

// Times one object store operation into payload.object.request.duration,
// labelled ok or error by whether it is leaving through an exception. The
// object tier is the one remote dependency on the data path; without this a
// slow or failing bucket showed up only as slow spills and promotes.
class ObjectOpTimer {
 public:
  explicit ObjectOpTimer(const char* op) : op_(op), exceptions_(std::uncaught_exceptions()), started_(std::chrono::steady_clock::now()) {
  }
  ~ObjectOpTimer() {
    const bool ok = std::uncaught_exceptions() == exceptions_;
    payload::observability::Metrics::Instance().ObserveObjectRequest(
        op_, ok, std::chrono::duration<double>(std::chrono::steady_clock::now() - started_).count());
  }
  ObjectOpTimer(const ObjectOpTimer&)            = delete;
  ObjectOpTimer& operator=(const ObjectOpTimer&) = delete;

 private:
  const char*                           op_;
  int                                   exceptions_;
  std::chrono::steady_clock::time_point started_;
};

} // namespace

using namespace payload::storage::common;
using namespace payload::manager::v1;

namespace {

// Convert a PayloadID to its hex-string key, handling binary (16-byte) UUIDs.
std::string Key(const PayloadID& id) {
  if (id.value().size() == 16) {
    payload::util::UUID uuid{};
    static_assert(sizeof(uuid) == 16, "UUID must be exactly 16 bytes");
    std::memcpy(uuid.data(), id.value().data(), sizeof(uuid));
    return payload::util::ToString(uuid);
  }
  return id.value();
}

} // namespace

namespace {

std::string Join(const std::string& root, const std::string& name) {
  if (root.empty()) return name;
  return root.back() == '/' ? root + name : root + "/" + name;
}

payload::manager::catalog::v1::CompressionType ToSidecarCompression(arrow::Compression::type codec) {
  using payload::manager::catalog::v1::CompressionType;
  switch (codec) {
    case arrow::Compression::ZSTD:
      return CompressionType::COMPRESSION_ZSTD;
    case arrow::Compression::LZ4_FRAME:
      return CompressionType::COMPRESSION_LZ4;
    case arrow::Compression::GZIP:
      return CompressionType::COMPRESSION_GZIP;
    case arrow::Compression::BROTLI:
      return CompressionType::COMPRESSION_BROTLI;
    case arrow::Compression::BZ2:
      return CompressionType::COMPRESSION_BZ2;
    default:
      return CompressionType::COMPRESSION_NONE;
  }
}

std::unique_ptr<arrow::util::Codec> MakeCodec(arrow::Compression::type codec, const std::optional<int>& level) {
  return Unwrap(level ? arrow::util::Codec::Create(codec, *level) : arrow::util::Codec::Create(codec));
}

} // namespace

ObjectArrowStore::ObjectArrowStore(std::shared_ptr<arrow::fs::FileSystem> fs, std::string root_path, bool is_s3, Options options)
    : fs_(std::move(fs)), root_path_(std::move(root_path)), is_s3_(is_s3), options_(std::move(options)) {
  if (options_.uri_root.empty()) {
    options_.uri_root = is_s3_ ? "s3://" + root_path_ : root_path_;
  } else if (is_s3_ && options_.uri_root.find("://") == std::string::npos) {
    options_.uri_root = "s3://" + options_.uri_root; // a bucket named without its scheme
  }
  // Fail at startup, not at the first spill, on a codec or level Arrow refuses.
  if (options_.codec != arrow::Compression::UNCOMPRESSED) (void)MakeCodec(options_.codec, options_.level);
  // Ensure the root exists before anything tries to write into it.
  //
  // allow_bucket_creation is an S3Options flag that Arrow consults in
  // CreateDir and nowhere else — OpenOutputStream will not create a bucket
  // implicitly. Nothing called CreateDir, so with the flag set and the bucket
  // absent every spill failed at the first upload:
  //
  //   AWS Error NO_SUCH_BUCKET during CreateMultipartUpload operation
  //
  // CreateDir is a no-op when the root already exists, so this is safe on
  // every start. It is not fatal when it fails: the object tier may be
  // configured against a bucket an operator creates out of band, with
  // allow_bucket_creation deliberately off, and refusing to start would be
  // worse than the clear error a later write produces. Say so loudly instead.
  auto status = fs_->CreateDir(root_path_, /*recursive=*/true);
  if (status.ok()) {
    spdlog::debug("[obj] root ready path={}", root_path_);
  } else {
    spdlog::warn(
        "[obj] could not create root '{}': {} — writes will fail unless it already exists "
        "(for S3, set storage.object.filesystem_options.s3.allow_bucket_creation or create the bucket)",
        root_path_, status.ToString());
  }
}

ObjectArrowStore::~ObjectArrowStore() {
  fs_.reset();
  if (is_s3_) {
    (void)arrow::fs::EnsureS3Finalized();
  }
}

/*
  Object key layout:

      <root_path>/<uuid>.bin       — payload data
      <root_path>/<uuid>.meta.json — sidecar metadata
*/
std::string ObjectArrowStore::ObjectPath(const PayloadID& id) const {
  const auto key = Key(id);
  common::ValidatePayloadId(key);
  if (!root_path_.empty() && root_path_.back() == '/') {
    return root_path_ + key + ".bin";
  }
  return root_path_ + "/" + key + ".bin";
}

std::string ObjectArrowStore::SidecarObjectPath(const PayloadID& id) const {
  const auto key = Key(id);
  common::ValidatePayloadId(key);
  if (!root_path_.empty() && root_path_.back() == '/') {
    return root_path_ + key + ".meta.json";
  }
  return root_path_ + "/" + key + ".meta.json";
}

std::string ObjectArrowStore::GetUploadUri(const PayloadID& id) const {
  const auto key = Key(id);
  common::ValidatePayloadId(key);
  return Join(options_.uri_root, key + ".bin");
}

std::string ObjectArrowStore::ObjectUri(const PayloadID& id) const {
  const auto key = Key(id);
  common::ValidatePayloadId(key);
  const auto found = Locate(id);
  const auto ext   = found ? CompressionExtension(found->codec) : CompressionExtension(options_.codec);
  return Join(options_.uri_root, key + ".bin" + std::string(ext));
}

std::optional<ObjectArrowStore::Located> ObjectArrowStore::Locate(const PayloadID& id) const {
  const auto                            base = ObjectPath(id);
  std::vector<arrow::Compression::type> order{options_.codec};
  if (options_.codec != arrow::Compression::UNCOMPRESSED) order.push_back(arrow::Compression::UNCOMPRESSED);
  for (const auto codec : kObjectCodecs) {
    if (codec != options_.codec) order.push_back(codec);
  }
  for (const auto codec : order) {
    const auto path = base + std::string(CompressionExtension(codec));
    auto       info = Unwrap(fs_->GetFileInfo(path));
    if (info.type() == arrow::fs::FileType::File) return Located{path, codec, info.size()};
  }
  return std::nullopt;
}

/*
  Object store cannot allocate writable buffers.
*/
std::shared_ptr<arrow::Buffer> ObjectArrowStore::Allocate(const PayloadID&, uint64_t) {
  throw std::runtime_error("object tier does not support direct allocation");
}

/*
  Download full object
*/
std::shared_ptr<arrow::Buffer> ObjectArrowStore::Read(const PayloadID& id) {
  ObjectOpTimer timer("read");
  const auto    found = Locate(id);
  if (!found) {
    // Same error an uncompressed read of a missing object always gave.
    auto input = Unwrap(fs_->OpenInputFile(ObjectPath(id)));
    return Unwrap(input->Read(Unwrap(input->GetSize())));
  }
  if (found->codec == arrow::Compression::UNCOMPRESSED) {
    auto input = Unwrap(fs_->OpenInputFile(found->path));
    return Unwrap(input->Read(Unwrap(input->GetSize())));
  }
  // The decompressed size is not recorded anywhere the stream can see, so
  // read until EOF. The codec must outlive the stream that borrows it.
  auto              codec  = MakeCodec(found->codec, std::nullopt);
  auto              raw    = Unwrap(fs_->OpenInputStream(found->path));
  auto              in     = Unwrap(arrow::io::CompressedInputStream::Make(codec.get(), raw));
  auto              out    = Unwrap(arrow::io::BufferOutputStream::Create(std::max<int64_t>(found->stored_bytes * 2, 4096)));
  constexpr int64_t kChunk = 1 << 20;
  for (;;) {
    auto chunk = Unwrap(in->Read(kChunk));
    if (chunk->size() == 0) break;
    Unwrap(out->Write(chunk));
  }
  Unwrap(in->Close());
  return Unwrap(out->Finish());
}

// The payload's size, not the object's: for a compressed object that means
// decompressing it. PayloadManager takes the size from the catalog instead
// wherever it has one, so this is the fallback.
uint64_t ObjectArrowStore::Size(const PayloadID& id) {
  const auto found = Locate(id);
  if (!found) {
    auto info = Unwrap(fs_->GetFileInfo(ObjectPath(id)));
    return static_cast<uint64_t>(info.size());
  }
  if (found->codec == arrow::Compression::UNCOMPRESSED) return static_cast<uint64_t>(found->stored_bytes);
  return static_cast<uint64_t>(Read(id)->size());
}

// What a client uploaded for ImportPayload, which is always the uncompressed
// <uuid>.bin. A missing object is not an error from GetFileInfo, just a
// kNotFound type with size -1, so Size() alone cannot tell "absent" from "huge".
std::optional<uint64_t> ObjectArrowStore::StoredSize(const PayloadID& id) {
  ObjectOpTimer timer("stat");
  auto          info = Unwrap(fs_->GetFileInfo(ObjectPath(id)));
  if (info.type() != arrow::fs::FileType::File || info.size() < 0) return std::nullopt;
  return static_cast<uint64_t>(info.size());
}

/*
  Upload buffer as object.

  fsync flag ignored — object stores are atomic per PUT.
*/
void ObjectArrowStore::Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool /*fsync*/) {
  ObjectOpTimer timer("write");
  const auto    path = ObjectPath(id) + std::string(CompressionExtension(options_.codec));
  spdlog::debug("[obj] Write begin path={} size={}", path, buffer ? buffer->size() : -1L);
  auto out = Unwrap(fs_->OpenOutputStream(path));
  if (options_.codec == arrow::Compression::UNCOMPRESSED) {
    Unwrap(out->Write(buffer->data(), buffer->size()));
    Unwrap(out->Close());
  } else {
    auto codec      = MakeCodec(options_.codec, options_.level);
    auto compressed = Unwrap(arrow::io::CompressedOutputStream::Make(codec.get(), out));
    Unwrap(compressed->Write(buffer->data(), buffer->size()));
    Unwrap(compressed->Close()); // flushes the frame and closes the object
  }
  spdlog::debug("[obj] Write closed OK path={}", path);
}

/*
  Delete object and sidecar (sidecar removal is best-effort).
*/
void ObjectArrowStore::Remove(const PayloadID& id) {
  ObjectOpTimer timer("delete");
  // Every variant: a payload written once uncompressed and again after the
  // codec changed would otherwise leave one behind.
  bool removed = false;
  while (const auto found = Locate(id)) {
    Unwrap(fs_->DeleteFile(found->path));
    removed = true;
  }
  if (!removed) Unwrap(fs_->DeleteFile(ObjectPath(id))); // the error a missing object always gave
  (void)fs_->DeleteFile(SidecarObjectPath(id));
}

/*
  Write <uuid>.meta.json to object storage.
*/
void ObjectArrowStore::WriteSidecar(const PayloadID& id, const payload::manager::catalog::v1::PayloadArchiveMetadata& meta) {
  google::protobuf::util::JsonPrintOptions opts;
  opts.add_whitespace = true;

  // Record how the payload's object is stored, for anyone reading the archive
  // without the catalog.
  auto with_codec = meta;
  if (const auto found = Locate(id)) with_codec.mutable_compression()->set_type(ToSidecarCompression(found->codec));
  if (options_.level && *options_.level >= 0 && with_codec.compression().type() != payload::manager::catalog::v1::COMPRESSION_NONE) {
    with_codec.mutable_compression()->set_level(static_cast<uint32_t>(*options_.level));
  }

  std::string json;
  auto        status = google::protobuf::util::MessageToJsonString(with_codec, &json, opts);
  if (!status.ok()) {
    throw std::runtime_error("WriteSidecar: serialization failed: " + status.ToString());
  }

  const auto path = SidecarObjectPath(id);
  auto       out  = Unwrap(fs_->OpenOutputStream(path));
  Unwrap(out->Write(json.data(), static_cast<int64_t>(json.size())));
  Unwrap(out->Close());
}

} // namespace payload::storage
