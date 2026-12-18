#include "client.h"

#include <arrow/filesystem/filesystem.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/io/compressed.h>
#include <arrow/io/memory.h>
#include <arrow/status.h>
#include <arrow/util/compression.h>
#include <arrow/util/logging.h>
#ifdef PAYLOAD_CLIENT_ENABLE_OTEL
#include <opentelemetry/context/propagation/global_propagator.h>
#include <opentelemetry/context/propagation/text_map_propagator.h>
#include <opentelemetry/context/runtime_context.h>
#include <opentelemetry/nostd/string_view.h>
#endif
#if PAYLOAD_CLIENT_ARROW_CUDA
#include <arrow/gpu/cuda_context.h>
#include <arrow/gpu/cuda_memory.h>
#endif
#include <fcntl.h>
#include <grpcpp/client_context.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <vector>

#include "payload/manager/v1.hpp"

namespace payload::manager::client {

#ifndef PAYLOAD_CLIENT_ARROW_CUDA
#define PAYLOAD_CLIENT_ARROW_CUDA 0
#endif

namespace {

#ifdef PAYLOAD_CLIENT_ENABLE_OTEL
class GrpcClientMetadataCarrier : public opentelemetry::context::propagation::TextMapCarrier {
 public:
  explicit GrpcClientMetadataCarrier(grpc::ClientContext& ctx) : ctx_(ctx) {
  }

  opentelemetry::nostd::string_view Get(opentelemetry::nostd::string_view) const noexcept override {
    return {};
  }

  void Set(opentelemetry::nostd::string_view key, opentelemetry::nostd::string_view value) noexcept override {
    ctx_.AddMetadata(std::string(key), std::string(value));
  }

 private:
  grpc::ClientContext& ctx_;
};

void InjectTraceContext(grpc::ClientContext& ctx) {
  GrpcClientMetadataCarrier carrier(ctx);
  auto                      propagator = opentelemetry::context::propagation::GlobalTextMapPropagator::GetGlobalPropagator();
  propagator->Inject(carrier, opentelemetry::context::RuntimeContext::GetCurrent());
}
#else
void InjectTraceContext(grpc::ClientContext&) {
}
#endif

arrow::Status GrpcToArrow(const grpc::Status& status, std::string_view action) {
  if (status.ok()) return arrow::Status::OK();
  const std::string msg = std::string(action) + ": " + status.error_message();
  switch (status.error_code()) {
    case grpc::StatusCode::NOT_FOUND:
      return arrow::Status::KeyError(msg);
    case grpc::StatusCode::ALREADY_EXISTS:
      return arrow::Status::AlreadyExists(msg);
    case grpc::StatusCode::INVALID_ARGUMENT:
      return arrow::Status::Invalid(msg);
    case grpc::StatusCode::UNIMPLEMENTED:
      return arrow::Status::NotImplemented(msg);
    case grpc::StatusCode::CANCELLED:
      return arrow::Status::Cancelled(msg);
    // RESOURCE_EXHAUSTED and FAILED_PRECONDITION are load-bearing on the
    // ring tier: "every slot is still leased" and "the producer already
    // recycled this generation" are both expected, per-capture outcomes
    // that callers must tell apart from a broken channel. Folding them
    // into IOError like everything else would make that impossible.
    case grpc::StatusCode::RESOURCE_EXHAUSTED:
      return arrow::Status::CapacityError(msg);
    case grpc::StatusCode::FAILED_PRECONDITION:
      return arrow::Status::Invalid(msg);
    default:
      return arrow::Status::IOError(msg);
  }
}

arrow::Status ErrnoToArrow(std::string_view action, std::string_view target) {
  return arrow::Status::IOError(std::string(action), " on ", std::string(target), " failed: ", std::strerror(errno));
}

int HexNibble(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
  if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
  return -1;
}

arrow::Result<std::string> ParseUuidBytes(std::string_view uuid) {
  std::string hex;
  hex.reserve(32);
  for (char c : uuid) {
    if (c == '-') continue;
    if (HexNibble(c) < 0) return arrow::Status::Invalid("uuid contains non-hex character: ", uuid);
    hex.push_back(c);
  }
  if (hex.size() != 32) return arrow::Status::Invalid("uuid must contain 32 hex chars after removing dashes");

  std::string bytes;
  bytes.resize(16);
  for (size_t i = 0; i < 16; ++i) {
    const int hi = HexNibble(hex[2 * i]);
    const int lo = HexNibble(hex[2 * i + 1]);
    bytes[i]     = static_cast<char>((hi << 4) | lo);
  }
  return bytes;
}

arrow::Status SetPayloadIdFromUuid(std::string_view uuid, payload::manager::v1::PayloadID* id) {
  ARROW_ASSIGN_OR_RAISE(auto value, ParseUuidBytes(uuid));
  id->set_value(value);
  return arrow::Status::OK();
}

arrow::Status ValidatePayloadIdValue(const payload::manager::v1::PayloadID& id) {
  if (id.value().size() != 16) return arrow::Status::Invalid("payload_id must contain 16 bytes, got ", id.value().size());
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Shared mmap helpers
// ---------------------------------------------------------------------------

void DestroyMappedRegion(void* base_addr, size_t mapped_size, int fd) noexcept {
  if (base_addr && mapped_size > 0) munmap(base_addr, mapped_size);
  if (fd >= 0) close(fd);
}

class ReadOnlyMMapBuffer final : public arrow::Buffer {
 public:
  ReadOnlyMMapBuffer(const uint8_t* data, int64_t size, void* base_addr, size_t mapped_size, int fd)
      : arrow::Buffer(data, size), base_addr_(base_addr), mapped_size_(mapped_size), fd_(fd) {
  }

  ~ReadOnlyMMapBuffer() override {
    DestroyMappedRegion(base_addr_, mapped_size_, fd_);
  }

 private:
  void*  base_addr_;
  size_t mapped_size_;
  int    fd_;
};

class MutableMMapBuffer final : public arrow::MutableBuffer {
 public:
  MutableMMapBuffer(uint8_t* data, int64_t size, void* base_addr, size_t mapped_size, int fd)
      : arrow::MutableBuffer(data, size), base_addr_(base_addr), mapped_size_(mapped_size), fd_(fd) {
  }

  ~MutableMMapBuffer() override {
    DestroyMappedRegion(base_addr_, mapped_size_, fd_);
  }

 private:
  void*  base_addr_;
  size_t mapped_size_;
  int    fd_;
};

struct MMapRegion {
  void*    base;
  size_t   map_size;
  uint64_t delta;
};

arrow::Result<MMapRegion> AlignAndMap(int fd, uint64_t offset, uint64_t length, int prot) {
  const long     page_size      = sysconf(_SC_PAGESIZE);
  const uint64_t page           = page_size <= 0 ? 4096 : static_cast<uint64_t>(page_size);
  const uint64_t aligned_offset = (offset / page) * page;
  const uint64_t delta          = offset - aligned_offset;
  const size_t   map_size       = static_cast<size_t>(delta + length);

  void* base = mmap(nullptr, map_size, prot, MAP_SHARED, fd, static_cast<off_t>(aligned_offset));
  if (base == MAP_FAILED) {
    return ErrnoToArrow("mmap", (prot & PROT_WRITE) ? "writable region" : "read-only region");
  }
  return MMapRegion{base, map_size, delta};
}

// Object-tier payloads are fetched through Arrow's filesystems from the URI
// the descriptor carries. The server stores an object compressed when its
// config says so, and names the codec in the extension (<uuid>.bin.zst etc.,
// each that codec's standard file format), so the name is all it takes.
arrow::Compression::type CodecFromObjectUri(std::string_view uri) {
  struct Ext {
    std::string_view         suffix;
    arrow::Compression::type codec;
  };
  static constexpr Ext kExts[] = {{".zst", arrow::Compression::ZSTD},
                                  {".lz4", arrow::Compression::LZ4_FRAME},
                                  {".gz", arrow::Compression::GZIP},
                                  {".br", arrow::Compression::BROTLI},
                                  {".bz2", arrow::Compression::BZ2}};
  for (const auto& e : kExts) {
    if (uri.size() > e.suffix.size() && uri.ends_with(e.suffix)) return e.codec;
  }
  return arrow::Compression::UNCOMPRESSED;
}

// With an injected filesystem (an S3 client pointed at a private endpoint,
// say) the URI's scheme is dropped and the rest is the path, as for uploads.
arrow::Result<std::shared_ptr<arrow::Buffer>> ReadObjectUri(const std::string& uri, uint64_t length_hint,
                                                            const std::shared_ptr<arrow::fs::FileSystem>& injected) {
  std::string                            path;
  std::shared_ptr<arrow::fs::FileSystem> fs = injected;
  if (fs) {
    const auto scheme_end = uri.find("://");
    path                  = scheme_end != std::string::npos ? uri.substr(scheme_end + 3) : uri;
  } else {
    if (uri.starts_with("s3://") || uri.starts_with("S3://")) ARROW_RETURN_NOT_OK(arrow::fs::EnsureS3Initialized());
    ARROW_ASSIGN_OR_RAISE(fs, arrow::fs::FileSystemFromUriOrPath(uri, &path));
  }
  const auto codec_type = CodecFromObjectUri(uri);
  if (codec_type == arrow::Compression::UNCOMPRESSED) {
    ARROW_ASSIGN_OR_RAISE(auto file, fs->OpenInputFile(path));
    ARROW_ASSIGN_OR_RAISE(auto size, file->GetSize());
    return file->Read(size);
  }
  ARROW_ASSIGN_OR_RAISE(auto codec, arrow::util::Codec::Create(codec_type));
  ARROW_ASSIGN_OR_RAISE(auto raw, fs->OpenInputStream(path));
  ARROW_ASSIGN_OR_RAISE(auto in, arrow::io::CompressedInputStream::Make(codec.get(), raw));
  ARROW_ASSIGN_OR_RAISE(auto out, arrow::io::BufferOutputStream::Create(static_cast<int64_t>(length_hint > 0 ? length_hint : 4096)));
  for (;;) {
    ARROW_ASSIGN_OR_RAISE(auto chunk, in->Read(1 << 20));
    if (chunk->size() == 0) break;
    ARROW_RETURN_NOT_OK(out->Write(chunk));
  }
  ARROW_RETURN_NOT_OK(in->Close());
  return out->Finish();
}

// Both take ownership of `fd`: the returned buffer closes it, and so does
// every path that returns without one. An empty payload maps nothing, and a
// failed mmap returned the error, each with the descriptor still open.
arrow::Result<std::shared_ptr<arrow::Buffer>> MMapReadOnly(int fd, uint64_t offset, uint64_t length) {
  if (length == 0) {
    close(fd);
    return std::make_shared<arrow::Buffer>(nullptr, 0);
  }
  auto mapped = AlignAndMap(fd, offset, length, PROT_READ);
  if (!mapped.ok()) {
    close(fd);
    return mapped.status();
  }
  const MMapRegion& r = *mapped;
  return std::make_shared<ReadOnlyMMapBuffer>(reinterpret_cast<const uint8_t*>(r.base) + r.delta, static_cast<int64_t>(length), r.base, r.map_size,
                                              fd);
}

arrow::Result<std::shared_ptr<arrow::MutableBuffer>> MMapMutable(int fd, uint64_t offset, uint64_t length) {
  if (length == 0) {
    close(fd);
    return std::make_shared<arrow::MutableBuffer>(nullptr, 0);
  }
  auto mapped = AlignAndMap(fd, offset, length, PROT_READ | PROT_WRITE);
  if (!mapped.ok()) {
    close(fd);
    return mapped.status();
  }
  const MMapRegion& r = *mapped;
  return std::make_shared<MutableMMapBuffer>(reinterpret_cast<uint8_t*>(r.base) + r.delta, static_cast<int64_t>(length), r.base, r.map_size, fd);
}

arrow::Result<int> OpenShm(std::string_view shm_name, bool writable) {
  const int flags = writable ? O_RDWR : O_RDONLY;
  int       fd    = shm_open(std::string(shm_name).c_str(), flags, 0);
  if (fd < 0) return ErrnoToArrow("shm_open", shm_name);
  return fd;
}

#if PAYLOAD_CLIENT_ARROW_CUDA
class MutableCudaIpcBuffer final : public arrow::MutableBuffer {
 public:
  explicit MutableCudaIpcBuffer(std::shared_ptr<arrow::cuda::CudaBuffer> buffer)
      // Use address() rather than mutable_data(): CudaBuffer::mutable_data() returns
      // nullptr because is_cpu_ is false, but address() always returns the raw pointer.
      : arrow::MutableBuffer(reinterpret_cast<uint8_t*>(buffer->address()), buffer->size()), buffer_(std::move(buffer)) {
  }

 private:
  std::shared_ptr<arrow::cuda::CudaBuffer> buffer_;
};

arrow::Result<std::shared_ptr<arrow::cuda::CudaBuffer>> OpenCudaIpcBuffer(const payload::manager::v1::PayloadDescriptor& descriptor) {
  const auto& gpu = descriptor.gpu();

  if (gpu.ipc_handle().empty()) {
    return arrow::Status::Invalid("payload descriptor GPU location has empty IPC handle");
  }

  // Arrow serializes CudaIpcMemHandle as [int64_t offset (8B)][CUipcMemHandle (64B)] = 72B.
  // Do not validate against sizeof(CUipcMemHandle) here; let FromBuffer() parse the format.
  ARROW_ASSIGN_OR_RAISE(auto* device_manager, arrow::cuda::CudaDeviceManager::Instance());
  ARROW_ASSIGN_OR_RAISE(auto context, device_manager->GetContext(static_cast<int>(gpu.device_id())));
  ARROW_ASSIGN_OR_RAISE(auto ipc_handle, arrow::cuda::CudaIpcMemHandle::FromBuffer(gpu.ipc_handle().data()));
  return context->OpenIpcBuffer(*ipc_handle);
}
#endif

// ---------------------------------------------------------------------------
// Object-tier client upload helpers
// ---------------------------------------------------------------------------

// Arrow MutableBuffer that owns its heap allocation via a std::vector<uint8_t>.
// std::move on a vector transfers internal buffer ownership; the heap address
// does not change, so the pointer stored in the Arrow base class remains valid.
class VectorOwningMutableBuffer final : public arrow::MutableBuffer {
 public:
  explicit VectorOwningMutableBuffer(std::vector<uint8_t> data)
      : arrow::MutableBuffer(data.data(), static_cast<int64_t>(data.size())), owned_(std::move(data)) {
  }

 private:
  std::vector<uint8_t> owned_;
};

struct PendingObjectUpload {
  std::string                           upload_path;
  std::shared_ptr<arrow::MutableBuffer> buffer; // VectorOwningMutableBuffer
};

// Per-PayloadClient pending object-tier uploads.  Keyed by (client*, uuid_hex).
class PendingObjectRegistry {
 public:
  static PendingObjectRegistry& Instance() {
    static PendingObjectRegistry inst;
    return inst;
  }

  void Insert(const PayloadClient* client, std::string uuid_hex, PendingObjectUpload upload) {
    std::lock_guard lock(mutex_);
    registry_[client][std::move(uuid_hex)] = std::move(upload);
  }

  std::optional<PendingObjectUpload> Pop(const PayloadClient* client, const std::string& uuid_hex) {
    std::lock_guard lock(mutex_);
    const auto      client_it = registry_.find(client);
    if (client_it == registry_.end()) return std::nullopt;
    const auto it = client_it->second.find(uuid_hex);
    if (it == client_it->second.end()) return std::nullopt;
    auto result = std::move(it->second);
    client_it->second.erase(it);
    if (client_it->second.empty()) registry_.erase(client_it);
    return result;
  }

  // Discard all pending uploads for a destroyed/moved-from client.
  void DrainClient(const PayloadClient* client) {
    std::lock_guard lock(mutex_);
    registry_.erase(client);
  }

  // Re-key all pending uploads from old_client to new_client after a move.
  void Rekey(const PayloadClient* old_client, const PayloadClient* new_client) {
    std::lock_guard lock(mutex_);
    auto            it = registry_.find(old_client);
    if (it == registry_.end()) return;
    registry_[new_client] = std::move(it->second);
    registry_.erase(it);
  }

 private:
  std::mutex                                                                                     mutex_;
  std::unordered_map<const PayloadClient*, std::unordered_map<std::string, PendingObjectUpload>> registry_;
};

// Upload buffer bytes to the given URI using the provided Arrow filesystem.
// If fs is null, the filesystem is derived from the URI via FileSystemFromUri
// (picks up default AWS credential chain / env vars).
arrow::Status UploadToObjectPath(const std::string& upload_uri, const std::shared_ptr<arrow::Buffer>& buffer,
                                 const std::shared_ptr<arrow::fs::FileSystem>& fs) {
  std::string                            path;
  std::shared_ptr<arrow::fs::FileSystem> effective_fs;

  if (fs) {
    const auto scheme_end = upload_uri.find("://");
    path                  = (scheme_end != std::string::npos) ? upload_uri.substr(scheme_end + 3) : upload_uri;
    effective_fs          = fs;
  } else {
    if (upload_uri.starts_with("s3://") || upload_uri.starts_with("S3://")) {
      ARROW_RETURN_NOT_OK(arrow::fs::EnsureS3Initialized());
    }
    // FromUriOrPath, not FromUri: a local or NFS-backed object tier hands out
    // a plain path, which FileSystemFromUri rejects with "URI has empty
    // scheme". Every upload to one failed unless the caller injected a
    // filesystem.
    ARROW_ASSIGN_OR_RAISE(effective_fs, arrow::fs::FileSystemFromUriOrPath(upload_uri, &path));
  }

  ARROW_ASSIGN_OR_RAISE(auto out, effective_fs->OpenOutputStream(path));
  ARROW_RETURN_NOT_OK(out->Write(buffer->data(), buffer->size()));
  return out->Close();
}

bool IsImportedState(payload::manager::v1::PayloadState state) {
  return state == payload::manager::v1::PAYLOAD_STATE_DURABLE || state == payload::manager::v1::PAYLOAD_STATE_ACTIVE ||
         state == payload::manager::v1::PAYLOAD_STATE_SPILLING;
}

// Whether a failed ImportPayload certainly changed nothing, now or later.
// `known_not_imported`: the service has since said that the payload is not
// imported. That alone is not enough after, say, a timeout, because the call
// may still be running.
bool ImportWasRefused(grpc::StatusCode code, bool known_not_imported) {
  switch (code) {
    case grpc::StatusCode::NOT_FOUND:
    case grpc::StatusCode::INVALID_ARGUMENT:
    case grpc::StatusCode::PERMISSION_DENIED:
    case grpc::StatusCode::UNAUTHENTICATED:
    case grpc::StatusCode::UNIMPLEMENTED:
    case grpc::StatusCode::RESOURCE_EXHAUSTED:
      return true;
    case grpc::StatusCode::FAILED_PRECONDITION:
      // Also the answer when an earlier attempt at the same import succeeded.
      return known_not_imported;
    default:
      return false;
  }
}

// Best-effort delete of an already-uploaded object after a refused ImportPayload.
void BestEffortDeleteObject(const std::string& upload_uri, const std::shared_ptr<arrow::fs::FileSystem>& fs) {
  try {
    std::string                            path;
    std::shared_ptr<arrow::fs::FileSystem> effective_fs;
    if (fs) {
      const auto scheme_end = upload_uri.find("://");
      path                  = (scheme_end != std::string::npos) ? upload_uri.substr(scheme_end + 3) : upload_uri;
      effective_fs          = fs;
    } else {
      // As in UploadToObjectPath: S3 is initialised only for an s3:// URI.
      // This used to resolve a filesystem only when S3 initialised, so on an
      // Arrow built without S3 a local object store's orphan was never removed.
      if ((upload_uri.starts_with("s3://") || upload_uri.starts_with("S3://")) && !arrow::fs::EnsureS3Initialized().ok()) return;
      auto result = arrow::fs::FileSystemFromUriOrPath(upload_uri, &path); // see UploadToObjectPath
      if (!result.ok()) return;
      effective_fs = *result;
    }
    if (effective_fs) (void)effective_fs->DeleteFile(path);
  } catch (...) {
    // best-effort: cleanup of a failed upload must not mask the upload's own error
  }
}

// Validate a non-null channel before constructing stubs; returns the channel unchanged.
std::shared_ptr<grpc::Channel> RequireChannel(std::shared_ptr<grpc::Channel> channel) {
  ARROW_CHECK(channel != nullptr) << "PayloadClient: channel must not be null";
  return channel;
}

} // namespace

PayloadClient::PayloadClient(std::shared_ptr<grpc::Channel> channel, std::chrono::milliseconds rpc_timeout)
    : catalog_stub_(payload::manager::v1::PayloadCatalogService::NewStub(RequireChannel(channel))),
      data_stub_(payload::manager::v1::PayloadDataService::NewStub(channel)),
      admin_stub_(payload::manager::v1::PayloadAdminService::NewStub(channel)),
      stream_stub_(payload::manager::v1::PayloadStreamService::NewStub(channel)),
      ring_stub_(payload::manager::v1::PayloadRingService::NewStub(std::move(channel))),
      rpc_timeout_(rpc_timeout) {
}

PayloadClient::PayloadClient(std::shared_ptr<grpc::Channel> channel, std::shared_ptr<arrow::fs::FileSystem> object_fs,
                             std::chrono::milliseconds rpc_timeout)
    : catalog_stub_(payload::manager::v1::PayloadCatalogService::NewStub(RequireChannel(channel))),
      data_stub_(payload::manager::v1::PayloadDataService::NewStub(channel)),
      admin_stub_(payload::manager::v1::PayloadAdminService::NewStub(channel)),
      stream_stub_(payload::manager::v1::PayloadStreamService::NewStub(channel)),
      ring_stub_(payload::manager::v1::PayloadRingService::NewStub(std::move(channel))),
      object_fs_(std::move(object_fs)),
      rpc_timeout_(rpc_timeout) {
}

PayloadClient::~PayloadClient() {
  PendingObjectRegistry::Instance().DrainClient(this);
}

PayloadClient::PayloadClient(PayloadClient&& other) noexcept
    : catalog_stub_(std::move(other.catalog_stub_)),
      data_stub_(std::move(other.data_stub_)),
      admin_stub_(std::move(other.admin_stub_)),
      stream_stub_(std::move(other.stream_stub_)),
      ring_stub_(std::move(other.ring_stub_)),
      object_fs_(std::move(other.object_fs_)),
      rpc_timeout_(other.rpc_timeout_) {
  PendingObjectRegistry::Instance().Rekey(&other, this);
}

PayloadClient& PayloadClient::operator=(PayloadClient&& other) noexcept {
  if (this != &other) {
    PendingObjectRegistry::Instance().DrainClient(this);
    catalog_stub_ = std::move(other.catalog_stub_);
    data_stub_    = std::move(other.data_stub_);
    admin_stub_   = std::move(other.admin_stub_);
    stream_stub_  = std::move(other.stream_stub_);
    ring_stub_    = std::move(other.ring_stub_);
    object_fs_    = std::move(other.object_fs_);
    rpc_timeout_  = other.rpc_timeout_;
    PendingObjectRegistry::Instance().Rekey(&other, this);
  }
  return *this;
}

std::unique_ptr<grpc::ClientContext> PayloadClient::MakeContext() const {
  auto ctx = MakeStreamContext();
  if (rpc_timeout_.count() > 0) {
    ctx->set_deadline(std::chrono::system_clock::now() + rpc_timeout_);
  }
  return ctx;
}

std::unique_ptr<grpc::ClientContext> PayloadClient::MakeStreamContext() const {
  auto ctx = std::make_unique<grpc::ClientContext>();
  InjectTraceContext(*ctx);
  return ctx;
}

arrow::Result<PayloadClient::WritablePayload> PayloadClient::AllocateWritableBuffer(uint64_t size_bytes, payload::manager::v1::Tier preferred_tier,
                                                                                    uint64_t ttl_ms, bool no_evict,
                                                                                    const std::map<std::string, std::string>& labels) const {
  payload::manager::v1::AllocatePayloadRequest req;
  req.set_size_bytes(size_bytes);
  req.set_preferred_tier(preferred_tier);
  req.set_ttl_ms(ttl_ms);
  req.set_no_evict(no_evict);
  req.mutable_labels()->insert(labels.begin(), labels.end());

  payload::manager::v1::AllocatePayloadResponse resp;
  auto                                          ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->AllocatePayload(ctx.get(), req, &resp), "AllocatePayload"));

  if (!resp.object_upload_path().empty()) {
    // Object-tier: allocate a local heap buffer; the caller writes into it.
    // CommitPayload will upload bytes to object_upload_path then call ImportPayload.
    std::vector<uint8_t> data(size_bytes, 0);
    auto                 owned_buf = std::make_shared<VectorOwningMutableBuffer>(std::move(data));
    const auto           uuid_hex  = UuidBytesToHex(resp.payload_descriptor().payload_id().value());
    PendingObjectRegistry::Instance().Insert(this, uuid_hex, PendingObjectUpload{resp.object_upload_path(), owned_buf});
    return WritablePayload{resp.payload_descriptor(), std::move(owned_buf)};
  }

  auto buffer = [&]() -> arrow::Result<std::shared_ptr<arrow::MutableBuffer>> {
    ARROW_RETURN_NOT_OK(ValidateHasLocation(resp.payload_descriptor()));
    return OpenMutableBuffer(resp.payload_descriptor());
  }();
  if (!buffer.ok()) {
    // The caller never learns the id, so nobody else can delete the payload:
    // it would stay ALLOCATED and hold its space in the tier, and a producer
    // that retries fills the tier that way. Best effort; the error returned
    // is the one that stopped the allocation.
    payload::manager::v1::DeleteRequest del;
    *del.mutable_id() = resp.payload_descriptor().payload_id();
    del.set_force(true);
    (void)Delete(del);
    return buffer.status();
  }
  return WritablePayload{resp.payload_descriptor(), *std::move(buffer)};
}

arrow::Result<payload::manager::v1::PayloadID> PayloadClient::PayloadIdFromUuid(std::string_view uuid) {
  payload::manager::v1::PayloadID id;
  ARROW_RETURN_NOT_OK(SetPayloadIdFromUuid(uuid, &id));
  return id;
}

std::string PayloadClient::UuidBytesToHex(std::string_view bytes) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string           hex;
  hex.reserve(bytes.size() * 2);
  for (unsigned char c : bytes) {
    hex.push_back(kHex[c >> 4]);
    hex.push_back(kHex[c & 0x0fu]);
  }
  return hex;
}

arrow::Status PayloadClient::ValidatePayloadId(const payload::manager::v1::PayloadID& payload_id) {
  return ValidatePayloadIdValue(payload_id);
}

arrow::Status PayloadClient::CommitPayload(const payload::manager::v1::PayloadID& payload_id) const {
  ARROW_RETURN_NOT_OK(ValidatePayloadIdValue(payload_id));

  const auto uuid_hex = UuidBytesToHex(payload_id.value());
  auto       pending  = PendingObjectRegistry::Instance().Pop(this, uuid_hex);

  if (pending.has_value()) {
    // Phase 1: upload bytes directly to object storage — no bytes via gRPC.
    ARROW_RETURN_NOT_OK(UploadToObjectPath(pending->upload_path, pending->buffer, object_fs_));

    // Phase 2: transfer ownership to the manager.
    payload::manager::v1::ImportPayloadRequest import_req;
    *import_req.mutable_id() = payload_id;
    import_req.set_size_bytes(static_cast<uint64_t>(pending->buffer->size()));

    payload::manager::v1::ImportPayloadResponse import_resp;
    auto                                        import_ctx = MakeContext();

    const auto rpc_status = catalog_stub_->ImportPayload(import_ctx.get(), import_req, &import_resp);
    if (rpc_status.ok()) return arrow::Status::OK();

    // The service may have imported the payload although the call failed: the
    // reply was lost, or came after the deadline. So ask, and delete the
    // object only when the import certainly did not happen. Deleting it
    // otherwise left a DURABLE payload with no bytes.
    const auto resolved = Resolve(payload_id);
    if (resolved.ok() && IsImportedState(resolved->payload_descriptor().state())) return arrow::Status::OK();
    if (ImportWasRefused(rpc_status.error_code(), resolved.ok() || resolved.status().IsKeyError())) {
      BestEffortDeleteObject(pending->upload_path, object_fs_);
    }
    return GrpcToArrow(rpc_status, "ImportPayload");
  }

  // Normal path for RAM / DISK / GPU payloads.
  payload::manager::v1::CommitPayloadRequest req;
  *req.mutable_id() = payload_id;

  payload::manager::v1::CommitPayloadResponse resp;
  auto                                        ctx = MakeContext();
  return GrpcToArrow(catalog_stub_->CommitPayload(ctx.get(), req, &resp), "CommitPayload");
}

arrow::Result<payload::manager::v1::ResolveSnapshotResponse> PayloadClient::Resolve(const payload::manager::v1::PayloadID& payload_id) const {
  payload::manager::v1::ResolveSnapshotRequest request;
  ARROW_RETURN_NOT_OK(ValidatePayloadIdValue(payload_id));
  *request.mutable_id() = payload_id;

  payload::manager::v1::ResolveSnapshotResponse response;
  auto                                          ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(data_stub_->ResolveSnapshot(ctx.get(), request, &response), "ResolveSnapshot"));
  return response;
}

arrow::Result<PayloadClient::ReadablePayload> PayloadClient::AcquireReadableBuffer(const payload::manager::v1::PayloadID& payload_id,
                                                                                   payload::manager::v1::Tier             min_tier,
                                                                                   payload::manager::v1::PromotionPolicy  promotion_policy,
                                                                                   uint64_t min_lease_duration_ms) const {
  payload::manager::v1::AcquireReadLeaseRequest req;
  ARROW_RETURN_NOT_OK(ValidatePayloadIdValue(payload_id));
  *req.mutable_id() = payload_id;
  req.set_min_tier(min_tier);
  req.set_promotion_policy(promotion_policy);
  req.set_min_lease_duration_ms(min_lease_duration_ms);
  req.set_mode(payload::manager::v1::LEASE_MODE_READ);

  payload::manager::v1::AcquireReadLeaseResponse resp;
  auto                                           ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(data_stub_->AcquireReadLease(ctx.get(), req, &resp), "AcquireReadLease"));

  // From here the lease exists on the service: every failure releases it.
  auto buffer = [&]() -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    ARROW_RETURN_NOT_OK(ValidateHasLocation(resp.payload_descriptor()));
    return OpenReadableBuffer(resp.payload_descriptor());
  }();
  if (!buffer.ok()) {
    // The caller never learns the lease id, so nobody else can release it.
    (void)Release(resp.lease_id());
    return buffer.status();
  }
  return ReadablePayload{resp.payload_descriptor(), resp.lease_id(), *std::move(buffer), resp.lease_expires_at()};
}

arrow::Status PayloadClient::Release(const payload::manager::v1::LeaseID& lease_id) const {
  payload::manager::v1::ReleaseLeaseRequest req;
  *req.mutable_lease_id() = lease_id;

  google::protobuf::Empty resp;
  auto                    ctx = MakeContext();
  return GrpcToArrow(data_stub_->ReleaseLease(ctx.get(), req, &resp), "ReleaseLease");
}

arrow::Result<payload::manager::v1::PromoteResponse> PayloadClient::Promote(const payload::manager::v1::PromoteRequest& request) const {
  payload::manager::v1::PromoteResponse response;
  auto                                  ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->Promote(ctx.get(), request, &response), "Promote"));
  return response;
}

arrow::Result<payload::manager::v1::SpillResponse> PayloadClient::Spill(const payload::manager::v1::SpillRequest& request) const {
  payload::manager::v1::SpillResponse response;
  auto                                ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->Spill(ctx.get(), request, &response), "Spill"));
  return response;
}

arrow::Status PayloadClient::Prefetch(const payload::manager::v1::PrefetchRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(catalog_stub_->Prefetch(ctx.get(), request, &response), "Prefetch");
}

arrow::Status PayloadClient::Pin(const payload::manager::v1::PinRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(catalog_stub_->Pin(ctx.get(), request, &response), "Pin");
}

arrow::Status PayloadClient::Unpin(const payload::manager::v1::UnpinRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(catalog_stub_->Unpin(ctx.get(), request, &response), "Unpin");
}

arrow::Status PayloadClient::Delete(const payload::manager::v1::DeleteRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx    = MakeContext();
  auto                    status = GrpcToArrow(catalog_stub_->Delete(ctx.get(), request, &response), "Delete");
  // An object-tier allocation deleted before CommitPayload: its staged upload
  // buffer is never sent now, and was held until this client was destroyed.
  if (status.ok() && ValidatePayloadIdValue(request.id()).ok()) {
    (void)PendingObjectRegistry::Instance().Pop(this, UuidBytesToHex(request.id().value()));
  }
  return status;
}

arrow::Status PayloadClient::AddLineage(const payload::manager::v1::AddLineageRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(catalog_stub_->AddLineage(ctx.get(), request, &response), "AddLineage");
}

arrow::Result<payload::manager::v1::GetLineageResponse> PayloadClient::GetLineage(const payload::manager::v1::GetLineageRequest& request) const {
  payload::manager::v1::GetLineageResponse response;
  auto                                     ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->GetLineage(ctx.get(), request, &response), "GetLineage"));
  return response;
}

arrow::Result<payload::manager::v1::UpdatePayloadMetadataResponse> PayloadClient::UpdatePayloadMetadata(
    const payload::manager::v1::UpdatePayloadMetadataRequest& request) const {
  payload::manager::v1::UpdatePayloadMetadataResponse response;
  auto                                                ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->UpdatePayloadMetadata(ctx.get(), request, &response), "UpdatePayloadMetadata"));
  return response;
}

arrow::Result<payload::manager::v1::AppendPayloadMetadataEventResponse> PayloadClient::AppendPayloadMetadataEvent(
    const payload::manager::v1::AppendPayloadMetadataEventRequest& request) const {
  payload::manager::v1::AppendPayloadMetadataEventResponse response;
  auto                                                     ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->AppendPayloadMetadataEvent(ctx.get(), request, &response), "AppendPayloadMetadataEvent"));
  return response;
}

arrow::Result<payload::manager::v1::ListPayloadsResponse> PayloadClient::ListPayloads(
    const payload::manager::v1::ListPayloadsRequest& request) const {
  payload::manager::v1::ListPayloadsResponse response;
  auto                                       ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->ListPayloads(ctx.get(), request, &response), "ListPayloads"));
  return response;
}

arrow::Result<payload::manager::v1::UpdatePayloadLabelsResponse> PayloadClient::UpdatePayloadLabels(
    const payload::manager::v1::UpdatePayloadLabelsRequest& request) const {
  payload::manager::v1::UpdatePayloadLabelsResponse response;
  auto                                              ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(catalog_stub_->UpdatePayloadLabels(ctx.get(), request, &response), "UpdatePayloadLabels"));
  return response;
}

arrow::Result<payload::manager::v1::StatsResponse> PayloadClient::Stats(const payload::manager::v1::StatsRequest& request) const {
  payload::manager::v1::StatsResponse response;
  auto                                ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(admin_stub_->Stats(ctx.get(), request, &response), "Stats"));
  return response;
}

arrow::Status PayloadClient::CreateStream(const payload::manager::v1::CreateStreamRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(stream_stub_->CreateStream(ctx.get(), request, &response), "CreateStream");
}

arrow::Status PayloadClient::DeleteStream(const payload::manager::v1::DeleteStreamRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(stream_stub_->DeleteStream(ctx.get(), request, &response), "DeleteStream");
}

arrow::Result<payload::manager::v1::AppendResponse> PayloadClient::Append(const payload::manager::v1::AppendRequest& request) const {
  payload::manager::v1::AppendResponse response;
  auto                                 ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(stream_stub_->Append(ctx.get(), request, &response), "Append"));
  return response;
}

arrow::Result<payload::manager::v1::ReadResponse> PayloadClient::Read(const payload::manager::v1::ReadRequest& request) const {
  payload::manager::v1::ReadResponse response;
  auto                               ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(stream_stub_->Read(ctx.get(), request, &response), "Read"));
  return response;
}

PayloadClient::SubscribeHandle PayloadClient::Subscribe(const payload::manager::v1::SubscribeRequest& request) const {
  // Not MakeContext: rpc_timeout is the deadline of a unary call, and on a
  // subscription it would end the stream with DEADLINE_EXCEEDED that long
  // after it began. Set one on the handle's context to bound a stream.
  auto ctx    = MakeStreamContext();
  auto reader = stream_stub_->Subscribe(ctx.get(), request);
  return SubscribeHandle{std::move(ctx), std::move(reader)};
}

arrow::Status PayloadClient::Commit(const payload::manager::v1::CommitRequest& request) const {
  google::protobuf::Empty response;
  auto                    ctx = MakeContext();
  return GrpcToArrow(stream_stub_->Commit(ctx.get(), request, &response), "Commit");
}

arrow::Result<payload::manager::v1::GetCommittedResponse> PayloadClient::GetCommitted(
    const payload::manager::v1::GetCommittedRequest& request) const {
  payload::manager::v1::GetCommittedResponse response;
  auto                                       ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(stream_stub_->GetCommitted(ctx.get(), request, &response), "GetCommitted"));
  return response;
}

arrow::Result<payload::manager::v1::GetRangeResponse> PayloadClient::GetRange(const payload::manager::v1::GetRangeRequest& request) const {
  payload::manager::v1::GetRangeResponse response;
  auto                                   ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(stream_stub_->GetRange(ctx.get(), request, &response), "GetRange"));
  return response;
}

arrow::Result<std::shared_ptr<arrow::MutableBuffer>> PayloadClient::OpenMutableBuffer(
    const payload::manager::v1::PayloadDescriptor& descriptor) const {
  ARROW_ASSIGN_OR_RAISE(auto length, DescriptorLengthBytes(descriptor));

  if (descriptor.has_gpu()) {
#if PAYLOAD_CLIENT_ARROW_CUDA
    ARROW_ASSIGN_OR_RAISE(auto cuda_buffer, OpenCudaIpcBuffer(descriptor));
    return std::make_shared<MutableCudaIpcBuffer>(std::move(cuda_buffer));
#else
    return arrow::Status::NotImplemented(
        "Payload descriptor tier GPU is not available because this client was built without CUDA support "
        "(PAYLOAD_CLIENT_ARROW_CUDA=0)");
#endif
  }

  if (descriptor.has_ram()) {
    ARROW_ASSIGN_OR_RAISE(int fd, OpenShm(descriptor.ram().shm_name(), true));
    // The service creates the shm segment but defers sizing to the first writer.
    if (ftruncate(fd, static_cast<off_t>(length)) != 0) {
      close(fd);
      return ErrnoToArrow("ftruncate", descriptor.ram().shm_name());
    }
    return MMapMutable(fd, 0, length);
  }

  if (descriptor.has_disk()) {
    // No O_CREAT: the service made the file. One that is missing here means the
    // disk tier's root is not mounted at the same path, and creating it would
    // commit a payload whose bytes went somewhere else.
    int fd = open(descriptor.disk().path().c_str(), O_RDWR);
    if (fd < 0) return ErrnoToArrow("open", descriptor.disk().path());

    const uint64_t end = descriptor.disk().offset_bytes() + length;
    if (ftruncate(fd, static_cast<off_t>(end)) != 0) {
      close(fd);
      return ErrnoToArrow("ftruncate", descriptor.disk().path());
    }
    return MMapMutable(fd, descriptor.disk().offset_bytes(), length);
  }

  return arrow::Status::NotImplemented("Writable Arrow buffer for tier ", payload::manager::v1::Tier_Name(descriptor.tier()),
                                       " is not supported in C++ client");
}

arrow::Result<std::shared_ptr<arrow::Buffer>> PayloadClient::OpenReadableBuffer(const payload::manager::v1::PayloadDescriptor& descriptor) const {
  ARROW_ASSIGN_OR_RAISE(auto length, DescriptorLengthBytes(descriptor));

  if (descriptor.has_gpu()) {
#if PAYLOAD_CLIENT_ARROW_CUDA
    ARROW_ASSIGN_OR_RAISE(auto cuda_buffer, OpenCudaIpcBuffer(descriptor));
    return std::static_pointer_cast<arrow::Buffer>(std::move(cuda_buffer));
#else
    return arrow::Status::NotImplemented(
        "Payload descriptor tier GPU is not available because this client was built without CUDA support "
        "(PAYLOAD_CLIENT_ARROW_CUDA=0)");
#endif
  }

  if (descriptor.has_ram()) {
    ARROW_ASSIGN_OR_RAISE(int fd, OpenShm(descriptor.ram().shm_name(), false));
    return MMapReadOnly(fd, 0, length);
  }

  if (descriptor.has_disk() && descriptor.tier() == payload::manager::v1::TIER_OBJECT) {
    return ReadObjectUri(descriptor.disk().path(), length, object_fs_);
  }

  if (descriptor.has_disk()) {
    int fd = open(descriptor.disk().path().c_str(), O_RDONLY);
    if (fd < 0) return ErrnoToArrow("open", descriptor.disk().path());
    return MMapReadOnly(fd, descriptor.disk().offset_bytes(), length);
  }

  return arrow::Status::NotImplemented("Readable Arrow buffer for tier ", payload::manager::v1::Tier_Name(descriptor.tier()),
                                       " is not supported in C++ client");
}

arrow::Status PayloadClient::ValidateHasLocation(const payload::manager::v1::PayloadDescriptor& descriptor) {
  if (descriptor.has_ram() || descriptor.has_disk()) return arrow::Status::OK();

  if (descriptor.has_gpu()) {
#if PAYLOAD_CLIENT_ARROW_CUDA
    return arrow::Status::OK();
#else
    return arrow::Status::Invalid(
        "payload descriptor requested GPU tier, but this client was built without CUDA support "
        "(PAYLOAD_CLIENT_ARROW_CUDA=0)");
#endif
  }

  return arrow::Status::Invalid("payload descriptor is missing location for tier ", payload::manager::v1::Tier_Name(descriptor.tier()));
}

arrow::Result<uint64_t> PayloadClient::DescriptorLengthBytes(const payload::manager::v1::PayloadDescriptor& descriptor) {
  if (descriptor.has_gpu()) return descriptor.gpu().length_bytes();
  if (descriptor.has_ram()) return descriptor.ram().length_bytes();
  if (descriptor.has_disk()) return descriptor.disk().length_bytes();
  return arrow::Status::Invalid("payload descriptor has no location for tier ", payload::manager::v1::Tier_Name(descriptor.tier()));
}

// ---------------------------------------------------------------------------
// Ring tier (TIER_RAM_RING)
// ---------------------------------------------------------------------------

arrow::Result<payload::manager::v1::MapRingResponse> PayloadClient::MapRing(const std::string& ring_id) const {
  payload::manager::v1::MapRingRequest req;
  req.set_ring_id(ring_id);
  payload::manager::v1::MapRingResponse resp;
  auto                                  ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(ring_stub_->MapRing(ctx.get(), req, &resp), "MapRing"));
  return resp;
}

arrow::Result<payload::manager::v1::AcquireRingSlotResponse> PayloadClient::AcquireRingSlot(const std::string& ring_id) const {
  payload::manager::v1::AcquireRingSlotRequest req;
  req.set_ring_id(ring_id);
  payload::manager::v1::AcquireRingSlotResponse resp;
  auto                                          ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(ring_stub_->AcquireRingSlot(ctx.get(), req, &resp), "AcquireRingSlot"));
  return resp;
}

arrow::Status PayloadClient::CommitRingSlot(const std::string& ring_id, uint32_t slot_idx, uint64_t generation, uint64_t size_bytes) const {
  payload::manager::v1::CommitRingSlotRequest req;
  req.set_ring_id(ring_id);
  req.set_slot_idx(slot_idx);
  req.set_generation(generation);
  req.set_size_bytes(size_bytes);
  payload::manager::v1::CommitRingSlotResponse resp;
  auto                                         ctx = MakeContext();
  return GrpcToArrow(ring_stub_->CommitRingSlot(ctx.get(), req, &resp), "CommitRingSlot");
}

arrow::Result<payload::manager::v1::LeaseRingSlotResponse> PayloadClient::LeaseRingSlot(const std::string& ring_id, uint32_t slot_idx,
                                                                                        uint64_t generation) const {
  payload::manager::v1::LeaseRingSlotRequest req;
  req.set_ring_id(ring_id);
  req.set_slot_idx(slot_idx);
  req.set_generation(generation);
  payload::manager::v1::LeaseRingSlotResponse resp;
  auto                                        ctx = MakeContext();
  ARROW_RETURN_NOT_OK(GrpcToArrow(ring_stub_->LeaseRingSlot(ctx.get(), req, &resp), "LeaseRingSlot"));
  return resp;
}

arrow::Status PayloadClient::ReleaseRingSlot(const std::string& lease_id) const {
  payload::manager::v1::ReleaseRingSlotRequest req;
  req.set_lease_id(lease_id);
  google::protobuf::Empty resp;
  auto                    ctx = MakeContext();
  return GrpcToArrow(ring_stub_->ReleaseRingSlot(ctx.get(), req, &resp), "ReleaseRingSlot");
}

} // namespace payload::manager::client
