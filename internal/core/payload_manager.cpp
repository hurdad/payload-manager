#include "payload_manager.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <mutex>
#include <stdexcept>

#include "internal/core/placement_engine.hpp"
#include "internal/db/api/result.hpp"
#include "internal/db/model/payload_record.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/storage/disk/disk_arrow_store.hpp"
#include "internal/storage/object/object_arrow_store.hpp"
#include "internal/storage/ram/ram_arrow_store.hpp"
#include "internal/storage/storage_backend.hpp"
#include "payload/manager/catalog/v1/archive_metadata.pb.h"
#include "payload/manager/core/v1/policy.pb.h"
#if PAYLOAD_MANAGER_ARROW_CUDA
#include "internal/storage/gpu/cuda_arrow_store.hpp"
#endif
#include "internal/metadata/metadata_cache.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/tier_name.hpp"
#include "internal/util/time.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::core {

using namespace payload::manager::v1;

namespace {

std::string_view TierName(Tier tier) {
  return payload::util::TierShortName(tier);
}

} // namespace

uint64_t PayloadManager::TierLimit(Tier tier) const {
  if (!pressure_state_) {
    return std::numeric_limits<uint64_t>::max();
  }
  switch (tier) {
    case TIER_RAM:
      return pressure_state_->ram_limit;
    case TIER_GPU:
      return pressure_state_->gpu_limit;
    case TIER_DISK_HOT:
      return pressure_state_->disk_hot_limit;
    case TIER_DISK_COLD:
      return pressure_state_->disk_cold_limit;
    default:
      // TIER_OBJECT is remote and TIER_VOID discards, so neither is capped here.
      return std::numeric_limits<uint64_t>::max();
  }
}

PayloadManager::TierReservation PayloadManager::ReserveTierBytes(Tier tier, uint64_t size_bytes, std::string_view operation) {
  const uint64_t limit          = TierLimit(tier);
  const bool     is_allocation  = operation == "allocate payload";
  const auto     record_refusal = [&] {
    if (is_allocation) payload::observability::Metrics::Instance().RecordAllocationFailure(TierName(tier));
  };

  // Live free space, where the backend can report it. The configured cap only
  // bounds what this process has handed out; another container sharing the same
  // /dev/shm, or a leaked mapping, consumes it invisibly. Without this a
  // correctly-configured tier can still overcommit the medium, and the producer
  // finds out as SIGBUS on first write.
  //
  // Deliberately outside the tier_bytes_ lock: the backend caches the syscall,
  // but there is no reason to hold a hot mutex across it.
  if (const auto storage_it = storage_.find(tier); storage_it != storage_.end() && storage_it->second) {
    if (const auto available = storage_it->second->AvailableBytes(); available.has_value() && *available < size_bytes) {
      record_refusal();
      throw payload::util::ResourceExhausted(std::string(operation) + ": " + std::string(TierName(tier)) + " tier has only " +
                                             std::to_string(*available) + " bytes free on the underlying medium, " + std::to_string(size_bytes) +
                                             " requested (something outside this service may be consuming it)");
    }
  }

  {
    std::lock_guard<std::mutex> lock(tier_bytes_guard_);
    auto&                       current = tier_bytes_[static_cast<int>(tier)];

    // Compare as limit-current to avoid overflowing on current+size_bytes.
    if (limit != std::numeric_limits<uint64_t>::max() && (current > limit || size_bytes > limit - current)) {
      record_refusal();
      throw payload::util::ResourceExhausted(std::string(operation) + ": " + std::string(TierName(tier)) + " tier is full (" +
                                             std::to_string(current) + " + " + std::to_string(size_bytes) +
                                             " bytes would exceed the configured capacity of " + std::to_string(limit) + " bytes)");
    }
    current += size_bytes;
  }

  return TierReservation(this, tier, size_bytes);
}

void PayloadManager::UpdateTierBytes(Tier tier, int64_t delta) {
  uint64_t bytes = 0;
  {
    std::lock_guard<std::mutex> lock(tier_bytes_guard_);
    auto&                       val = tier_bytes_[static_cast<int>(tier)];
    if (delta < 0 && static_cast<uint64_t>(-delta) > val) {
      PAYLOAD_LOG_ERROR(
          "tier byte accounting underflow: programming error — UpdateTierBytes called with "
          "delta that exceeds current total; clamping to 0. This indicates a missed Allocate "
          "accounting call.",
          {payload::observability::StringField("tier", TierName(tier)), payload::observability::IntField("delta", delta),
           payload::observability::IntField("current", static_cast<int64_t>(val))});
      val = 0;
    } else {
      val = static_cast<uint64_t>(static_cast<int64_t>(val) + delta);
    }
    bytes = val;
  }
  payload::observability::Metrics::Instance().SetTierOccupancyBytes(TierName(tier), bytes);
}

void PayloadManager::UpdateTierCount(Tier tier, int64_t delta) {
  uint64_t count = 0;
  {
    std::lock_guard<std::mutex> lock(tier_count_guard_);
    auto&                       val = tier_count_[static_cast<int>(tier)];
    if (delta < 0 && static_cast<uint64_t>(-delta) > val) {
      PAYLOAD_LOG_ERROR(
          "tier count accounting underflow: programming error — UpdateTierCount called with "
          "delta that exceeds current total; clamping to 0. This indicates a missed Allocate "
          "accounting call.",
          {payload::observability::StringField("tier", TierName(tier)), payload::observability::IntField("delta", delta),
           payload::observability::IntField("current", static_cast<int64_t>(val))});
      val = 0;
    } else {
      val = static_cast<uint64_t>(static_cast<int64_t>(val) + delta);
    }
    count = val;
  }
  payload::observability::Metrics::Instance().SetTierPayloadCount(TierName(tier), count);
}

namespace {

bool IsDurableTier(Tier tier) {
  return tier == TIER_DISK_HOT || tier == TIER_DISK_COLD || tier == TIER_OBJECT;
  // TIER_VOID is explicitly not durable: payloads are deleted on eviction.
}

payload::manager::catalog::v1::PayloadArchiveMetadata BuildSidecar(const PayloadDescriptor& descriptor) {
  payload::manager::catalog::v1::PayloadArchiveMetadata meta;
  *meta.mutable_uuid() = descriptor.payload_id();
  meta.set_metadata_version(1);
  *meta.mutable_archived_at() = payload::util::ToProto(payload::util::Now());
  // A payload spilled to disk or object storage keeps its labels with it.
  meta.mutable_tags()->insert(descriptor.labels().begin(), descriptor.labels().end());
  *meta.mutable_payload_descriptor() = descriptor;
  return meta;
}

bool IsReadableState(PayloadState state) {
  return state == PAYLOAD_STATE_ACTIVE || state == PAYLOAD_STATE_SPILLING || state == PAYLOAD_STATE_DURABLE;
}

// Whether a store holds bytes for a payload, for the startup reconciliation.
// kUnknown when the probe itself failed: nothing is removed on a guess.
enum class Presence { kPresent, kAbsent, kUnknown };

Presence ProbeBytes(payload::storage::StorageBackend& backend, const PayloadID& id) {
  try {
    // The two local stores are asked by name: neither probe maps or reads
    // anything, and "no such segment/file" is told apart from an error.
    if (const auto* ram = dynamic_cast<const payload::storage::RamArrowStore*>(&backend)) {
      const int fd = shm_open(ram->ShmName(id).c_str(), O_RDONLY | O_CLOEXEC, 0);
      if (fd >= 0) {
        close(fd);
        return Presence::kPresent;
      }
      return errno == ENOENT ? Presence::kAbsent : Presence::kUnknown;
    }
    if (const auto* disk = dynamic_cast<const payload::storage::DiskArrowStore*>(&backend)) {
      std::error_code ec;
      const bool      exists = std::filesystem::exists(disk->PayloadFile(id), ec);
      if (ec) return Presence::kUnknown;
      return exists ? Presence::kPresent : Presence::kAbsent;
    }
    return backend.StoredSize(id).has_value() ? Presence::kPresent : Presence::kAbsent;
  } catch (const std::exception&) {
    return Presence::kUnknown;
  }
}

constexpr Tier kLocalTiers[] = {TIER_RAM, TIER_DISK_HOT, TIER_DISK_COLD};

void ThrowIfDbError(const payload::db::Result& result, const std::string& context) {
  if (result) {
    return;
  }

  const auto message = result.message.empty() ? context : context + ": " + result.message;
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

db::model::PayloadRecord ToPayloadRecord(const PayloadDescriptor& descriptor) {
  db::model::PayloadRecord record;
  record.id      = payload::util::FromProto(descriptor.payload_id());
  record.tier    = descriptor.tier();
  record.state   = descriptor.state();
  record.version = descriptor.version();
  record.labels.insert(descriptor.labels().begin(), descriptor.labels().end());
  if (descriptor.has_ram()) {
    record.size_bytes = descriptor.ram().length_bytes();
  } else if (descriptor.has_gpu()) {
    record.size_bytes = descriptor.gpu().length_bytes();
  } else if (descriptor.has_disk()) {
    record.size_bytes = descriptor.disk().length_bytes();
  } else {
    record.size_bytes = 0;
  }
  return record;
}

PayloadDescriptor ToPayloadDescriptor(const db::model::PayloadRecord& record, const std::string& shm_prefix) {
  PayloadDescriptor descriptor;
  *descriptor.mutable_payload_id() = payload::util::ToProto(record.id);
  descriptor.set_tier(record.tier);
  descriptor.set_state(record.state);
  descriptor.set_version(record.version);
  descriptor.mutable_labels()->insert(record.labels.begin(), record.labels.end());
  if (record.size_bytes > 0) {
    switch (record.tier) {
      case TIER_GPU: {
        GpuLocation gpu;
        gpu.set_device_id(0);
        gpu.set_length_bytes(record.size_bytes);
        *descriptor.mutable_gpu() = gpu;
        break;
      }
      case TIER_DISK_HOT:
      case TIER_DISK_COLD:
      case TIER_OBJECT: {
        // All three are path-addressed and share DiskLocation; the descriptor's
        // tier field is what distinguishes them. Omitting TIER_DISK_COLD here
        // would drop it into the RAM default below and describe a cold payload
        // as shm-resident.
        DiskLocation disk;
        disk.set_path(payload::util::ToString(record.id) + ".bin");
        disk.set_offset_bytes(0);
        disk.set_length_bytes(record.size_bytes);
        *descriptor.mutable_disk() = disk;
        break;
      }
      case TIER_RAM:
      default: {
        RamLocation ram;
        ram.set_length_bytes(record.size_bytes);
        ram.set_slab_id(0);
        ram.set_block_index(0);
        ram.set_shm_name(payload::storage::RamArrowStore::ShmName(payload::util::ToProto(record.id), shm_prefix));
        *descriptor.mutable_ram() = ram;
        break;
      }
    }
  }
  return descriptor;
}

} // namespace

PayloadManager::PayloadManager(payload::storage::StorageFactory::TierMap storage, std::shared_ptr<payload::lease::LeaseManager> lease_mgr,
                               std::shared_ptr<payload::db::Repository> repository, std::shared_ptr<payload::metadata::MetadataCache> metadata_cache)
    : storage_(std::move(storage)), lease_mgr_(std::move(lease_mgr)), repository_(std::move(repository)), metadata_cache_(std::move(metadata_cache)) {
  // Cache the shm prefix from the RAM backend so descriptor building is consistent.
  const auto ram_it = storage_.find(TIER_RAM);
  if (ram_it != storage_.end() && ram_it->second) {
    if (auto* ram = dynamic_cast<payload::storage::RamArrowStore*>(ram_it->second.get())) {
      shm_prefix_ = ram->GetShmPrefix();
    }
  }
}

payload::util::UUID PayloadManager::Key(const PayloadID& id) {
  if (id.value().size() != 16) {
    throw payload::util::NotFound("payload not found; invalid or missing payload id");
  }
  return payload::util::FromProto(id);
}

// Callers MUST keep the returned shared_ptr alive for as long as they hold the
// lock, i.e. `auto m = PayloadMutex(id); std::unique_lock lk(*m);` and never
// `std::unique_lock lk(*PayloadMutex(id));`. In the second form the temporary
// shared_ptr dies at the end of the full-expression, leaving the map as sole
// owner — and Delete erases the map entry once the payload is gone. A thread
// blocked in lock() on a mutex whose only owner was just erased is waiting
// inside a destroyed object. Holding the shared_ptr keeps the refcount above
// zero for exactly the window the lock is held, so the erase merely drops the
// map's reference and the mutex outlives its last waiter.
size_t PayloadManager::TrackedPayloadMutexCount() const {
  std::lock_guard<std::mutex> lock(payload_mutexes_guard_);
  return payload_mutexes_.size();
}

PayloadManager::PayloadMutexHandle PayloadManager::PayloadMutex(const PayloadID& id) {
  const auto                  key = Key(id);
  std::lock_guard<std::mutex> lock(payload_mutexes_guard_);
  auto&                       payload_mutex = payload_mutexes_[key];
  if (!payload_mutex) {
    payload_mutex = std::make_shared<std::shared_mutex>();
  }
  return PayloadMutexHandle(this, key, payload_mutex);
}

PayloadManager::DeletingMark::DeletingMark(PayloadManager* owner, payload::util::UUID key) : owner_(owner), key_(key) {
  std::lock_guard<std::mutex> lock(owner_->deleting_guard_);
  ++owner_->deleting_[key_];
}

PayloadManager::DeletingMark::~DeletingMark() {
  std::lock_guard<std::mutex> lock(owner_->deleting_guard_);
  const auto                  it = owner_->deleting_.find(key_);
  if (it != owner_->deleting_.end() && --it->second == 0) {
    owner_->deleting_.erase(it);
  }
}

void PayloadManager::ThrowIfDeleting(const PayloadID& id) const {
  std::lock_guard<std::mutex> lock(deleting_guard_);
  if (deleting_.count(Key(id)) != 0) {
    throw payload::util::NotFound("payload is being deleted");
  }
}

PayloadManager::ReadBack PayloadManager::ReadBackRecord(const PayloadID& id) {
  ReadBack out;
  try {
    auto tx    = repository_->Begin();
    out.record = repository_->GetPayload(*tx, Key(id));
    tx->Commit();
    out.readable = true;
  } catch (const std::exception& e) {
    PAYLOAD_LOG_WARN("could not read a payload's record back after a failed move; leaving both copies in place",
                     {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                      payload::observability::StringField("error", e.what())});
  }
  return out;
}

PayloadManager::PayloadMutexHandle::~PayloadMutexHandle() {
  if (owner_ == nullptr) {
    return; // moved from
  }
  std::lock_guard<std::mutex> lock(owner_->payload_mutexes_guard_);
  const auto                  it = owner_->payload_mutexes_.find(key_);
  // Two references means the map's and ours: nobody else holds or waits on
  // this mutex, so the entry can go. If Delete already erased it, or replaced
  // it after an erase, the pointers differ and there is nothing to do.
  if (it != owner_->payload_mutexes_.end() && it->second == mutex_ && mutex_.use_count() == 2) {
    owner_->payload_mutexes_.erase(it);
  }
  // Released under the guard, so the next holder's use_count() is exact.
  mutex_.reset();
}

bool PayloadManager::IsPinnedLocked(const payload::util::UUID& key, uint64_t now_ms) {
  const auto it = pins_.find(key);
  if (it == pins_.end()) {
    return false;
  }

  if (!it->second.expires_at_ms.has_value()) {
    return true;
  }

  if (*it->second.expires_at_ms > now_ms) {
    return true;
  }

  pins_.erase(it);
  return false;
}

bool PayloadManager::IsPinned(const PayloadID& id) {
  if (id.value().size() != 16) {
    return false;
  }
  std::lock_guard<std::mutex> lock(pins_guard_);
  return IsPinnedLocked(Key(id), payload::util::ToUnixMillis(payload::util::Now()));
}

void PayloadManager::SweepExpiredPins() {
  const uint64_t              now_ms = payload::util::ToUnixMillis(payload::util::Now());
  std::lock_guard<std::mutex> lock(pins_guard_);
  for (auto it = pins_.begin(); it != pins_.end();) {
    const auto& state = it->second;
    if (state.expires_at_ms.has_value() && *state.expires_at_ms <= now_ms) {
      it = pins_.erase(it);
    } else {
      ++it;
    }
  }
}

void PayloadManager::CacheSnapshot(const PayloadDescriptor& descriptor) {
  std::unique_lock lock(snapshot_cache_mutex_);
  snapshot_cache_[Key(descriptor.payload_id())] = descriptor;
}

void PayloadManager::PopulateLocation(PayloadDescriptor* descriptor) {
  if (!descriptor) {
    return;
  }

  const auto storage_it = storage_.find(descriptor->tier());
  if (storage_it == storage_.end() || !storage_it->second) {
    return;
  }

  auto&       backend = storage_it->second;
  const auto& id      = descriptor->payload_id();

  switch (descriptor->tier()) {
    case TIER_RAM: {
      const auto  size = backend->Size(id);
      RamLocation ram;
      ram.set_length_bytes(size);
      ram.set_slab_id(0);
      ram.set_block_index(0);
      ram.set_shm_name(payload::storage::RamArrowStore::ShmName(id, shm_prefix_));
      *descriptor->mutable_ram() = ram;
      return;
    }
    case TIER_DISK_HOT:
    case TIER_DISK_COLD: {
      // Both local levels are the same on-disk format under different roots.
      // The path is absolute: a client opens it as it is. It used to be a bare
      // "<uuid>.bin", which a client resolved against its own directory.
      const auto   size  = backend->Size(id);
      const auto*  store = dynamic_cast<const payload::storage::DiskArrowStore*>(backend.get());
      DiskLocation disk;
      disk.set_length_bytes(size);
      disk.set_offset_bytes(0);
      disk.set_path(store ? store->PayloadFile(id).string() : payload::util::ToString(Key(id)) + ".bin");
      *descriptor->mutable_disk() = disk;
      return;
    }
    case TIER_OBJECT: {
      // Object storage is exposed via DiskLocation; the descriptor's tier field
      // distinguishes TIER_OBJECT from TIER_DISK_HOT at the client side. The
      // path is the object's full URI, codec extension included, which is all
      // a client needs to fetch and decode it. It used to be a bare
      // "<uuid>.bin", which no client could resolve to an object.
      //
      // The length is the payload's, from the catalog when the descriptor
      // already has it: for a compressed object the store can only learn it
      // by decompressing.
      const uint64_t known = descriptor->has_disk() ? descriptor->disk().length_bytes() : 0;
      const auto     size  = known > 0 ? known : backend->Size(id);
      const auto*    obj   = dynamic_cast<const payload::storage::ObjectArrowStore*>(backend.get());
      DiskLocation   disk;
      disk.set_length_bytes(size);
      disk.set_offset_bytes(0);
      disk.set_path(obj ? obj->ObjectUri(id) : payload::util::ToString(Key(id)) + ".bin");
      *descriptor->mutable_disk() = disk;
      return;
    }
    case TIER_GPU: {
#if PAYLOAD_MANAGER_ARROW_CUDA
      auto cuda_backend = std::dynamic_pointer_cast<payload::storage::CudaArrowStore>(backend);
      if (!cuda_backend) {
        throw payload::util::InvalidState("payload GPU backend is not CUDA-capable");
      }

      auto ipc_handle = cuda_backend->ExportIPC(id);
      if (!ipc_handle) {
        throw payload::util::InvalidState("GPU IPC handle export returned null");
      }
      // Size, not Read: Read is the spill path's device-to-host copy, and
      // this runs on every allocate and commit. It used to copy the whole
      // payload across PCIe and discard it just to learn the length.
      const auto size             = cuda_backend->Size(id);
      auto       maybe_serialized = ipc_handle->Serialize();
      if (!maybe_serialized.ok()) {
        throw payload::util::InvalidState("GPU IPC handle serialize failed: " + maybe_serialized.status().ToString());
      }
      auto serialized = *maybe_serialized;

      GpuLocation gpu;
      gpu.set_device_id(static_cast<uint32_t>(cuda_backend->DeviceId()));
      gpu.set_length_bytes(size);
      gpu.set_ipc_handle(serialized->data(), static_cast<size_t>(serialized->size()));
      *descriptor->mutable_gpu() = gpu;
      return;
#else
      throw payload::util::InvalidState("payload GPU tier requested but payload manager was built without CUDA support");
#endif
    }
    default:
      throw payload::util::InvalidState("payload tier is unspecified");
  }
}

void PayloadManager::RequireConfiguredTier(Tier tier, const char* what) const {
  const auto it = storage_.find(tier);
  if (it != storage_.end() && it->second) return;
  std::string configured;
  for (const auto& [t, store] : storage_) {
    if (!store) continue;
    if (!configured.empty()) configured += ", ";
    configured += Tier_Name(t);
  }
  const std::string name = Tier_IsValid(tier) ? Tier_Name(tier) : std::to_string(static_cast<int>(tier));
  throw payload::util::InvalidArgument(std::string(what) + " " + name +
                                       " is not a configured storage tier (configured: " + (configured.empty() ? "none" : configured) + ")");
}

void PayloadManager::RequireDuration(uint64_t duration_ms, const char* what) {
  if (duration_ms > kMaxDurationMs) {
    throw payload::util::InvalidArgument(std::string(what) + " " + std::to_string(duration_ms) + " is longer than the maximum of " +
                                         std::to_string(kMaxDurationMs) + " (100 years)");
  }
}

PayloadDescriptor PayloadManager::Allocate(uint64_t size_bytes, Tier preferred, uint64_t ttl_ms, bool no_evict,
                                           const payload::manager::core::v1::EvictionPolicy& eviction_policy, const Labels& labels) {
  if (size_bytes == 0) {
    throw payload::util::InvalidArgument("allocate payload: size_bytes must be greater than zero");
  }
  constexpr uint64_t kMaxPayloadBytes = uint64_t{128} * 1024 * 1024 * 1024; // 128 GiB
  if (size_bytes > kMaxPayloadBytes) {
    throw payload::util::InvalidArgument("allocate payload: size_bytes exceeds maximum allowed size (128 GiB)");
  }
  RequireDuration(ttl_ms, "allocate payload: ttl_ms");

  // Only tiers with a store behind them. Anything else used to fall through to
  // a branch that invented a descriptor: TIER_VOID, TIER_RAM_RING, a GPU or
  // cold-disk tier this process has not configured, or an out-of-range enum
  // such as 99 got a RAM descriptor naming a shm segment nobody created, and
  // the bogus tier was written to the catalog. TIER_OBJECT without an object
  // store succeeded with an empty upload path.
  RequireConfiguredTier(preferred, "allocate payload: preferred_tier");
  const Tier requested_spill = eviction_policy.spill_target();
  if (requested_spill != TIER_UNSPECIFIED && requested_spill != TIER_VOID) {
    RequireConfiguredTier(requested_spill, "allocate payload: eviction_policy.spill_target");
    // And only one below the tier the payload starts on. Eviction can do
    // nothing with any other: a target above it (GPU for a RAM payload) made
    // every attempt throw, and the tier itself was a no-op that reported
    // success, each retried on every tick with nothing behind it evicted.
    if (!PlacementEngine::IsHigherTier(preferred, requested_spill)) {
      throw payload::util::InvalidArgument("allocate payload: eviction_policy.spill_target " + Tier_Name(requested_spill) +
                                           " is not below preferred_tier " + Tier_Name(preferred) +
                                           "; name a slower tier, TIER_VOID to discard, or leave it unset");
    }
  }
  if (eviction_policy.min_residency_tier() != TIER_UNSPECIFIED) {
    RequireConfiguredTier(eviction_policy.min_residency_tier(), "allocate payload: eviction_policy.min_residency_tier");
  }

  // Admission control before any backend allocation: refusing here is what
  // turns a tmpfs overcommit into a RESOURCE_EXHAUSTED for the caller instead
  // of a SIGBUS in the producer on first write. Released automatically unless
  // the payload is durably recorded below.
  auto reservation = ReserveTierBytes(preferred, size_bytes);

  PayloadDescriptor desc;
  *desc.mutable_payload_id() = payload::util::ToProto(payload::util::GenerateUUID());
  desc.set_tier(preferred);
  desc.set_state(PAYLOAD_STATE_ALLOCATED);
  desc.set_version(1);
  *desc.mutable_created_at() = payload::util::ToProto(payload::util::Now());
  desc.mutable_labels()->insert(labels.begin(), labels.end());

  const auto storage_it = storage_.find(preferred);
  if (preferred == TIER_OBJECT) {
    // Client uploads bytes directly to object storage via GetObjectUploadPath().
    // No server-side allocation; no location set in the descriptor.
  } else if (storage_it != storage_.end() && storage_it->second) {
    try {
      storage_it->second->Allocate(desc.payload_id(), size_bytes);
    } catch (...) {
      payload::observability::Metrics::Instance().RecordAllocationFailure(TierName(preferred));
      throw;
    }
    try {
      PopulateLocation(&desc);
    } catch (...) {
      // The store has the bytes and nothing will ever refer to them: give
      // them back, as the insert-failure path below does.
      try {
        storage_it->second->Remove(desc.payload_id());
      } catch (...) {
        // best-effort: the rethrow below reports the failure that matters
      }
      throw;
    }
  }

  // Determine effective eviction policy.
  using payload::manager::core::v1::EVICTION_PRIORITY_NEVER;
  const bool never_evict = no_evict || eviction_policy.priority() == EVICTION_PRIORITY_NEVER;

  auto record = ToPayloadRecord(desc);
  // Always store the requested allocation size, not the backend-reported size.
  // PopulateLocation derives size from backend->Size() which may return 0 for
  // stub or write-only backends; the authoritative accounting size is the
  // caller-supplied size_bytes used in UpdateTierBytes below.
  record.size_bytes         = size_bytes;
  record.no_evict           = no_evict;
  record.eviction_priority  = static_cast<int>(eviction_policy.priority());
  record.min_residency_tier = static_cast<int>(eviction_policy.min_residency_tier());
  record.require_durable    = eviction_policy.require_durable();

  // Determine spill target: use policy hint if set, otherwise fall back to TIER_DISK_HOT.
  const Tier spill_tier = (eviction_policy.spill_target() != TIER_UNSPECIFIED) ? eviction_policy.spill_target() : TIER_DISK_HOT;
  record.spill_target   = static_cast<int>(spill_tier);

  // no_evict overrides TTL: a no_evict payload never auto-expires.
  //
  // ttl_ms == 0 means "never expires" on the wire, and it is also the default
  // of the client's AllocateWritableBuffer parameter — so a producer that never
  // considers expiry silently creates permanent payloads. When the operator has
  // configured a default, apply it rather than letting those accumulate until
  // the tier exhausts. An explicit ttl_ms always wins.
  const auto     now_ms        = payload::util::ToUnixMillis(payload::util::Now());
  const uint64_t effective_ttl = (ttl_ms > 0) ? ttl_ms : default_payload_ttl_ms_;

  record.created_at_ms = now_ms;
  if (!never_evict && effective_ttl > 0) {
    record.expires_at_ms = now_ms + effective_ttl;
  }

  try {
    auto tx = repository_->Begin();
    ThrowIfDbError(repository_->InsertPayload(*tx, record), "allocate payload");
    tx->Commit();
  } catch (...) {
    // Roll back the storage allocation so bytes are not orphaned.
    if (storage_it != storage_.end() && storage_it->second) {
      try {
        storage_it->second->Remove(desc.payload_id());
      } catch (...) {
        // best-effort: the rethrow below reports the failure that matters
      }
    }
    throw;
  }

  const auto key = Key(desc.payload_id());
  if (never_evict) {
    std::lock_guard<std::mutex> lock(no_evict_guard_);
    no_evict_ids_.insert(key);
  }
  {
    std::lock_guard<std::mutex> lock(spill_targets_guard_);
    spill_targets_[key] = spill_tier;
  }

  CacheSnapshot(desc);
  reservation.Commit(); // bytes were reserved up-front; keep them
  UpdateTierCount(preferred, 1);
  payload::observability::Metrics::Instance().RecordLifecycle("allocated", TierName(preferred));
  return desc;
}

void PayloadManager::ExpireStale() {
  // Proactively remove expired pin entries so they don't accumulate indefinitely.
  // IsPinnedLocked prunes lazily on access, but payloads that are never re-checked
  // would otherwise hold stale map entries until process restart.
  SweepExpiredPins();
  SweepEvictionBackoff();

  const uint64_t now_ms = payload::util::ToUnixMillis(payload::util::Now());

  // A batch per tick: the rest are picked up on the next one, 100 ms later,
  // with eviction having run in between.
  constexpr std::size_t kExpireBatch = 500;
  auto                  tx           = repository_->Begin();
  const auto            expired      = repository_->ListExpiredPayloads(*tx, now_ms, kExpireBatch);
  tx->Commit();

  // One deadline for the whole batch, with every payload's leases invalidated
  // up front so their holders all start releasing at once. Deleting them one
  // by one, each with its own wait, cost up to 5 s per payload with a stuck
  // reader, and this runs on the tiering loop, so eviction waited too.
  std::vector<std::vector<std::string>> invalidated;
  invalidated.reserve(expired.size());
  for (const auto& record : expired) {
    invalidated.push_back(lease_mgr_->InvalidateAll(payload::util::ToProto(record.id)));
  }
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(force_delete_lease_wait_ms_);
  for (std::size_t i = 0; i < expired.size(); ++i) {
    const PayloadID id = payload::util::ToProto(expired[i].id);
    try {
      DeleteUntil(id, /*force=*/true, deadline, "expired");
    } catch (const payload::util::NotFound& e) {
      // Deleted by somebody else in between: nothing is left to hold a lease on.
      PAYLOAD_LOG_WARN("expire stale: failed to delete expired payload (best effort)", {payload::observability::StringField("error", e.what())});
    } catch (const std::exception& e) {
      // The payload is still there, so its readers' leases are too: give
      // back the ones invalidated above. They used to stay invalid, and a
      // spill or promote could then move the bytes under a reader.
      lease_mgr_->Restore(invalidated[i]);
      PAYLOAD_LOG_WARN("expire stale: failed to delete expired payload (best effort)", {payload::observability::StringField("error", e.what())});
    }
  }
}

PayloadDescriptor PayloadManager::Commit(const PayloadID& id) {
  // Held across the database write *and* the cache update. Without it a
  // Delete could run between the two: it erased the cache entry, then this
  // put the deleted payload back, and leases were granted on it.
  auto                                payload_mutex = PayloadMutex(id);
  std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

  auto tx     = repository_->Begin();
  auto record = repository_->GetPayload(*tx, Key(id));
  if (!record.has_value()) throw payload::util::NotFound("commit payload: payload not found; allocate first and retry");
  if (record->state != PAYLOAD_STATE_ALLOCATED) {
    throw payload::util::InvalidState("commit payload: payload must be in allocated state before commit");
  }
  // An object payload's bytes are uploaded by the client, so only Import, which
  // checks the upload is there and records its real size, may finish one.
  // Commit used to mark it DURABLE with nothing behind it.
  if (static_cast<Tier>(record->tier) == TIER_OBJECT) {
    throw payload::util::InvalidState(
        "commit payload: TIER_OBJECT payloads are finished with ImportPayload once the upload is done, not CommitPayload");
  }
  if (IsDurableTier(static_cast<Tier>(record->tier))) {
    // The client wrote through its own mapping; with the tier's fsync set,
    // those bytes reach the disk before the catalog calls them DURABLE.
    if (const auto it = storage_.find(static_cast<Tier>(record->tier)); it != storage_.end() && it->second) {
      it->second->Sync(id);
    }
  }
  record->state = IsDurableTier(static_cast<Tier>(record->tier)) ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
  record->version++;
  ThrowIfDbError(repository_->UpdatePayload(*tx, *record), "commit payload");
  const auto parents = repository_->GetParents(*tx, payload::util::ToString(Key(id)));
  tx->Commit();
  const auto descriptor = ToPayloadDescriptor(*record, shm_prefix_);
  auto       hydrated   = descriptor;
  PopulateLocation(&hydrated);
  CacheSnapshot(hydrated);
  // Write a JSON sidecar alongside the data file for durable tiers so that
  // the stored payload is self-describing independent of the database.
  if (IsDurableTier(hydrated.tier())) {
    const auto storage_it = storage_.find(hydrated.tier());
    if (storage_it != storage_.end() && storage_it->second) {
      try {
        auto sidecar = BuildSidecar(hydrated);
        for (const auto& p : parents) {
          auto* edge = sidecar.add_lineage();
          try {
            *edge->mutable_parent() = payload::util::ToProto(payload::util::FromString(p.parent_id));
          } catch (...) {
            edge->mutable_parent()->set_value(p.parent_id);
          }
          edge->set_operation(p.operation);
          edge->set_role(p.role);
          if (!p.parameters.empty()) {
            edge->set_parameters(p.parameters);
          }
        }
        storage_it->second->WriteSidecar(id, sidecar);
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("commit: sidecar write failed (non-fatal)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("error", e.what())});
      }
    }
  }
  // Register with the metadata cache so this payload is a candidate for
  // LRU-based tier eviction even if UpsertMetadata was never called.
  if (metadata_cache_) {
    payload::manager::v1::PayloadMetadata minimal;
    *minimal.mutable_id() = id;
    metadata_cache_->Put(id, minimal);
  }
  payload::observability::Metrics::Instance().RecordLifecycle("committed", TierName(hydrated.tier()));
  return hydrated;
}

std::string PayloadManager::GetObjectUploadPath(const PayloadID& id) const {
  const auto storage_it = storage_.find(TIER_OBJECT);
  if (storage_it == storage_.end() || !storage_it->second) {
    return {};
  }
  const auto* obj = dynamic_cast<const payload::storage::ObjectArrowStore*>(storage_it->second.get());
  if (!obj) {
    return {};
  }
  return obj->GetUploadUri(id);
}

PayloadManager::Labels PayloadManager::UpdateLabels(const PayloadID& id, const Labels& set, const std::vector<std::string>& remove) {
  const auto key = Key(id);
  // Under the payload lock, so two updates compose instead of the later one
  // writing back a label set that misses the earlier one's change.
  auto                                payload_mutex = PayloadMutex(id);
  std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

  auto tx = repository_->Begin();
  ThrowIfDbError(repository_->LockPayload(*tx, payload::util::ToString(key)), "update payload labels");
  auto record = repository_->GetPayload(*tx, key);
  if (!record) throw payload::util::NotFound("update payload labels: payload not found");

  Labels labels = record->labels;
  for (const auto& k : remove) labels.erase(k);
  for (const auto& [k, v] : set) labels[k] = v;
  if (labels.size() > kMaxLabels) {
    throw payload::util::InvalidArgument("update payload labels: the result would have " + std::to_string(labels.size()) + " labels; the limit is " +
                                         std::to_string(kMaxLabels));
  }
  if (labels != record->labels) {
    ThrowIfDbError(repository_->SetPayloadLabels(*tx, key, labels), "update payload labels");
  }
  tx->Commit();

  {
    std::unique_lock cache_lock(snapshot_cache_mutex_);
    if (auto it = snapshot_cache_.find(key); it != snapshot_cache_.end()) {
      it->second.mutable_labels()->clear();
      it->second.mutable_labels()->insert(labels.begin(), labels.end());
    }
  }
  return labels;
}

void PayloadManager::Import(const PayloadID& id, uint64_t size_bytes) {
  const auto key = Key(id);

  // Same race as Commit: hold the payload across the write and the cache
  // update so a concurrent Delete cannot be undone by the cache write.
  auto                                payload_mutex = PayloadMutex(id);
  std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

  auto tx     = repository_->Begin();
  auto record = repository_->GetPayload(*tx, key);
  if (!record.has_value()) {
    throw payload::util::NotFound("import payload: payload not found");
  }
  if (record->state != PAYLOAD_STATE_ALLOCATED) {
    throw payload::util::InvalidState("import payload: payload must be in allocated state before import");
  }
  if (static_cast<Tier>(record->tier) != TIER_OBJECT) {
    throw payload::util::InvalidState("import payload: only TIER_OBJECT payloads can be imported via ImportPayload");
  }

  // The client says it uploaded; check. Without this a payload became
  // DURABLE with no bytes behind it, at whatever size the request named, and
  // the tier's byte accounting moved by that amount.
  const auto object_store = storage_.find(TIER_OBJECT);
  if (object_store == storage_.end() || !object_store->second) {
    throw payload::util::InvalidState("import payload: no object store is configured");
  }
  const auto stored = object_store->second->StoredSize(id);
  if (!stored) {
    throw payload::util::InvalidState("import payload: nothing has been uploaded to the payload's object path; upload first, then import");
  }
  if (size_bytes > 0 && size_bytes != *stored) {
    throw payload::util::InvalidArgument("import payload: size_bytes is " + std::to_string(size_bytes) + " but the uploaded object is " +
                                         std::to_string(*stored) + " bytes");
  }
  size_bytes = *stored; // 0 means "whatever was uploaded"

  // Reconcile size: adjust accounting if actual upload size differs from allocated.
  const int64_t size_delta = static_cast<int64_t>(size_bytes) - static_cast<int64_t>(record->size_bytes);
  if (size_delta != 0) {
    record->size_bytes = size_bytes;
  }

  record->state = PAYLOAD_STATE_DURABLE;
  record->version++;
  ThrowIfDbError(repository_->UpdatePayload(*tx, *record), "import payload");
  const auto parents = repository_->GetParents(*tx, payload::util::ToString(key));
  tx->Commit();

  const auto descriptor = ToPayloadDescriptor(*record, shm_prefix_);
  auto       hydrated   = descriptor;
  PopulateLocation(&hydrated);
  CacheSnapshot(hydrated);

  const auto storage_it = storage_.find(TIER_OBJECT);
  if (storage_it != storage_.end() && storage_it->second) {
    try {
      auto sidecar = BuildSidecar(hydrated);
      for (const auto& p : parents) {
        auto* edge = sidecar.add_lineage();
        try {
          *edge->mutable_parent() = payload::util::ToProto(payload::util::FromString(p.parent_id));
        } catch (...) {
          edge->mutable_parent()->set_value(p.parent_id);
        }
        edge->set_operation(p.operation);
        edge->set_role(p.role);
        if (!p.parameters.empty()) {
          edge->set_parameters(p.parameters);
        }
      }
      storage_it->second->WriteSidecar(id, sidecar);
    } catch (const std::exception& e) {
      PAYLOAD_LOG_WARN("import: sidecar write failed (non-fatal)", {payload::observability::StringField("payload_id", payload::util::ToString(key)),
                                                                    payload::observability::StringField("error", e.what())});
    }
  }

  if (metadata_cache_) {
    payload::manager::v1::PayloadMetadata minimal;
    *minimal.mutable_id() = id;
    metadata_cache_->Put(id, minimal);
  }

  if (size_delta != 0) {
    UpdateTierBytes(TIER_OBJECT, size_delta);
  }
  payload::observability::Metrics::Instance().RecordLifecycle("imported", "object");
}

void PayloadManager::Delete(const PayloadID& id, bool force) {
  DeleteUntil(id, force, std::chrono::steady_clock::now() + std::chrono::milliseconds(force_delete_lease_wait_ms_));
}

void PayloadManager::DeleteUntil(const PayloadID& id, bool force, std::chrono::steady_clock::time_point deadline, std::string_view event) {
  // Leases and Delete are serialised per payload, not globally: AcquireReadLease
  // grants under this payload's shared lock, and the check-and-delete below runs
  // under its exclusive lock, so no lease can appear between the two.
  //
  // A force delete first waits (up to 5s) for in-flight holders to release.
  // That wait cannot hold the payload lock, since a holder may call
  // ResolveSnapshot (shared lock) before ReleaseLease and would deadlock. It
  // used to hold the global delete_mutex_ instead, which stalled every lease,
  // promote and pin on every payload for the length of the wait. Now the
  // payload is marked as being deleted, which refuses new leases on it alone.
  std::optional<DeletingMark> deleting;
  if (force) {
    deleting.emplace(this, Key(id));
  }

  // At most two rounds. A lease that passed AcquireReadLease's deleting check
  // just before the mark went up can be granted after the first wait has
  // already returned. Once this thread holds the exclusive lock, every such
  // grant has finished, so if one is in the table it is the last: go back and
  // wait for it too.
  //
  // The leases this delete invalidated, to give back if the payload turns out
  // to survive it. Invalidation comes before the transaction, so a delete
  // whose transaction then failed used to leave the payload in place with its
  // readers' leases invalid.
  std::vector<std::string> invalidated;
  const auto               invalidate = [&] {
    auto more = lease_mgr_->InvalidateAll(id);
    invalidated.insert(invalidated.end(), std::make_move_iterator(more.begin()), std::make_move_iterator(more.end()));
  };
  for (;;) {
    if (force) {
      // Invalidate active leases: marks them as invalid so HasActiveLeases
      // returns false immediately, but keeps entries in the table until
      // holders call ReleaseLease().
      invalidate();
      lease_mgr_->WaitUntilNoLeases(id, deadline);
    }

    auto                                payload_mutex = PayloadMutex(id);
    std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

    if (force) {
      const bool holders_remain = !lease_mgr_->WaitUntilNoLeases(id, std::chrono::steady_clock::now());
      if (holders_remain && std::chrono::steady_clock::now() < deadline) {
        continue; // releases the lock; wait without it
      }
      invalidate(); // past the deadline: proceed regardless, as before
    } else if (lease_mgr_->HasActiveLeases(id)) {
      throw payload::util::LeaseConflict("delete payload: active lease present; release leases or set force=true");
    }

    Tier     payload_tier = TIER_UNSPECIFIED;
    uint64_t payload_size = 0;
    try {
      auto tx     = repository_->Begin();
      auto record = repository_->GetPayload(*tx, payload::util::FromProto(id));
      if (!record.has_value()) {
        throw payload::util::NotFound("delete payload: payload not found; verify payload id");
      }

      payload_tier = record->tier;
      payload_size = record->size_bytes;
      ThrowIfDbError(repository_->DeletePayload(*tx, payload::util::FromProto(id)), "delete payload");
      tx->Commit();
    } catch (const payload::util::NotFound&) {
      throw; // no payload, so no reader to give a lease back to
    } catch (...) {
      // Still under the payload's exclusive lock, so no other delete of this
      // id can be between its own invalidation and its commit.
      lease_mgr_->Restore(invalidated);
      throw;
    }

    // Storage removal is best-effort: the DB commit is the authoritative deletion.
    // Suppress exceptions here to avoid leaving the manager in an inconsistent state
    // after a successful commit (orphaned storage bytes are preferable to a half-deleted payload).
    const auto storage_it = storage_.find(payload_tier);
    if (storage_it != storage_.end() && storage_it->second) {
      try {
        storage_it->second->Remove(id);
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("delete payload: storage removal failed after DB commit (orphaned storage bytes)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("error", e.what())});
        payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(payload_tier));
      }
    }

    {
      std::unique_lock lock(snapshot_cache_mutex_);
      snapshot_cache_.erase(Key(id));
    }

    {
      std::lock_guard<std::mutex> pins_lock(pins_guard_);
      pins_.erase(Key(id));
    }

    {
      std::lock_guard<std::mutex> lock(no_evict_guard_);
      no_evict_ids_.erase(Key(id));
    }

    {
      std::lock_guard<std::mutex> lock(spill_targets_guard_);
      spill_targets_.erase(Key(id));
    }
    ClearEvictionFailure(Key(id));

    UpdateTierBytes(payload_tier, -static_cast<int64_t>(payload_size));
    UpdateTierCount(payload_tier, -1);
    if (metadata_cache_) {
      metadata_cache_->Remove(id);
    }
    payload::observability::Metrics::Instance().RecordLifecycle(event, TierName(payload_tier));
    return; // the handle drops the map entry if nobody else holds it
  }
}

PayloadDescriptor PayloadManager::ResolveSnapshot(const PayloadID& id) {
  auto                                payload_mutex = PayloadMutex(id);
  std::shared_lock<std::shared_mutex> payload_lock(*payload_mutex);
  return ResolveSnapshotLocked(id);
}

PayloadDescriptor PayloadManager::ResolveSnapshotLocked(const PayloadID& id) {
  {
    std::shared_lock lock(snapshot_cache_mutex_);
    const auto       cached = snapshot_cache_.find(Key(id));
    if (cached != snapshot_cache_.end()) {
      return cached->second;
    }
  }

  // Cache miss path: repository remains the durable backing store.
  auto tx     = repository_->Begin();
  auto record = repository_->GetPayload(*tx, payload::util::FromProto(id));
  if (!record.has_value()) throw payload::util::NotFound("resolve snapshot: payload not found; verify payload id");
  tx->Commit();

  auto descriptor = ToPayloadDescriptor(*record, shm_prefix_);
  PopulateLocation(&descriptor);
  CacheSnapshot(descriptor);
  return descriptor;
}

AcquireReadLeaseResponse PayloadManager::AcquireReadLease(const PayloadID& id, Tier min_tier, uint64_t min_duration_ms,
                                                          payload::manager::core::v1::PromotionPolicy promotion_policy) {
  // This payload's shared lock, held from the existence check to the grant,
  // is what keeps Delete out (see Delete). Readers of the same payload still
  // proceed in parallel, and nothing else waits on a lease at all.
  auto                                payload_mutex = PayloadMutex(id);
  std::shared_lock<std::shared_mutex> payload_lock(*payload_mutex);
  ThrowIfDeleting(id);

  auto desc = ResolveSnapshotLocked(id);
  if (min_tier != TIER_UNSPECIFIED && PlacementEngine::IsHigherTier(min_tier, desc.tier())) {
    if (promotion_policy == payload::manager::core::v1::PROMOTION_POLICY_BEST_EFFORT) {
      throw payload::util::InvalidState(
          "acquire lease: best-effort promotion cannot satisfy min_tier; lower min_tier or change promotion policy to BLOCKING");
    }
    // The tier copy takes the exclusive lock, so drop ours for it rather than
    // holding anything across the copy, then check again: the payload may
    // have been deleted or moved back down in between.
    payload_lock.unlock();
    (void)PromoteUnlocked(id, min_tier, "lease");
    payload_lock.lock();
    ThrowIfDeleting(id);
    desc = ResolveSnapshotLocked(id);
    if (PlacementEngine::IsHigherTier(min_tier, desc.tier())) {
      throw payload::util::LeaseConflict("acquire lease: payload was moved below min_tier during promotion; retry");
    }
  }
  if (!IsReadableState(desc.state())) {
    throw payload::util::InvalidState("acquire lease: payload is not readable; commit or promote payload before leasing");
  }
  auto lease = lease_mgr_->Acquire(id, desc, min_duration_ms);

  // Post-acquire re-check: verify the payload was not deleted between
  // ResolveSnapshot and Acquire. The payload lock already keeps Delete out,
  // but this guard makes the invariant explicit and protects against future
  // code paths that may skip the lock.
  {
    std::shared_lock cache_lock(snapshot_cache_mutex_);
    if (snapshot_cache_.find(Key(id)) == snapshot_cache_.end()) {
      lease_mgr_->Release(lease.lease_id);
      throw payload::util::NotFound("acquire lease: payload was deleted concurrently");
    }
  }

  // A read is a use: without this, eviction order was the order payloads
  // were committed in, and a payload read every second went as soon as one
  // never read at all.
  TouchRecency(id);

  AcquireReadLeaseResponse resp;
  *resp.mutable_payload_descriptor() = desc;
  *resp.mutable_lease_id()           = lease.lease_id;
  *resp.mutable_lease_expires_at()   = payload::util::ToProto(lease.expires_at);
  return resp;
}

void PayloadManager::ReleaseLease(const payload::manager::v1::LeaseID& lease_id) {
  lease_mgr_->Release(lease_id);
}

// Promote and Prefetch used to hold the global delete_mutex_ around the tier
// copy, so one large promotion stalled every lease, promote, pin and delete in
// the process. PromoteUnlocked takes the payload's own exclusive lock, which is
// all a copy needs to exclude.
PayloadDescriptor PayloadManager::Promote(const PayloadID& id, Tier target) {
  return PromoteUnlocked(id, target, "rpc");
}

void PayloadManager::Prefetch(const PayloadID& id, Tier target) {
  (void)PromoteUnlocked(id, target, "prefetch");
}

void PayloadManager::Pin(const PayloadID& id, uint64_t duration_ms) {
  RequireDuration(duration_ms, "pin: duration_ms");
  // Held across the existence check and the insert, so a concurrent Delete
  // (which erases pins under the exclusive lock) cannot leave a pin behind
  // for a payload that no longer exists.
  auto                                payload_mutex = PayloadMutex(id);
  std::shared_lock<std::shared_mutex> payload_lock(*payload_mutex);
  (void)ResolveSnapshotLocked(id);

  std::lock_guard<std::mutex> pins_lock(pins_guard_);
  PinState                    state;
  if (duration_ms > 0) {
    state.expires_at_ms = payload::util::ToUnixMillis(payload::util::Now()) + duration_ms;
  }
  pins_[Key(id)] = state;
}

void PayloadManager::Unpin(const PayloadID& id) {
  std::lock_guard<std::mutex> pins_lock(pins_guard_);
  pins_.erase(Key(id));
}

PayloadDescriptor PayloadManager::PromoteUnlocked(const PayloadID& id, Tier target, std::string_view trigger) {
  const auto                          started_at    = std::chrono::steady_clock::now();
  auto                                payload_mutex = PayloadMutex(id);
  std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

  auto tx     = repository_->Begin();
  auto record = repository_->GetPayload(*tx, payload::util::FromProto(id));
  if (!record.has_value()) throw payload::util::NotFound("promote payload: payload not found; verify payload id");
  if (record->state == PAYLOAD_STATE_DELETED) {
    throw payload::util::InvalidState("promote payload: payload is deleted and cannot be promoted");
  }

  // Promoting an uncommitted payload used to copy whatever the producer had
  // written so far, mark the copy ACTIVE and unlink the segment the producer
  // was still writing into: a commit by side effect, of partial bytes.
  if (record->state == PAYLOAD_STATE_ALLOCATED) {
    throw payload::util::InvalidState("promote payload: payload is not committed; commit it before moving it between tiers");
  }

  const Tier source_tier = record->tier;

  if (source_tier != target && lease_mgr_->HasActiveLeases(id)) {
    throw payload::util::LeaseConflict("promote payload: active lease present on source tier; release leases before promoting");
  }

  // Promote also accepts a slower target (payloadctl offers `promote <id>
  // object`), and a demotion is a spill by another name, so it is held to the
  // same eviction policy ExecuteSpill enforces. Without this, promote was a
  // way around pins, require_durable and min_residency_tier.
  if (source_tier != target && PlacementEngine::IsHigherTier(source_tier, target)) {
    if (record->require_durable && !IsDurableTier(target)) {
      throw payload::util::InvalidState("promote payload: eviction policy requires a durable target tier");
    }
    if (record->min_residency_tier != 0 && PlacementEngine::IsHigherTier(static_cast<Tier>(record->min_residency_tier), target)) {
      throw payload::util::InvalidState("promote payload: target tier is below the payload's min_residency_tier");
    }
    std::lock_guard<std::mutex> pins_lock(pins_guard_);
    if (IsPinnedLocked(Key(id), payload::util::ToUnixMillis(payload::util::Now()))) {
      throw payload::util::LeaseConflict("promote payload: payload is pinned; unpin or wait for pin expiry before demoting it");
    }
  }

  // Admission control on the target, as Allocate applies: promoting into a
  // full RAM tier otherwise succeeds, overcommits /dev/shm, and the next
  // writer to touch the tmpfs takes SIGBUS. Released unless the move commits.
  std::optional<TierReservation> reservation;
  if (source_tier != target) {
    reservation.emplace(ReserveTierBytes(target, record->size_bytes, "promote payload"));
  }

  // Move data between storage tiers when they differ.
  if (source_tier != target) {
    auto src_it = storage_.find(source_tier);
    auto dst_it = storage_.find(target);
    if (src_it == storage_.end() || !src_it->second) {
      throw payload::util::InvalidState("promote payload: source storage tier is not available");
    }
    if (dst_it == storage_.end() || !dst_it->second) {
      throw payload::util::InvalidState("promote payload: target storage tier is not available");
    }

    // The copy and the commit fail together. A failed update used to leave
    // the target's copy behind with its reservation released, so for a
    // promote into RAM a segment nothing counted or reclaimed.
    bool copied = false;
    try {
      auto buffer = src_it->second->Read(id);
      dst_it->second->Write(id, buffer, /*fsync=*/false);
      copied      = true;
      auto moved  = *record;
      moved.tier  = target;
      moved.state = IsDurableTier(target) ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
      moved.version++;
      ThrowIfDbError(repository_->UpdatePayload(*tx, moved), "promote payload");
      tx->Commit();
      *record = moved;
    } catch (...) {
      if (!copied) throw;
      // As in ExecuteSpill: a commit reported failed may have landed.
      const auto back = ReadBackRecord(id);
      if (back.readable && back.record && back.record->tier == target) {
        PAYLOAD_LOG_WARN("promote: the commit was reported failed but had landed; keeping the moved copy",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id)))});
        *record = *back.record;
      } else {
        if (back.readable) {
          try {
            dst_it->second->Remove(id);
          } catch (const std::exception& remove_err) {
            PAYLOAD_LOG_WARN("promote: could not remove the target copy after a failed commit (orphaned target bytes)",
                             {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                              payload::observability::StringField("error", remove_err.what())});
            payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(target));
          }
        }
        throw;
      }
    }
  } else {
    record->state = IsDurableTier(target) ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
    record->version++;
    ThrowIfDbError(repository_->UpdatePayload(*tx, *record), "promote payload");
    tx->Commit();
  }
  // The move is durable from here, so the target's bytes are kept even if
  // anything below throws.
  if (reservation) {
    reservation->Commit();
  }

  // Remove source data only after DB commit so a crash cannot lose bytes.
  // Suppress Remove() exceptions: the DB commit is the authoritative tier
  // change; orphaned source bytes are preferable to surfacing an error after
  // a successful commit (the next spill/promote will be a no-op).
  if (source_tier != target) {
    auto src_it = storage_.find(source_tier);
    if (src_it != storage_.end() && src_it->second) {
      try {
        src_it->second->Remove(id);
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("promote: source removal failed after DB commit (orphaned source bytes)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("error", e.what())});
        payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(source_tier));
      }
    }
  }

  // Promote, Prefetch and a lease's promotion all say the payload is wanted.
  TouchRecency(id);

  auto descriptor = ToPayloadDescriptor(*record, shm_prefix_);
  PopulateLocation(&descriptor);
  CacheSnapshot(descriptor);
  if (source_tier != target) {
    // The target's bytes were reserved up front and kept at the commit.
    UpdateTierBytes(source_tier, -static_cast<int64_t>(record->size_bytes));
    UpdateTierCount(source_tier, -1);
    UpdateTierCount(target, 1);
    payload::observability::Metrics::Instance().RecordPromote(trigger, TierName(source_tier), TierName(target), record->size_bytes,
                                                              std::chrono::duration<double>(std::chrono::steady_clock::now() - started_at).count());
  }
  return descriptor;
}

void PayloadManager::HydrateCaches() {
  // The listing the caches are built from, then the version bump and
  // SPILLING recovery in the same transaction, in one statement where the
  // repository can (Repository::PrepareForRestart), with the same change
  // applied to the listing in memory.
  //
  // The in-memory LeaseTable is empty after a restart; the bump is what tells
  // a client holding a descriptor from before it that placement may have
  // changed while the server was down.
  PAYLOAD_LOG_WARN("startup: in-memory lease table cleared; bumping payload versions to invalidate pre-restart descriptors");
  auto tx      = repository_->Begin();
  auto records = repository_->ListPayloads(*tx);
  ThrowIfDbError(repository_->PrepareForRestart(*tx), "startup: bump payload versions");
  tx->Commit();

  // Reconcile the listing with the bytes that are actually there, then apply
  // the bump in memory.
  //
  // Lost: a RAM or GPU payload whose bytes did not survive. The catalog does
  // (with Postgres), but a restarted container has a new /dev/shm and GPU
  // memory dies with the process. Such a row used to stay ACTIVE: it counted
  // against the tier's capacity, was handed to readers who then could not map
  // it, and when eviction picked it the spill failed and it was picked again,
  // for good. It is removed from the catalog here instead. Only where the
  // tier's store is configured and says the bytes are absent; a probe that
  // fails proves nothing and the row is kept.
  //
  // Stray: a copy on a local tier other than the one the record names. A
  // crash mid-spill leaves the target's (the record SPILLING, or for a
  // promote unchanged), and a crash between a move's commit and the removal
  // of its source leaves the source's, which nothing ever removed. The
  // record's tier holds the payload (a move commits only after its copy is
  // written), so the other one goes, but only once the record's own copy is
  // seen to be there: with it missing, the stray is all that is left.
  std::size_t                           recovered         = 0;
  std::size_t                           stray_copies      = 0;
  std::size_t                           unverified_strays = 0;
  std::vector<db::model::PayloadRecord> lost;
  {
    const auto backend_for = [&](Tier tier) -> payload::storage::StorageBackend* {
      const auto it = storage_.find(tier);
      return it != storage_.end() ? it->second.get() : nullptr;
    };
    const auto remove_copy = [&](payload::storage::StorageBackend& backend, Tier tier, const PayloadID& id) {
      try {
        backend.Remove(id);
        return true;
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("startup: could not remove a stray copy of a payload (orphaned bytes)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("tier", TierName(tier)), payload::observability::StringField("error", e.what())});
        payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(tier));
        return false;
      }
    };

    std::vector<db::model::PayloadRecord> kept;
    kept.reserve(records.size());
    for (auto& record : records) {
      if (record.state == PAYLOAD_STATE_SPILLING) ++recovered;
      if (!payload::db::Repository::RestartBump(record)) {
        kept.push_back(std::move(record)); // DELETED or EXPIRED: not ours to judge
        continue;
      }

      const PayloadID id   = payload::util::ToProto(record.id);
      const Tier      tier = record.tier;
      auto*           own  = backend_for(tier);

      const bool volatile_tier = tier == TIER_RAM || tier == TIER_GPU;
      // Asked at most once, and for a durable tier only when a stray turns
      // up: for an object payload the answer costs a request.
      std::optional<Presence> own_presence;
      const auto              probe_own = [&] {
        if (!own_presence) own_presence = own ? ProbeBytes(*own, id) : Presence::kUnknown;
        return *own_presence;
      };
      const bool is_lost = volatile_tier && own != nullptr && probe_own() == Presence::kAbsent;

      for (const Tier other : kLocalTiers) {
        if (other == tier) continue;
        auto* backend = backend_for(other);
        if (backend == nullptr || ProbeBytes(*backend, id) != Presence::kPresent) continue;
        // A lost payload's stray goes too: its record is about to, and a
        // half-written spill target is not something to resurrect it from.
        if (is_lost || probe_own() == Presence::kPresent) {
          if (remove_copy(*backend, other, id)) ++stray_copies;
        } else {
          ++unverified_strays;
        }
      }

      if (is_lost) {
        lost.push_back(std::move(record));
      } else {
        kept.push_back(std::move(record));
      }
    }

    if (!lost.empty()) {
      try {
        auto tx_lost = repository_->Begin();
        for (const auto& record : lost) {
          const auto result = repository_->DeletePayload(*tx_lost, record.id);
          if (!result && result.code != payload::db::ErrorCode::NotFound) ThrowIfDbError(result, "startup: remove lost payload");
        }
        tx_lost->Commit();
      } catch (const std::exception& e) {
        // Leave them as they were before this check existed rather than
        // refuse to start: listed, and failing when used.
        PAYLOAD_LOG_ERROR("startup: could not remove payloads whose bytes are gone from the catalog; they stay listed and will fail when used",
                          {payload::observability::IntField("payloads", static_cast<int64_t>(lost.size())),
                           payload::observability::StringField("error", e.what())});
        kept.insert(kept.end(), std::make_move_iterator(lost.begin()), std::make_move_iterator(lost.end()));
        lost.clear();
      }
    }
    records = std::move(kept);
  }
  if (recovered > 0 || stray_copies > 0) {
    PAYLOAD_LOG_WARN("startup: recovered payloads a crash left mid-move",
                     {payload::observability::IntField("left_spilling", static_cast<int64_t>(recovered)),
                      payload::observability::IntField("stray_copies_removed", static_cast<int64_t>(stray_copies))});
  }
  if (unverified_strays > 0) {
    PAYLOAD_LOG_WARN("startup: left second copies of payloads in place because the copy their record names could not be confirmed",
                     {payload::observability::IntField("copies", static_cast<int64_t>(unverified_strays))});
  }
  if (!lost.empty()) {
    std::size_t lost_ram = 0;
    uint64_t    bytes    = 0;
    for (const auto& record : lost) {
      const PayloadID id = payload::util::ToProto(record.id);
      if (record.tier == TIER_RAM) ++lost_ram;
      bytes += record.size_bytes;
      payload::observability::Metrics::Instance().RecordLifecycle("lost", TierName(record.tier));
      payload::observability::Log(spdlog::level::debug, "startup: removed a payload whose bytes did not survive the restart",
                                  {payload::observability::StringField("payload_id", payload::util::ToString(record.id)),
                                   payload::observability::StringField("tier", TierName(record.tier)),
                                   payload::observability::IntField("size_bytes", static_cast<int64_t>(record.size_bytes))});
      // Only matters when this is not a fresh process (the caches are
      // otherwise empty), but a lost payload must not linger in any of them.
      if (metadata_cache_) metadata_cache_->Remove(id);
      {
        std::lock_guard<std::mutex> pins_lock(pins_guard_);
        pins_.erase(record.id);
      }
      ClearEvictionFailure(record.id);
    }
    PAYLOAD_LOG_WARN("startup: removed payloads from the catalog whose RAM or GPU bytes did not survive the restart",
                     {payload::observability::IntField("payloads", static_cast<int64_t>(lost.size())),
                      payload::observability::IntField("ram", static_cast<int64_t>(lost_ram)),
                      payload::observability::IntField("gpu", static_cast<int64_t>(lost.size() - lost_ram)),
                      payload::observability::IntField("bytes", static_cast<int64_t>(bytes))});
  }

  using payload::manager::core::v1::EVICTION_PRIORITY_NEVER;

  std::unordered_set<payload::util::UUID>                    new_no_evict;
  std::unordered_map<payload::util::UUID, Tier>              new_spill_targets;
  std::unordered_map<payload::util::UUID, PayloadDescriptor> new_snapshot_cache;

  for (const auto& record : records) {
    // Not cached: an object payload's location costs a request to the object
    // store, and at startup that was one per object payload, in sequence,
    // before the server listened. ResolveSnapshot fills it in on first use.
    if (record.tier != TIER_OBJECT) {
      auto descriptor = ToPayloadDescriptor(record, shm_prefix_);
      try {
        PopulateLocation(&descriptor);
      } catch (const std::exception&) {
        // best-effort: ignore hydration failures for missing/evicted bytes; the descriptor is rebuilt on demand.
      }
      new_snapshot_cache[record.id] = descriptor;
    }

    if (record.no_evict || record.eviction_priority == static_cast<int>(EVICTION_PRIORITY_NEVER)) {
      new_no_evict.insert(record.id);
    }

    new_spill_targets[record.id] = (record.spill_target != 0) ? static_cast<Tier>(record.spill_target) : TIER_DISK_HOT;
  }

  {
    std::unique_lock lock(snapshot_cache_mutex_);
    snapshot_cache_ = std::move(new_snapshot_cache);
  }
  {
    std::lock_guard<std::mutex> lock(no_evict_guard_);
    no_evict_ids_ = std::move(new_no_evict);
  }
  {
    std::lock_guard<std::mutex> lock(spill_targets_guard_);
    spill_targets_ = std::move(new_spill_targets);
  }

  // Register all active payloads in the metadata cache so they are candidates
  // for LRU-based tier eviction even if UpsertMetadata was never called.
  if (metadata_cache_) {
    for (const auto& record : records) {
      if (record.state == PAYLOAD_STATE_ACTIVE || record.state == PAYLOAD_STATE_DURABLE) {
        payload::manager::v1::PayloadID       id = payload::util::ToProto(record.id);
        payload::manager::v1::PayloadMetadata minimal;
        *minimal.mutable_id() = id;
        metadata_cache_->Put(id, minimal);
      }
    }
  }

  std::unordered_map<int, uint64_t> new_tier_bytes;
  std::unordered_map<int, uint64_t> new_tier_count;
  for (const auto& record : records) {
    new_tier_bytes[static_cast<int>(record.tier)] += record.size_bytes;
    new_tier_count[static_cast<int>(record.tier)] += 1;
  }
  std::unordered_map<int, uint64_t> tier_snapshot;
  {
    std::lock_guard<std::mutex> lock(tier_bytes_guard_);
    tier_bytes_   = std::move(new_tier_bytes);
    tier_snapshot = tier_bytes_;
  }
  std::unordered_map<int, uint64_t> count_snapshot;
  {
    std::lock_guard<std::mutex> lock(tier_count_guard_);
    tier_count_    = std::move(new_tier_count);
    count_snapshot = tier_count_;
  }
  for (const auto& [tier_int, bytes] : tier_snapshot) {
    payload::observability::Metrics::Instance().SetTierOccupancyBytes(TierName(static_cast<Tier>(tier_int)), bytes);
  }
  for (const auto& [tier_int, count] : count_snapshot) {
    payload::observability::Metrics::Instance().SetTierPayloadCount(TierName(static_cast<Tier>(tier_int)), count);
  }
}

void PayloadManager::ExecuteSpill(const PayloadID& id, Tier target, bool fsync, std::string_view origin) {
  const auto                          started_at    = std::chrono::steady_clock::now();
  auto                                payload_mutex = PayloadMutex(id);
  std::unique_lock<std::shared_mutex> payload_lock(*payload_mutex);

  // Read record and validate inside Phase 1 transaction.
  auto tx1    = repository_->Begin();
  auto record = repository_->GetPayload(*tx1, payload::util::FromProto(id));
  if (!record.has_value()) throw payload::util::NotFound("spill payload: payload not found; verify payload id");
  if (record->state == PAYLOAD_STATE_DELETED) {
    throw payload::util::InvalidState("spill payload: payload is deleted and cannot be spilled");
  }
  // As in PromoteUnlocked: the producer may still be writing. Spilling used to
  // copy the partial bytes, mark them DURABLE and unlink the producer's segment.
  if (record->state == PAYLOAD_STATE_ALLOCATED) {
    throw payload::util::InvalidState("spill payload: payload is not committed; commit it before moving it between tiers");
  }

  const Tier source_tier = record->tier;

  // A spill moves down. Moving up is Promote, which has its own trigger label
  // and lease handling; through here it was recorded as a spill.
  if (target != source_tier && target != TIER_VOID && !PlacementEngine::IsHigherTier(source_tier, target)) {
    throw payload::util::InvalidArgument("spill payload: target tier " + Tier_Name(target) + " is not below the payload's tier " +
                                         Tier_Name(source_tier) + "; use Promote to move it up");
  }

  // Enforce require_durable: if set, only allow spill to a durable tier.
  if (record->require_durable && !IsDurableTier(target)) {
    throw payload::util::InvalidState("spill payload: eviction policy requires durable target tier");
  }

  // Enforce min_residency_tier: target must not be below (slower than) minimum.
  if (record->min_residency_tier != 0) {
    const Tier min_tier = static_cast<Tier>(record->min_residency_tier);
    // IsHigherTier(a, b) returns true if a is faster; "below minimum" means target is slower.
    if (PlacementEngine::IsHigherTier(min_tier, target)) {
      throw payload::util::InvalidState("spill payload: target tier is below the payload's min_residency_tier");
    }
  }

  {
    std::lock_guard<std::mutex> pins_lock(pins_guard_);
    if (source_tier != target && IsPinnedLocked(Key(id), payload::util::ToUnixMillis(payload::util::Now()))) {
      throw payload::util::LeaseConflict("spill payload: payload is pinned; unpin or wait for pin expiry before spilling");
    }
  }

  // Respect active read leases: spilling moves bytes to a new location, which
  // invalidates any descriptor held by a leaseholder.  This mirrors the check
  // in PromoteUnlocked and prevents silent data-location races.
  if (source_tier != target && lease_mgr_->HasActiveLeases(id)) {
    throw payload::util::LeaseConflict("spill payload: active lease present; release leases before spilling");
  }

  if (source_tier != target) {
    // --- Void path: delete the payload instead of moving it ---
    if (target == TIER_VOID) {
      ThrowIfDbError(repository_->DeletePayload(*tx1, payload::util::FromProto(id)), "spill void: delete");
      tx1->Commit();

      auto src_it = storage_.find(source_tier);
      if (src_it != storage_.end() && src_it->second) {
        try {
          src_it->second->Remove(id);
        } catch (const std::exception& e) {
          PAYLOAD_LOG_WARN("spill void: source removal failed after DB commit (orphaned source bytes)",
                           {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                            payload::observability::StringField("error", e.what())});
          payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(source_tier));
        }
      }

      {
        std::unique_lock lock(snapshot_cache_mutex_);
        snapshot_cache_.erase(Key(id));
      }
      {
        std::lock_guard<std::mutex> pins_lock(pins_guard_);
        pins_.erase(Key(id));
      }
      {
        std::lock_guard<std::mutex> lock(no_evict_guard_);
        no_evict_ids_.erase(Key(id));
      }
      {
        std::lock_guard<std::mutex> lock(spill_targets_guard_);
        spill_targets_.erase(Key(id));
      }
      ClearEvictionFailure(Key(id));

      // Not RecordSpill: nothing was moved. METRICS.md defines
      // payload.spill.bytes as bytes *moved* by spills, and counting a discard
      // there inflates it — a VOID-terminated tier would report steady spill
      // throughput while writing nothing anywhere. It is a "voided" lifecycle
      // event instead.
      UpdateTierBytes(source_tier, -static_cast<int64_t>(record->size_bytes));
      UpdateTierCount(source_tier, -1);
      if (metadata_cache_) {
        metadata_cache_->Remove(id);
      }
      payload::observability::Metrics::Instance().RecordLifecycle("voided", TierName(source_tier));

      // The payload is gone, exactly as after Delete. The map entry for its
      // mutex is dropped by the handle when the last holder lets go; erasing it
      // here, while other threads could still be waiting on this mutex, would
      // let a later arrival get a different mutex for the same id.
      return;
    }

    auto src_it = storage_.find(source_tier);
    auto dst_it = storage_.find(target);
    if (src_it == storage_.end() || !src_it->second) {
      throw payload::util::InvalidState("spill payload: source storage tier is not available");
    }
    if (dst_it == storage_.end() || !dst_it->second) {
      throw payload::util::InvalidState("spill payload: target storage tier is not available");
    }

    // Admission control on the target, as Promote applies. Spills used to add
    // their bytes to the target only after copying, so a burst of them could
    // push the hot disk past its configured capacity. Released unless the
    // move commits.
    auto reservation = ReserveTierBytes(target, record->size_bytes, "spill payload");

    // --- Phase 1: mark SPILLING before touching bytes ---
    record->state = PAYLOAD_STATE_SPILLING;
    record->version++;
    ThrowIfDbError(repository_->UpdatePayload(*tx1, *record), "spill payload: phase 1");
    tx1->Commit();

    // --- Copy, then commit the new tier; revert to ACTIVE/DURABLE if either fails ---
    // Everything from here to the phase 2 commit is inside the revert's
    // scope. Refreshing the cached descriptor used to sit just above it, and
    // it asks the source store for the payload's size: with the bytes gone
    // (a RAM payload after a restart) it threw, the record stayed SPILLING,
    // and eviction picked the same payload on every tick for good.
    bool copied = false;
    try {
      {
        auto spilling_descriptor = ToPayloadDescriptor(*record, shm_prefix_);
        PopulateLocation(&spilling_descriptor);
        CacheSnapshot(spilling_descriptor);
      }
      auto buffer = src_it->second->Read(id);
      dst_it->second->Write(id, buffer, fsync);
      copied = true;

      // --- Phase 2: commit new tier + DURABLE/ACTIVE state ---
      // Inside the revert's scope: a failed commit here used to leave the
      // record SPILLING on the source tier, with a second copy on the target
      // that nothing referred to.
      auto tx2        = repository_->Begin();
      auto committed  = *record;
      committed.tier  = target;
      committed.state = IsDurableTier(target) ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
      committed.version += 1;
      ThrowIfDbError(repository_->UpdatePayload(*tx2, committed), "spill payload: phase 2");
      tx2->Commit();
      *record = committed;
    } catch (...) {
      // Read the record before touching either copy. When the connection
      // drops during COMMIT the server may have applied it although the
      // client saw an error; removing the target first, as this used to,
      // then deleted the only copy the catalog pointed at.
      const auto back = ReadBackRecord(id);
      if (back.readable && back.record && back.record->tier == target) {
        PAYLOAD_LOG_WARN("spill: the commit was reported failed but had landed; keeping the moved copy",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id)))});
        *record = *back.record;
      } else {
        // The record still names the source (or the payload is gone), so the
        // target copy is the orphan. Unreadable: leave everything as it is;
        // a startup recovers a payload left SPILLING.
        if (back.readable) {
          if (copied) {
            try {
              dst_it->second->Remove(id);
            } catch (const std::exception& remove_err) {
              PAYLOAD_LOG_WARN("spill: could not remove the target copy after a failed commit (orphaned target bytes)",
                               {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                                payload::observability::StringField("error", remove_err.what())});
              payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(target));
            }
          }
          if (back.record) {
            auto revert_rec    = *back.record;
            revert_rec.state   = IsDurableTier(static_cast<Tier>(revert_rec.tier)) ? PAYLOAD_STATE_DURABLE : PAYLOAD_STATE_ACTIVE;
            revert_rec.version = revert_rec.version + 1;
            bool reverted      = false;
            try {
              auto tx_revert = repository_->Begin();
              ThrowIfDbError(repository_->UpdatePayload(*tx_revert, revert_rec), "spill revert");
              tx_revert->Commit();
              reverted = true;
            } catch (const std::exception& revert_err) {
              PAYLOAD_LOG_WARN("spill: failed to revert SPILLING state after copy failure",
                               {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                                payload::observability::StringField("error", revert_err.what())});
            }
            if (reverted) {
              // Separately from the revert itself: a location that cannot be
              // filled in (the source bytes are gone) is not a failed revert.
              // Drop the cached descriptor then, so the next read rebuilds it
              // from the record rather than serving the SPILLING one.
              auto reverted_descriptor = ToPayloadDescriptor(revert_rec, shm_prefix_);
              try {
                PopulateLocation(&reverted_descriptor);
                CacheSnapshot(reverted_descriptor);
              } catch (const std::exception&) {
                std::unique_lock lock(snapshot_cache_mutex_);
                snapshot_cache_.erase(Key(id));
              }
            }
          }
        }
        throw;
      }
    }
    reservation.Commit(); // the target's bytes were reserved up front; keep them
  } else {
    // No-op tier change: just commit without altering state.
    tx1->Commit();
  }

  // Remove source data only after DB commit so a crash cannot lose bytes.
  // Suppress Remove() exceptions: the DB commit is authoritative; orphaned
  // source bytes are preferable to surfacing an error after a successful commit.
  if (source_tier != target) {
    auto src_it = storage_.find(source_tier);
    if (src_it != storage_.end() && src_it->second) {
      try {
        src_it->second->Remove(id);
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("spill: source removal failed after DB commit (orphaned source bytes)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("error", e.what())});
        payload::observability::Metrics::Instance().RecordStorageOrphan(TierName(source_tier));
      }
    }
  }

  // The move is committed, so nothing from here may fail the call: the
  // accounting below has to run, and the caller must not be told a spill that
  // happened did not. A location that cannot be filled in leaves the cache
  // without an entry, for the next read to rebuild.
  auto descriptor = ToPayloadDescriptor(*record, shm_prefix_);
  bool located    = true;
  try {
    PopulateLocation(&descriptor);
    CacheSnapshot(descriptor);
  } catch (const std::exception& e) {
    located = false;
    PAYLOAD_LOG_WARN("spill: could not describe the payload's new location after the move; it will be rebuilt on the next read",
                     {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                      payload::observability::StringField("error", e.what())});
    std::unique_lock lock(snapshot_cache_mutex_);
    snapshot_cache_.erase(Key(id));
  }
  ClearEvictionFailure(Key(id));
  // Write sidecar after a successful spill to a durable tier.
  if (located && source_tier != target && IsDurableTier(target)) {
    const auto dst_it = storage_.find(target);
    if (dst_it != storage_.end() && dst_it->second) {
      try {
        dst_it->second->WriteSidecar(id, BuildSidecar(descriptor));
      } catch (const std::exception& e) {
        PAYLOAD_LOG_WARN("spill: sidecar write failed (non-fatal)",
                         {payload::observability::StringField("payload_id", payload::util::ToString(Key(id))),
                          payload::observability::StringField("error", e.what())});
      }
    }
  }
  if (source_tier != target) {
    payload::observability::Metrics::Instance().RecordSpill(origin, TierName(source_tier), TierName(target), record->size_bytes,
                                                            std::chrono::duration<double>(std::chrono::steady_clock::now() - started_at).count());
    // The target's bytes were reserved up front and kept at the commit.
    UpdateTierBytes(source_tier, -static_cast<int64_t>(record->size_bytes));
    UpdateTierCount(source_tier, -1);
    UpdateTierCount(target, 1);
  }
}

Tier PayloadManager::EvictionTarget(const PayloadID& id, Tier tier) const {
  switch (tier) {
    case TIER_RAM:
      return GetSpillTarget(id);
    case TIER_GPU:
      return TIER_RAM;
    case TIER_DISK_HOT:
      return GetDiskHotSpillTarget(id);
    case TIER_DISK_COLD:
      return GetDiskColdSpillTarget(id);
    default:
      return TIER_UNSPECIFIED;
  }
}

std::string_view PayloadManager::EvictionSkipReason(const PayloadID& id, Tier tier) noexcept {
  // The tiering loop calls this for every candidate, and an exception out of
  // that thread ends the process. One did: the metadata cache accepted a key
  // that was not 16 bytes, and Key() threw on it here.
  try {
    return EvictionSkipReasonImpl(id, tier);
  } catch (...) {
    return "gone";
  }
}

void PayloadManager::DropEvictionCandidate(const PayloadID& id) noexcept {
  try {
    if (metadata_cache_) metadata_cache_->Remove(id);
  } catch (...) {
    // best-effort: the candidate is skipped either way
  }
}

std::string_view PayloadManager::EvictionSkipReasonImpl(const PayloadID& id, Tier tier) {
  if (id.value().size() != 16) {
    DropEvictionCandidate(id);
    return "gone";
  }
  const auto key = Key(id);
  if (IsEvictionExempt(id)) return "exempt";

  {
    std::lock_guard<std::mutex> lock(eviction_backoff_guard_);
    const auto                  it = eviction_backoff_.find(key);
    if (it != eviction_backoff_.end() && std::chrono::steady_clock::now() < it->second.retry_at) return "backoff";
  }

  PayloadDescriptor desc;
  {
    // try_lock, never lock: a spill or promote holds the payload exclusively
    // for the whole copy, and waiting for it here stopped the loop, so for
    // the length of one slow copy nothing else was evicted, expired or
    // lease-swept on any tier.
    auto                                payload_mutex = PayloadMutex(id);
    std::shared_lock<std::shared_mutex> payload_lock(*payload_mutex, std::try_to_lock);
    if (!payload_lock.owns_lock()) return "busy";
    try {
      desc = ResolveSnapshotLocked(id);
    } catch (const payload::util::NotFound&) {
      // Stale: the payload was deleted and something put its key back, or
      // it never was one. Either way the walk need not meet it again.
      DropEvictionCandidate(id);
      return "gone";
    } catch (const std::exception&) {
      return "gone"; // could not be read just now; it may still exist
    }
  }
  if (desc.tier() != tier) return "wrong_tier";
  if (desc.state() != PAYLOAD_STATE_ACTIVE && desc.state() != PAYLOAD_STATE_DURABLE) return "busy";

  {
    std::lock_guard<std::mutex> pins_lock(pins_guard_);
    if (IsPinnedLocked(key, payload::util::ToUnixMillis(payload::util::Now()))) return "pinned";
  }
  if (lease_mgr_->HasActiveLeases(id)) return "leased";

  const Tier target = EvictionTarget(id, tier);
  if (target == TIER_VOID) return {};
  if (target == TIER_UNSPECIFIED || storage_.find(target) == storage_.end()) return "target_unavailable";
  // Allocate refuses a spill target that is not below the payload's tier,
  // but the catalog may hold one from before it did, and a GPU payload whose
  // target is RAM has nowhere further to go once it is there.
  if (!PlacementEngine::IsHigherTier(tier, target)) return "policy";

  // The eviction policy lives on the record. One read, and only for the
  // candidate that got this far, which is normally the first one.
  std::optional<db::model::PayloadRecord> record;
  try {
    auto tx = repository_->Begin();
    record  = repository_->GetPayload(*tx, key);
    tx->Commit();
  } catch (const std::exception&) {
    return "gone";
  }
  if (!record) return "gone";
  if (record->require_durable && !IsDurableTier(target)) return "policy";
  if (record->min_residency_tier != 0 && PlacementEngine::IsHigherTier(static_cast<Tier>(record->min_residency_tier), target)) return "policy";

  const uint64_t limit = TierLimit(target);
  if (limit != std::numeric_limits<uint64_t>::max()) {
    std::lock_guard<std::mutex> lock(tier_bytes_guard_);
    const auto                  it      = tier_bytes_.find(static_cast<int>(target));
    const uint64_t              current = it == tier_bytes_.end() ? 0 : it->second;
    if (current > limit || record->size_bytes > limit - current) return "target_full";
  }
  return {};
}

void PayloadManager::RecordEvictionFailure(const PayloadID& id) {
  if (id.value().size() != 16) return;
  const auto                  now = std::chrono::steady_clock::now();
  std::lock_guard<std::mutex> lock(eviction_backoff_guard_);
  auto&                       entry = eviction_backoff_[Key(id)];
  entry.failures                    = std::min<uint32_t>(entry.failures + 1, 32);
  // base, 2*base, 4*base ... up to max, without shifting past the width.
  uint64_t delay_ms = eviction_backoff_base_ms_;
  for (uint32_t i = 1; i < entry.failures && delay_ms < eviction_backoff_max_ms_; ++i) delay_ms *= 2;
  delay_ms       = std::min(delay_ms, eviction_backoff_max_ms_);
  entry.retry_at = now + std::chrono::milliseconds(delay_ms);
}

void PayloadManager::ClearEvictionFailure(const payload::util::UUID& key) {
  std::lock_guard<std::mutex> lock(eviction_backoff_guard_);
  eviction_backoff_.erase(key);
}

void PayloadManager::SweepEvictionBackoff() {
  // An entry is renewed each time its payload is tried again and fails, and
  // erased when a spill succeeds or the payload is deleted. One that has sat
  // past its retry time for a whole further maximum back-off belongs to a
  // payload nothing is trying to evict any more.
  const auto                  now   = std::chrono::steady_clock::now();
  const auto                  grace = std::chrono::milliseconds(eviction_backoff_max_ms_);
  std::lock_guard<std::mutex> lock(eviction_backoff_guard_);
  for (auto it = eviction_backoff_.begin(); it != eviction_backoff_.end();) {
    it = (now > it->second.retry_at + grace) ? eviction_backoff_.erase(it) : std::next(it);
  }
}

void PayloadManager::TouchRecency(const PayloadID& id) {
  if (metadata_cache_) metadata_cache_->Touch(id);
}

bool PayloadManager::PutMetadataIfLive(const PayloadID& id, const payload::manager::v1::PayloadMetadata& metadata) {
  if (!metadata_cache_) return false;
  const auto key = Key(id);
  // Shared is enough: Delete and the VOID spill remove the cache entry under
  // the exclusive lock, so neither can run between the check and the Put.
  auto                                payload_mutex = PayloadMutex(id);
  std::shared_lock<std::shared_mutex> payload_lock(*payload_mutex);

  bool live = false;
  {
    std::shared_lock cache_lock(snapshot_cache_mutex_);
    live = snapshot_cache_.find(key) != snapshot_cache_.end();
  }
  if (!live) {
    // Not every live payload has a cached descriptor (object payloads are
    // not cached at startup), so ask the catalog.
    auto tx = repository_->Begin();
    live    = repository_->GetPayload(*tx, key).has_value();
    tx->Commit();
  }
  if (!live) return false;
  metadata_cache_->Put(id, metadata);
  return true;
}

payload::lease::LeaseTable::SweepResult PayloadManager::SweepExpiredLeases() {
  return lease_mgr_->SweepExpired();
}

std::unordered_map<int, uint64_t> PayloadManager::GetTierBytes() const {
  std::lock_guard<std::mutex> lock(tier_bytes_guard_);
  return tier_bytes_;
}

bool PayloadManager::IsEvictionExempt(const PayloadID& id) const {
  std::lock_guard<std::mutex> lock(no_evict_guard_);
  return no_evict_ids_.count(Key(id)) > 0;
}

Tier PayloadManager::GetSpillTarget(const PayloadID& id) const {
  std::lock_guard<std::mutex> lock(spill_targets_guard_);
  const auto                  it = spill_targets_.find(Key(id));
  return (it != spill_targets_.end()) ? it->second : TIER_DISK_HOT;
}

Tier PayloadManager::GetDiskHotSpillTarget(const PayloadID& id) const {
  {
    std::lock_guard<std::mutex> lock(spill_targets_guard_);
    const auto                  it = spill_targets_.find(Key(id));
    // Honor explicit TIER_VOID overrides: the payload asked to be discarded
    // rather than demoted, and that outranks the configured chain.
    if (it != spill_targets_.end() && it->second == TIER_VOID) {
      return TIER_VOID;
    }
  }
  // Otherwise take the next step down the chain that actually exists. The cold
  // level is opt-in, so when it is not configured this stays TIER_OBJECT — the
  // behaviour every config predating TIER_DISK_COLD relies on.
  if (storage_.count(TIER_DISK_COLD) > 0) {
    return TIER_DISK_COLD;
  }
  return TIER_OBJECT;
}

Tier PayloadManager::GetDiskColdSpillTarget(const PayloadID& id) const {
  std::lock_guard<std::mutex> lock(spill_targets_guard_);
  const auto                  it = spill_targets_.find(Key(id));
  if (it != spill_targets_.end() && it->second == TIER_VOID) {
    return TIER_VOID;
  }
  // TIER_DISK_COLD is the last local level, so object storage is the only
  // remaining step down.
  return TIER_OBJECT;
}

} // namespace payload::core
