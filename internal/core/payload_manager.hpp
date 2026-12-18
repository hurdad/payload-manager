#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "internal/db/api/repository.hpp"
#include "internal/lease/lease_table.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/storage/storage_factory.hpp"
#include "internal/tiering/pressure_state.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/core/v1/id.pb.h"
#include "payload/manager/core/v1/placement.pb.h"
#include "payload/manager/core/v1/policy.pb.h"
#include "payload/manager/core/v1/types.pb.h"
#include "payload/manager/runtime/v1/lease.pb.h"
#include "payload/manager/v1.hpp"

namespace payload::lease {
class LeaseManager;
}

namespace payload::metadata {
class MetadataCache;
}

namespace payload::core {

class PayloadManager {
 public:
  PayloadManager(payload::storage::StorageFactory::TierMap storage, std::shared_ptr<payload::lease::LeaseManager> lease_mgr,
                 std::shared_ptr<payload::db::Repository> repository, std::shared_ptr<payload::metadata::MetadataCache> metadata_cache = nullptr);

  using Labels = std::map<std::string, std::string>;
  // Most labels one payload may carry. UpdateLabels enforces it on the result.
  static constexpr size_t kMaxLabels = 64;
  // Longest TTL or pin duration accepted: 100 years. now + duration used to
  // be unchecked uint64 addition, so a duration near UINT64_MAX wrapped to a
  // time in the past and the next sweep expired the payload (or the pin) at
  // once; anything past INT64_MAX also overflowed Postgres' BIGINT column.
  static constexpr uint64_t kMaxDurationMs = uint64_t{100} * 365 * 24 * 3600 * 1000;

  payload::manager::v1::PayloadDescriptor Allocate(uint64_t size_bytes, payload::manager::v1::Tier preferred, uint64_t ttl_ms = 0,
                                                   bool no_evict = false, const payload::manager::core::v1::EvictionPolicy& eviction_policy = {},
                                                   const Labels& labels = {});

  // Apply `remove` then `set` to the payload's labels atomically; returns the
  // result. Callers validate keys and values (see ValidateLabels).
  Labels UpdateLabels(const payload::manager::v1::PayloadID& id, const Labels& set, const std::vector<std::string>& remove);
  void   ExpireStale();
  payload::manager::v1::PayloadDescriptor Commit(const payload::manager::v1::PayloadID& id);
  void                                    Delete(const payload::manager::v1::PayloadID& id, bool force);

  // Returns the upload URI for a TIER_OBJECT payload (e.g. "s3://bucket/prefix/<uuid>.bin").
  // Empty string when no object store is configured.
  std::string GetObjectUploadPath(const payload::manager::v1::PayloadID& id) const;

  // Register an externally-uploaded object-tier payload as DURABLE.
  // Called after the client has uploaded bytes to GetObjectUploadPath(id).
  // Transitions the payload ALLOCATED→DURABLE and writes the sidecar JSON.
  void Import(const payload::manager::v1::PayloadID& id, uint64_t size_bytes);

  bool                       IsEvictionExempt(const payload::manager::v1::PayloadID& id) const;
  payload::manager::v1::Tier GetSpillTarget(const payload::manager::v1::PayloadID& id) const;
  // Returns the demotion target for a payload on the hot local level. Respects
  // per-payload TIER_VOID overrides; otherwise TIER_DISK_COLD when a cold tier
  // is configured, and TIER_OBJECT when it is not.
  payload::manager::v1::Tier GetDiskHotSpillTarget(const payload::manager::v1::PayloadID& id) const;

  // Demotion target for a payload on the cold local level. TIER_DISK_COLD is
  // the last local stop, so this is TIER_OBJECT unless the payload explicitly
  // asked to be discarded.
  payload::manager::v1::Tier GetDiskColdSpillTarget(const payload::manager::v1::PayloadID& id) const;

  // Where the tiering loop moves a payload that lives on `tier`: the payload's
  // own spill target from RAM, RAM from GPU, and the next level down from the
  // two disk levels. TIER_UNSPECIFIED for a tier nothing is evicted from.
  payload::manager::v1::Tier EvictionTarget(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier tier) const;

  // Empty when the tiering loop may evict this payload from `tier` right now.
  // Otherwise why not, as a bounded label:
  //   exempt | gone | wrong_tier      the payload is not a candidate at all
  //   busy                            not committed, or being moved, deleted
  //                                   or otherwise held exclusively right now
  //   backoff                         a recent eviction of it failed; it is
  //                                   left alone until its back-off runs out
  //   pinned | leased                 held in place by a pin or a read lease
  //   policy                          require_durable or min_residency_tier
  //                                   forbids the target, or its spill target
  //                                   is not below this tier
  //   target_unavailable | target_full
  // Without this the loop picked the least recently used payload whatever its
  // state, so one pinned or leased payload at the head of the LRU was retried
  // every tick and nothing behind it was ever evicted.
  //
  // Never throws and never waits: it runs on the tiering loop, for every
  // candidate. A payload whose lock is held exclusively (a spill or promote
  // copying it, a delete) is "busy", not waited for. An id that is not a
  // payload id, or names no payload, is "gone" and is dropped from the
  // metadata cache so the walk does not meet it again.
  std::string_view EvictionSkipReason(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier tier) noexcept;

  // A background eviction of this payload failed. It is skipped as "backoff"
  // for a while, doubling with each failure in a row up to a ceiling, so the
  // loop moves on to the next candidate instead of picking the same one every
  // tick. A spill that succeeds, or a delete, clears it.
  void RecordEvictionFailure(const payload::manager::v1::PayloadID& id);

  // Cache `metadata` for a payload that still exists; false, and nothing
  // cached, when it does not. Under the payload's lock, which Delete takes
  // exclusively before it clears the cache: a metadata update that committed
  // just before a delete used to put its entry back after the delete had
  // removed it, and nothing ever removed it again.
  bool PutMetadataIfLive(const payload::manager::v1::PayloadID& id, const payload::manager::v1::PayloadMetadata& metadata);

  // Drop leases that expired without being released; run by the tiering loop.
  payload::lease::LeaseTable::SweepResult SweepExpiredLeases();

  // Returns a snapshot of per-tier byte totals (keyed by Tier enum int value).
  std::unordered_map<int, uint64_t> GetTierBytes() const;

  payload::manager::v1::PayloadDescriptor        ResolveSnapshot(const payload::manager::v1::PayloadID& id);
  payload::manager::v1::AcquireReadLeaseResponse AcquireReadLease(
      const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier min_tier, uint64_t min_duration_ms,
      payload::manager::core::v1::PromotionPolicy promotion_policy = payload::manager::core::v1::PROMOTION_POLICY_UNSPECIFIED);

  void HydrateCaches();

  /// Number of live per-payload mutexes.
  ///
  /// Exposed for tests. Every path that destroys a payload has to drop its
  /// mutex, and there is more than one such path (Delete, and spilling to
  /// TIER_VOID). Nothing else observes this map, so a path that forgets is
  /// invisible until the process runs out of memory — which is how the VOID
  /// path went unnoticed. Asserting on this count is what keeps a third such
  /// path from repeating it.
  size_t TrackedPayloadMutexCount() const;

  void                                    ReleaseLease(const payload::manager::v1::LeaseID& lease_id);
  payload::manager::v1::PayloadDescriptor Promote(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier target);
  // origin labels the spill metrics: "background" for the spill workers,
  // "rpc" for a blocking Spill call.
  void ExecuteSpill(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier target, bool fsync, std::string_view origin = "background");
  void Prefetch(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier target);
  void Pin(const payload::manager::v1::PayloadID& id, uint64_t duration_ms);
  void Unpin(const payload::manager::v1::PayloadID& id);
  // Whether a Pin holds the payload now. False for an id that is not one.
  bool IsPinned(const payload::manager::v1::PayloadID& id);

 private:
  static payload::util::UUID Key(const payload::manager::v1::PayloadID& id);

  // Throws InvalidArgument unless `tier` has a store in storage_.
  void RequireConfiguredTier(payload::manager::v1::Tier tier, const char* what) const;

  void CacheSnapshot(const payload::manager::v1::PayloadDescriptor& descriptor);
  void PopulateLocation(payload::manager::v1::PayloadDescriptor* descriptor);
  // ResolveSnapshot for a caller already holding the payload's lock.
  payload::manager::v1::PayloadDescriptor ResolveSnapshotLocked(const payload::manager::v1::PayloadID& id);
  // Takes the payload's exclusive lock itself; the name predates the removal
  // of the global delete_mutex_ its callers used to hold.
  // trigger labels the promote metrics: rpc | lease | prefetch.
  payload::manager::v1::PayloadDescriptor PromoteUnlocked(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier target,
                                                          std::string_view trigger);

  /*
    A reference to one payload's mutex that removes the map entry when the last
    holder lets go.

    The map used to keep an entry for every id ever looked up, and only Delete
    and the VOID spill path removed one. Every lookup of an id that does not
    exist (ResolveSnapshot, Delete, Promote, Pin, a lease) therefore added an
    entry nothing ever removed, so any client could grow the process without
    bound by sending random ids. The map now holds exactly the payloads some
    thread is using.

    Every copy and release of the shared_ptr happens under
    payload_mutexes_guard_, so "am I the last holder" is exact: a thread is
    either still holding the pointer, or has already dropped it under the
    guard.

    Declare the lock *after* the handle (`auto m = PayloadMutex(id);
    std::unique_lock lk(*m);`) so the lock is released before the handle is
    destroyed.
  */
  class PayloadMutexHandle {
   public:
    PayloadMutexHandle(PayloadManager* owner, payload::util::UUID key, std::shared_ptr<std::shared_mutex> mutex)
        : owner_(owner), key_(key), mutex_(std::move(mutex)) {
    }
    PayloadMutexHandle(PayloadMutexHandle&& other) noexcept : owner_(other.owner_), key_(other.key_), mutex_(std::move(other.mutex_)) {
      other.owner_ = nullptr;
    }
    PayloadMutexHandle(const PayloadMutexHandle&)            = delete;
    PayloadMutexHandle& operator=(const PayloadMutexHandle&) = delete;
    PayloadMutexHandle& operator=(PayloadMutexHandle&&)      = delete;
    ~PayloadMutexHandle();

    std::shared_mutex& operator*() const {
      return *mutex_;
    }

   private:
    PayloadManager*                    owner_;
    payload::util::UUID                key_;
    std::shared_ptr<std::shared_mutex> mutex_;
  };

  PayloadMutexHandle PayloadMutex(const payload::manager::v1::PayloadID& id);

  payload::storage::StorageFactory::TierMap         storage_;
  std::shared_ptr<payload::lease::LeaseManager>     lease_mgr_;
  std::shared_ptr<payload::db::Repository>          repository_;
  std::shared_ptr<payload::metadata::MetadataCache> metadata_cache_;
  std::string                                       shm_prefix_{"pm"};

  // Payloads a force Delete is waiting to remove; AcquireReadLease refuses
  // them. A count, because two force deletes of one id can overlap.
  mutable std::mutex                           deleting_guard_;
  std::unordered_map<payload::util::UUID, int> deleting_;

  class DeletingMark {
   public:
    DeletingMark(PayloadManager* owner, payload::util::UUID key);
    ~DeletingMark();
    DeletingMark(const DeletingMark&)            = delete;
    DeletingMark& operator=(const DeletingMark&) = delete;

   private:
    PayloadManager*     owner_;
    payload::util::UUID key_;
  };

  // Throws NotFound while a force Delete of this id is in progress.
  void ThrowIfDeleting(const payload::manager::v1::PayloadID& id) const;

  // Snapshot cache consistency model:
  // - ResolveSnapshot first serves reads from this cache.
  // - Repository reads are only used on cache misses and during explicit refresh (HydrateCaches).
  // - Mutations routed through PayloadManager (Allocate/Commit/Promote/Delete) refresh or invalidate
  //   cache entries synchronously with successful transaction commits.
  // - Out-of-band repository writes can be stale until HydrateCaches() is called.
  mutable std::shared_mutex                                                        snapshot_cache_mutex_;
  std::unordered_map<payload::util::UUID, payload::manager::v1::PayloadDescriptor> snapshot_cache_;

  mutable std::mutex                                                                  payload_mutexes_guard_;
  mutable std::unordered_map<payload::util::UUID, std::shared_ptr<std::shared_mutex>> payload_mutexes_;

  struct PinState {
    std::optional<uint64_t> expires_at_ms;
  };

  mutable std::mutex                                pins_guard_;
  std::unordered_map<payload::util::UUID, PinState> pins_;

  bool IsPinnedLocked(const payload::util::UUID& key, uint64_t now_ms);
  void SweepExpiredPins();

  // Payloads whose last background eviction failed; see RecordEvictionFailure.
  struct EvictionBackoff {
    uint32_t                              failures = 0;
    std::chrono::steady_clock::time_point retry_at{};
  };
  mutable std::mutex                                       eviction_backoff_guard_;
  std::unordered_map<payload::util::UUID, EvictionBackoff> eviction_backoff_;
  uint64_t                                                 eviction_backoff_base_ms_{1'000};
  uint64_t                                                 eviction_backoff_max_ms_{60'000};

  void ClearEvictionFailure(const payload::util::UUID& key);
  // Forget entries nothing has retried for a while (their payload is gone, or
  // the tier is no longer under pressure).
  void SweepEvictionBackoff();

  // Forget an eviction candidate that names no payload.
  void DropEvictionCandidate(const payload::manager::v1::PayloadID& id) noexcept;
  // EvictionSkipReason's body; may throw.
  std::string_view EvictionSkipReasonImpl(const payload::manager::v1::PayloadID& id, payload::manager::v1::Tier tier);

  // Mark the payload as just used for least-recently-used eviction.
  void TouchRecency(const payload::manager::v1::PayloadID& id);

  // IDs that must never be automatically evicted (no_evict=true or EVICTION_PRIORITY_NEVER).
  mutable std::mutex                      no_evict_guard_;
  std::unordered_set<payload::util::UUID> no_evict_ids_;

  // Preferred spill tier per payload (default TIER_DISK_HOT when absent).
  mutable std::mutex                                                  spill_targets_guard_;
  std::unordered_map<payload::util::UUID, payload::manager::v1::Tier> spill_targets_;

  // Per-tier byte totals and payload counts for occupancy metrics.
  mutable std::mutex                tier_bytes_guard_;
  std::unordered_map<int, uint64_t> tier_bytes_;
  mutable std::mutex                tier_count_guard_;
  std::unordered_map<int, uint64_t> tier_count_;

  void UpdateTierBytes(payload::manager::v1::Tier tier, int64_t delta);
  void UpdateTierCount(payload::manager::v1::Tier tier, int64_t delta);

  /*
    Admission control for a tier's hard cap.

    Without this, an allocation that does not fit still succeeds: shm_open,
    ftruncate and mmap only touch metadata and address space, so the tmpfs
    overcommit is not discovered until the *producer* writes into the mapping
    and takes SIGBUS. Refusing here turns that into a RESOURCE_EXHAUSTED the
    caller can act on.

    The check and the increment happen under one lock, so concurrent
    allocations cannot each observe room for the last slot and both proceed.
    The returned guard releases the reservation unless Commit() is called, so
    a failed backend allocation or database insert does not leak tier bytes.
  */
  class TierReservation {
   public:
    TierReservation(PayloadManager* owner, payload::manager::v1::Tier tier, uint64_t bytes) : owner_(owner), tier_(tier), bytes_(bytes) {
    }
    TierReservation(TierReservation&& other) noexcept : owner_(other.owner_), tier_(other.tier_), bytes_(other.bytes_) {
      other.owner_ = nullptr;
    }
    TierReservation(const TierReservation&)            = delete;
    TierReservation& operator=(const TierReservation&) = delete;
    TierReservation& operator=(TierReservation&&)      = delete;

    ~TierReservation() {
      if (owner_ != nullptr) {
        owner_->UpdateTierBytes(tier_, -static_cast<int64_t>(bytes_));
      }
    }

    // Keep the bytes: the payload is now durably recorded.
    void Commit() {
      owner_ = nullptr;
    }

   private:
    PayloadManager*            owner_;
    payload::manager::v1::Tier tier_;
    uint64_t                   bytes_;
  };

  // Throws payload::util::ResourceExhausted when the tier cannot take the bytes.
  // `operation` ("allocate payload", "spill payload", "promote payload")
  // prefixes the error, and only an allocation counts as an allocation
  // failure: a spill refused for a full target is not a producer's failure.
  TierReservation ReserveTierBytes(payload::manager::v1::Tier tier, uint64_t size_bytes, std::string_view operation = "allocate payload");

  // The payload's catalog record, read in a transaction of its own after a
  // move failed. `readable` is false when the catalog could not be read at
  // all, in which case nothing is known about whether the move's commit
  // landed and neither copy may be removed.
  struct ReadBack {
    bool                                    readable = false;
    std::optional<db::model::PayloadRecord> record;
  };
  ReadBack ReadBackRecord(const payload::manager::v1::PayloadID& id);

  // Hard cap for a tier, or UINT64_MAX when uncapped / not configured.
  uint64_t TierLimit(payload::manager::v1::Tier tier) const;

  // Optional: when unset (the default, and the case in most unit tests) no
  // admission control is applied and behaviour matches the original code.
  std::shared_ptr<payload::tiering::PressureState> pressure_state_;

  // Applied when a caller allocates without stating a TTL. 0 keeps the original
  // behaviour of "no TTL at all".
  uint64_t default_payload_ttl_ms_{0};

  uint64_t force_delete_lease_wait_ms_{5'000};

  // Delete, with a caller-chosen deadline for the force wait, so ExpireStale
  // can give a whole batch one deadline instead of one each.
  // event is the lifecycle event recorded: "deleted", or "expired" for the TTL sweep.
  void DeleteUntil(const payload::manager::v1::PayloadID& id, bool force, std::chrono::steady_clock::time_point deadline,
                   std::string_view event = "deleted");

 public:
  // Wired by the factory once the configured tier limits are known.
  void SetPressureState(std::shared_ptr<payload::tiering::PressureState> state) {
    pressure_state_ = std::move(state);
  }

  // How long a force Delete waits for lease holders to release before
  // deleting anyway. Settable for tests; 5 s in production.
  void SetForceDeleteLeaseWaitMs(uint64_t wait_ms) {
    force_delete_lease_wait_ms_ = wait_ms;
  }

  // First and longest back-off after a failed background eviction. Settable
  // for tests; 1 s doubling to 60 s in production.
  void SetEvictionBackoffMs(uint64_t base_ms, uint64_t max_ms) {
    eviction_backoff_base_ms_ = base_ms;
    eviction_backoff_max_ms_  = max_ms;
  }

  // Wired by the factory from RuntimeConfig.default_payload_ttl_ms.
  void SetDefaultPayloadTtlMs(uint64_t ttl_ms) {
    RequireDuration(ttl_ms, "default_payload_ttl_ms");
    default_payload_ttl_ms_ = ttl_ms;
  }

  // InvalidArgument when duration_ms is over kMaxDurationMs.
  static void RequireDuration(uint64_t duration_ms, const char* what);
};

} // namespace payload::core
