#pragma once

#include <arrow/buffer.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "payload/manager/core/v1/id.pb.h"
#include "payload/manager/core/v1/types.pb.h"
#include "payload/manager/v1.hpp"

namespace payload::storage {

/*
  Tier storage abstraction.

  Every payload is represented as an Arrow Buffer.
  The manager never manipulates raw pointers — only buffers.

  Implementations:
    RAM      → in-memory Arrow buffers
    DISK     → Arrow file IO
    OBJECT   → Arrow S3 / MinIO
    GPU      → (future) Arrow CUDA buffers
*/

class StorageBackend {
 public:
  virtual ~StorageBackend() = default;

  // ------------------------------------------------------------------
  // Allocate
  // ------------------------------------------------------------------
  /*
    Allocate writable storage in this tier.

    Returns a mutable buffer the caller writes into.
    Only valid for writable tiers (RAM/GPU).
  */
  virtual std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) = 0;

  // ------------------------------------------------------------------
  // Read
  // ------------------------------------------------------------------
  /*
    Read entire payload into an Arrow buffer.

    Implementations may mmap / zero-copy when possible.
  */
  virtual std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) = 0;

  // ------------------------------------------------------------------
  // Size
  // ------------------------------------------------------------------
  /*
    Return payload size in bytes.

    Backends with cheap metadata lookups (disk/object) should override this.
    The default implementation falls back to Read() and inspects buffer size.
  */
  virtual uint64_t Size(const payload::manager::v1::PayloadID& id) {
    return static_cast<uint64_t>(Read(id)->size());
  }

  /*
    Size of what is stored for the payload, or nullopt when nothing is.
    For checking bytes somebody else wrote, such as a client upload.
  */
  virtual std::optional<uint64_t> StoredSize(const payload::manager::v1::PayloadID& id) {
    try {
      return Size(id);
    } catch (const std::exception&) {
      return std::nullopt;
    }
  }

  // ------------------------------------------------------------------
  // Write
  // ------------------------------------------------------------------
  /*
    Persist a buffer into this tier.

    Used for:
      spill RAM → DISK
      promote DISK → RAM
      replicate DISK → OBJECT
  */
  virtual void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool fsync) = 0;

  // ------------------------------------------------------------------
  // Delete
  // ------------------------------------------------------------------
  /*
    Remove bytes from this tier.

    Called after eviction or delete.
  */
  virtual void Remove(const payload::manager::v1::PayloadID& id) = 0;

  // ------------------------------------------------------------------
  // Sidecar metadata
  // ------------------------------------------------------------------
  /*
    Write a JSON sidecar (<uuid>.meta.json) alongside the payload data.

    Only implemented by durable tiers (disk, object).  RAM/GPU ignore it.
  */
  virtual void WriteSidecar(const payload::manager::v1::PayloadID&, const payload::manager::catalog::v1::PayloadArchiveMetadata&) {
  }

  // ------------------------------------------------------------------
  // Durability
  // ------------------------------------------------------------------
  /*
    Make bytes a client wrote into an allocated payload durable, before
    CommitPayload records it as DURABLE. A no-op for every tier but the local
    disk ones, and for those unless their tier config asks for fsync.
  */
  virtual void Sync(const payload::manager::v1::PayloadID&) {
  }

  // ------------------------------------------------------------------
  // Live free space
  // ------------------------------------------------------------------
  /*
    Bytes this tier can still accept right now, if the backend can tell.

    This is deliberately distinct from the configured capacity. The configured
    cap only bounds what *this* process has handed out; something else sharing
    the same medium — another container on the same /dev/shm, a leaked
    mapping — can consume it without this process ever knowing. For TIER_RAM
    that matters: once the tmpfs is full, shm_open, ftruncate and mmap all still
    succeed, and the producer discovers the problem as SIGBUS on first write.

    Returns nullopt when the backend has no cheap answer, in which case the
    caller falls back to the configured capacity alone.
  */
  virtual std::optional<uint64_t> AvailableBytes() const {
    return std::nullopt;
  }

  // ------------------------------------------------------------------
  // Tier type
  // ------------------------------------------------------------------
  virtual payload::manager::v1::Tier TierType() const = 0;
};

using StorageBackendPtr = std::shared_ptr<StorageBackend>;

} // namespace payload::storage
