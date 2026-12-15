#pragma once

#include <arrow/buffer.h>

#include <filesystem>

#include "internal/storage/storage_backend.hpp"
#include "internal/util/file_mode.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

/*
  Durable disk storage using Arrow IO.

  Properties:
    - atomic replace writes: a tmp file, then rename
    - fsync when the tier's config sets it or the caller asks: the file before
      the rename and the directory after it, so a payload the catalog calls
      DURABLE survives a power loss
    - mmap friendly reads later
*/

class DiskArrowStore final : public StorageBackend {
 public:
  // `tier` names which durable local level this instance backs. The cold level
  // (TIER_DISK_COLD) is the same on-disk format under a different root, so it
  // is the same class with a different tier identity rather than a subclass.
  // data_permissions (storage.data_mode / data_group) go on every payload
  // file and sidecar this store creates; empty keeps the historic modes.
  // `fsync` is the tier's storage.disk_*.fsync: every Write and Sync then
  // reaches the disk, whatever the caller passes.
  //
  // Construction removes *.tmp files under root: only a Write in progress
  // makes one, and none is in progress before the store exists, so any found
  // are what a crash mid-write left behind.
  explicit DiskArrowStore(const std::filesystem::path& root, payload::manager::v1::Tier tier = payload::manager::v1::TIER_DISK_HOT,
                          payload::util::FilePermissions data_permissions = {}, bool fsync = false);

  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) override;

  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override;

  uint64_t Size(const payload::manager::v1::PayloadID& id) override;

  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool fsync) override;

  void Remove(const payload::manager::v1::PayloadID& id) override;

  void Sync(const payload::manager::v1::PayloadID& id) override;

  void WriteSidecar(const payload::manager::v1::PayloadID& id, const payload::manager::catalog::v1::PayloadArchiveMetadata& meta) override;

  payload::manager::v1::Tier TierType() const override {
    return tier_;
  }

  // Absolute path of the payload's file, for the descriptor clients open it by.
  std::filesystem::path PayloadFile(const payload::manager::v1::PayloadID& id) const;

 private:
  std::filesystem::path          root_; // absolute
  payload::manager::v1::Tier     tier_;
  payload::util::FilePermissions data_permissions_;
  bool                           fsync_;
};

} // namespace payload::storage
