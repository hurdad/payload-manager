#pragma once

#include <arrow/gpu/cuda_api.h>

#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "cuda_context.hpp"
#include "internal/storage/storage_backend.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

/*
  GPU storage tier using Arrow CUDA buffers.

  Provides:
    - CUDA allocations
    - IPC handles for cross-process reads
    - spill to RAM/DISK via copy
*/

class CudaArrowStore final : public StorageBackend {
 public:
  explicit CudaArrowStore(int device_id = 0);
  // Frees every exported buffer still held; see exported_.
  ~CudaArrowStore() override;

  CudaArrowStore(const CudaArrowStore&)            = delete;
  CudaArrowStore& operator=(const CudaArrowStore&) = delete;

  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) override;

  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override;

  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool fsync) override;

  void Remove(const payload::manager::v1::PayloadID& id) override;

  // The device buffer's length. Overridden because the base class falls back
  // to Read(), which for this tier is a full device-to-host copy.
  uint64_t Size(const payload::manager::v1::PayloadID& id) override;

  // The CUDA device this store allocates on, for the descriptor clients open
  // the IPC handle against.
  int DeviceId() const {
    return device_id_;
  }

  payload::manager::v1::Tier TierType() const override {
    return payload::manager::v1::TIER_GPU;
  }

  // export CUDA IPC handle
  std::shared_ptr<arrow::cuda::CudaIpcMemHandle> ExportIPC(const payload::manager::v1::PayloadID& id);

 private:
  using UUID = std::string;

  static UUID Key(const payload::manager::v1::PayloadID& id);

  // Drops the entry for `key`, freeing its device memory when it was
  // exported. False when the free failed. Caller holds mutex_ exclusively.
  bool DropLocked(UUID key); // by value: callers pass map keys this erases

  int                                       device_id_;
  std::shared_ptr<arrow::cuda::CudaContext> ctx_;

  mutable std::shared_mutex                                          mutex_;
  std::unordered_map<UUID, std::shared_ptr<arrow::cuda::CudaBuffer>> buffers_;
  // Payloads whose buffer has been through ExportForIpc. Arrow then stops
  // owning the allocation (the CudaBuffer destructor no longer frees it), so
  // these have to be freed here explicitly. Before this set existed, every
  // GPU payload leaked its VRAM when it was deleted, spilled or expired.
  std::unordered_set<UUID> exported_;
};

} // namespace payload::storage
