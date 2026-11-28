#pragma once

#include <arrow/buffer.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/util/compression.h>

#include <memory>
#include <optional>
#include <string>

#include "internal/storage/storage_backend.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

/*
  Object storage tier using Arrow filesystem.

  Characteristics:
    - immutable object writes
    - eventual durability
    - no allocation
    - no fsync semantics
*/

struct ObjectStoreOptions {
  /// Codec for objects this store writes (see pb.arrow.storage.Compression).
  /// A compressed object is <uuid>.bin<ext>; reads find whichever variant
  /// exists, so changing this never strands objects already written.
  arrow::Compression::type codec = arrow::Compression::UNCOMPRESSED;
  std::optional<int>       level;
  /// The root as clients address it, scheme and authority included
  /// ("s3://bucket/prefix", "gs://bucket", "/mnt/objects"). Empty: derived
  /// from root_path ("s3://" + root_path for S3, root_path otherwise).
  std::string uri_root;
};

class ObjectArrowStore final : public StorageBackend {
 public:
  using Options = ObjectStoreOptions;

  ObjectArrowStore(std::shared_ptr<arrow::fs::FileSystem> fs, std::string root_path, bool is_s3 = false, Options options = {});
  ~ObjectArrowStore() override;

  std::shared_ptr<arrow::Buffer> Allocate(const payload::manager::v1::PayloadID& id, uint64_t size_bytes) override;

  std::shared_ptr<arrow::Buffer> Read(const payload::manager::v1::PayloadID& id) override;

  uint64_t Size(const payload::manager::v1::PayloadID& id) override;

  std::optional<uint64_t> StoredSize(const payload::manager::v1::PayloadID& id) override;

  void Write(const payload::manager::v1::PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool fsync) override;

  void Remove(const payload::manager::v1::PayloadID& id) override;

  void WriteSidecar(const payload::manager::v1::PayloadID& id, const payload::manager::catalog::v1::PayloadArchiveMetadata& meta) override;

  payload::manager::v1::Tier TierType() const override {
    return payload::manager::v1::TIER_OBJECT;
  }

  // Returns a URI clients can pass to arrow::fs::FileSystemFromUri to upload
  // payload bytes directly. For S3: "s3://<root_path>/<uuid>.bin".
  // For non-S3 backends the raw filesystem path is returned unchanged.
  //
  // Always the uncompressed <uuid>.bin: client uploads are stored as sent.
  std::string GetUploadUri(const payload::manager::v1::PayloadID& id) const;

  // The URI of the payload's object as it is stored, codec extension included
  // (".../<uuid>.bin.zst"), for the descriptor clients read from. When nothing
  // is stored yet, where Write would put it.
  std::string ObjectUri(const payload::manager::v1::PayloadID& id) const;

 private:
  struct Located {
    std::string              path;  // filesystem path, codec extension included
    arrow::Compression::type codec; // from that extension
    int64_t                  stored_bytes;
  };
  // Every name the object may have, the configured codec's first: the codec
  // may have changed since an object was written.
  std::optional<Located> Locate(const payload::manager::v1::PayloadID& id) const;
  std::string            ObjectPath(const payload::manager::v1::PayloadID& id) const; // uncompressed <uuid>.bin
  std::string            SidecarObjectPath(const payload::manager::v1::PayloadID& id) const;

  std::shared_ptr<arrow::fs::FileSystem> fs_;
  std::string                            root_path_;
  bool                                   is_s3_;
  Options                                options_;
};

} // namespace payload::storage
