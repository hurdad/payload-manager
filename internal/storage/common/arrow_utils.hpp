#pragma once

#include <arrow/buffer.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/io/file.h>
#include <arrow/result.h>
#include <arrow/util/compression.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "arrow/arrow_storage.pb.h"

#ifdef PAYLOAD_MANAGER_ARROW_AZURE
#include <arrow/filesystem/azurefs.h>
#endif
#ifdef PAYLOAD_MANAGER_ARROW_HDFS
#include <arrow/filesystem/hdfs.h>
#endif

namespace payload::storage::common {

/*
  Helper: unwrap Arrow Result<T> or throw std::runtime_error
*/
template <typename T>
T Unwrap(const arrow::Result<T>& result) {
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return *result;
}

// For move-only values (a unique_ptr Codec, say).
template <typename T>
T Unwrap(arrow::Result<T>&& result) {
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return std::move(result).ValueUnsafe();
}

inline void Unwrap(const arrow::Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

/*
  Read entire file into buffer
*/
inline std::shared_ptr<arrow::Buffer> ReadAll(const std::shared_ptr<arrow::io::RandomAccessFile>& file) {
  auto size = Unwrap(file->GetSize());
  return Unwrap(file->Read(size));
}

arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>> ResolveFileSystem(
    const std::string& path, pb::arrow::storage::FileSystem filesystem, const pb::arrow::storage::FileSystemOptions& filesystem_options);

arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>> ResolveFileSystem(
    const std::string& path, const pb::arrow::storage::ObjectStorageConfig& object_storage_config);

/// The Arrow options a configuration describes. Each starts from Arrow's own
/// defaults and overrides only the fields the configuration sets, and rejects
/// settings that cannot work (EXPLICIT credentials without keys, a bad scheme,
/// an out-of-range replication factor). Exposed so tests can check the result
/// without connecting anywhere.
arrow::Result<arrow::fs::S3Options> ToArrowS3Options(const pb::arrow::fs::s3::S3Options& proto);
#ifdef PAYLOAD_MANAGER_ARROW_AZURE
arrow::Result<arrow::fs::AzureOptions> ToArrowAzureOptions(const pb::arrow::fs::azure::AzureOptions& proto);
#endif
#ifdef PAYLOAD_MANAGER_ARROW_HDFS
arrow::Result<arrow::fs::HdfsOptions> ToArrowHdfsOptions(const pb::arrow::fs::hdfs::HdfsOptions& proto);
#endif

// --- object-tier compression ------------------------------------------------
// See pb.arrow.storage.Compression. The codec of an object is in its name.

/// Codecs an object can be stored with, each with a standard file format.
inline constexpr arrow::Compression::type kObjectCodecs[] = {arrow::Compression::ZSTD, arrow::Compression::LZ4_FRAME, arrow::Compression::GZIP,
                                                             arrow::Compression::BROTLI, arrow::Compression::BZ2};

/// The codec the configuration asks for: UNCOMPRESSED for AUTO/UNCOMPRESSED,
/// Invalid for SNAPPY, raw LZ4 and LZO, which objects cannot be stored with.
arrow::Result<arrow::Compression::type> ObjectCompression(pb::arrow::storage::Compression compression);

/// ".zst", ".lz4", ".gz", ".br", ".bz2", or "" for UNCOMPRESSED.
std::string_view CompressionExtension(arrow::Compression::type codec);

/// The codec an object path's extension names; UNCOMPRESSED for anything else.
arrow::Compression::type CompressionFromObjectPath(std::string_view path);

} // namespace payload::storage::common
