// ObjectArrowStore with storage.object.compression set.
//
// The codec of an object is in its name (<uuid>.bin.zst etc.), so the store
// must find an object whatever codec it was written with: the configured one
// may have changed since. These run against the local filesystem; the S3 and
// GCS paths go through the same arrow::fs calls.
#include <arrow/buffer.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/io/compressed.h>
#include <arrow/io/file.h>
#include <arrow/util/compression.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include "internal/storage/common/arrow_utils.hpp"
#include "internal/storage/object/object_arrow_store.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/catalog/v1/archive_metadata.pb.h"
#include "payload/manager/v1.hpp"

namespace {

namespace fs = std::filesystem;
using payload::manager::v1::PayloadID;
using payload::storage::ObjectArrowStore;

struct TempDir {
  TempDir() {
    char tmpl[] = "/tmp/pm-objc-XXXXXX";
    path        = mkdtemp(tmpl);
  }
  ~TempDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
  fs::path path;
};

std::shared_ptr<arrow::Buffer> Pattern(int64_t n) {
  auto buf = *arrow::AllocateBuffer(n);
  for (int64_t i = 0; i < n; ++i) buf->mutable_data()[i] = static_cast<uint8_t>((i * 7) % 251);
  return std::shared_ptr<arrow::Buffer>(std::move(buf));
}

ObjectArrowStore Store(const fs::path& root, arrow::Compression::type codec) {
  ObjectArrowStore::Options o;
  o.codec = codec;
  return ObjectArrowStore(std::make_shared<arrow::fs::LocalFileSystem>(), root.string(), false, o);
}

PayloadID NewId() {
  return payload::util::ToProto(payload::util::GenerateUUID());
}

std::string Base(const fs::path& root, const PayloadID& id) {
  return (root / (payload::util::ToString(payload::util::FromProto(id)) + ".bin")).string();
}

} // namespace

TEST(ObjectCompression, EveryCodecRoundTripsInItsStandardFileFormat) {
  for (const auto codec : payload::storage::common::kObjectCodecs) {
    TempDir    tmp;
    auto       store = Store(tmp.path, codec);
    const auto id    = NewId();
    const auto data  = Pattern(200000);
    store.Write(id, data, false);

    const auto path = Base(tmp.path, id) + std::string(payload::storage::common::CompressionExtension(codec));
    ASSERT_TRUE(fs::exists(path)) << path;
    EXPECT_LT(fs::file_size(path), 200000u) << path;
    EXPECT_EQ(store.ObjectUri(id), path);

    auto back = store.Read(id);
    ASSERT_TRUE(back->Equals(*data)) << arrow::util::Codec::GetCodecAsString(codec);
    EXPECT_EQ(store.Size(id), 200000u) << "Size is the payload's, not the object's";

    // Readable by any reader of the format, not just this store.
    auto codec_impl = *arrow::util::Codec::Create(codec);
    auto raw        = *arrow::io::ReadableFile::Open(path);
    auto in         = *arrow::io::CompressedInputStream::Make(codec_impl.get(), raw);
    auto all        = *in->Read(400000);
    EXPECT_TRUE(all->Equals(*data));
  }
}

TEST(ObjectCompression, ObjectsWrittenBeforeACodecChangeAreStillFound) {
  TempDir    tmp;
  const auto id   = NewId();
  const auto data = Pattern(5000);
  Store(tmp.path, arrow::Compression::UNCOMPRESSED).Write(id, data, false);

  auto zstd = Store(tmp.path, arrow::Compression::ZSTD);
  EXPECT_TRUE(zstd.Read(id)->Equals(*data));
  EXPECT_EQ(zstd.Size(id), 5000u);
  EXPECT_EQ(zstd.ObjectUri(id), Base(tmp.path, id)) << "the URI names the object that exists";

  const auto id2 = NewId();
  Store(tmp.path, arrow::Compression::GZIP).Write(id2, data, false);
  EXPECT_TRUE(zstd.Read(id2)->Equals(*data));
  EXPECT_TRUE(Store(tmp.path, arrow::Compression::UNCOMPRESSED).Read(id2)->Equals(*data));
}

TEST(ObjectCompression, RemoveDeletesEveryVariantAndTheSidecar) {
  TempDir    tmp;
  const auto id   = NewId();
  const auto data = Pattern(1000);
  Store(tmp.path, arrow::Compression::UNCOMPRESSED).Write(id, data, false);
  auto zstd = Store(tmp.path, arrow::Compression::ZSTD);
  zstd.Write(id, data, false);
  ASSERT_TRUE(fs::exists(Base(tmp.path, id)));
  ASSERT_TRUE(fs::exists(Base(tmp.path, id) + ".zst"));

  payload::manager::catalog::v1::PayloadArchiveMetadata meta;
  meta.set_metadata_version(1);
  zstd.WriteSidecar(id, meta);

  zstd.Remove(id);
  for (const auto& e : fs::directory_iterator(tmp.path)) ADD_FAILURE() << "left behind: " << e.path();
  EXPECT_ANY_THROW(zstd.Remove(id)) << "removing a missing object is still an error";
  EXPECT_ANY_THROW(zstd.Read(id));
}

TEST(ObjectCompression, TheSidecarRecordsTheCodec) {
  TempDir                   tmp;
  ObjectArrowStore::Options o;
  o.codec = arrow::Compression::ZSTD;
  o.level = 9;
  ObjectArrowStore store(std::make_shared<arrow::fs::LocalFileSystem>(), tmp.path.string(), false, o);
  const auto       id = NewId();
  store.Write(id, Pattern(100), false);
  payload::manager::catalog::v1::PayloadArchiveMetadata meta;
  meta.set_metadata_version(1);
  store.WriteSidecar(id, meta);

  std::ifstream     in(tmp.path / (payload::util::ToString(payload::util::FromProto(id)) + ".meta.json"));
  const std::string json((std::istreambuf_iterator<char>(in)), {});
  EXPECT_NE(json.find("COMPRESSION_ZSTD"), std::string::npos) << json;
  EXPECT_NE(json.find("\"level\": 9"), std::string::npos) << json;
}

TEST(ObjectCompression, UploadUrisStayUncompressedAndCarryTheConfiguredRoot) {
  ObjectArrowStore::Options o;
  o.codec    = arrow::Compression::ZSTD;
  o.uri_root = "s3://bucket/prefix";
  ObjectArrowStore store(std::make_shared<arrow::fs::LocalFileSystem>(), "/nonexistent-root", true, o);
  const auto       id  = NewId();
  const auto       hex = payload::util::ToString(payload::util::FromProto(id));
  EXPECT_EQ(store.GetUploadUri(id), "s3://bucket/prefix/" + hex + ".bin");
  EXPECT_EQ(store.ObjectUri(id), "s3://bucket/prefix/" + hex + ".bin.zst") << "nothing stored yet: where Write would put it";

  ObjectArrowStore bare(std::make_shared<arrow::fs::LocalFileSystem>(), "bucket/prefix", true);
  EXPECT_EQ(bare.GetUploadUri(id), "s3://bucket/prefix/" + hex + ".bin");
}

TEST(ObjectCompression, AnUnusableLevelFailsAtConstruction) {
  ObjectArrowStore::Options o;
  o.codec = arrow::Compression::GZIP;
  o.level = 99;
  EXPECT_ANY_THROW(ObjectArrowStore(std::make_shared<arrow::fs::LocalFileSystem>(), "/tmp", false, o));
}
