// Filesystem and compression resolution (internal/storage/common/arrow_utils).
//
// These are the pure decisions every storage tier routes through: which
// filesystem backs a path, which Arrow options a configuration means, and which
// codec objects are written with. A mistake here is silent. An option left at
// a proto3 zero value instead of Arrow's default (TLS checking off, an empty
// scheme) connects to nothing or to the wrong thing, and nothing complains
// until it is used. The ToArrow*Options checks need no live service.

#include "internal/storage/common/arrow_utils.hpp"

#include <arrow/buffer.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>

namespace payload::storage::common {
namespace {

namespace pbs = pb::arrow::storage;

pbs::ObjectStorageConfig LocalConfig() {
  pbs::ObjectStorageConfig cfg;
  cfg.set_filesystem(pbs::FILE_SYSTEM_LOCAL);
  return cfg;
}

// ToArrowS3Options initialises the AWS SDK; finalise it before static
// destruction, as the server does on shutdown.
class S3Finalizer : public ::testing::Environment {
 public:
  // The default credential chain probes EC2 instance metadata, which off EC2
  // means waiting out a timeout per provider built.
  void SetUp() override {
    (void)setenv("AWS_EC2_METADATA_DISABLED", "true", 0);
  }
  void TearDown() override {
    (void)arrow::fs::EnsureS3Finalized();
  }
};
const auto* const kS3Finalizer = ::testing::AddGlobalTestEnvironment(new S3Finalizer);

} // namespace

// ---------------------------------------------------------------------------
// Object compression
// ---------------------------------------------------------------------------

TEST(ObjectCompression, UsableCodecsMapStraightThrough) {
  const std::pair<pbs::Compression, arrow::Compression::type> cases[] = {
      {pbs::COMPRESSION_AUTO, arrow::Compression::UNCOMPRESSED},
      {pbs::COMPRESSION_UNCOMPRESSED, arrow::Compression::UNCOMPRESSED},
      {pbs::COMPRESSION_GZIP, arrow::Compression::GZIP},
      {pbs::COMPRESSION_ZSTD, arrow::Compression::ZSTD},
      {pbs::COMPRESSION_LZ4_FRAME, arrow::Compression::LZ4_FRAME},
      {pbs::COMPRESSION_BROTLI, arrow::Compression::BROTLI},
      {pbs::COMPRESSION_BZ2, arrow::Compression::BZ2},
  };
  for (const auto& [proto_value, expected] : cases) {
    auto result = ObjectCompression(proto_value);
    ASSERT_TRUE(result.ok()) << pbs::Compression_Name(proto_value);
    EXPECT_EQ(*result, expected) << pbs::Compression_Name(proto_value);
  }
}

TEST(ObjectCompression, CodecsWithoutAFileFormatAreRefusedSayingWhy) {
  // Snappy and raw LZ4 record neither framing nor length, so an object written
  // with them could not be read back by a client; Arrow has no LZO at all.
  for (const auto c : {pbs::COMPRESSION_SNAPPY, pbs::COMPRESSION_LZ4, pbs::COMPRESSION_LZO}) {
    auto result = ObjectCompression(c);
    ASSERT_FALSE(result.ok()) << pbs::Compression_Name(c);
    EXPECT_NE(result.status().message().find("storage.object.compression"), std::string::npos) << result.status().ToString();
  }
}

TEST(ObjectCompression, ExtensionsRoundTripThroughThePath) {
  for (const auto codec : kObjectCodecs) {
    const auto ext = CompressionExtension(codec);
    ASSERT_FALSE(ext.empty());
    EXPECT_EQ(CompressionFromObjectPath("s3://bucket/x/0193f1c2-7a3b-7c4d-8e5f-60718293a4b5.bin" + std::string(ext)), codec) << ext;
  }
  EXPECT_EQ(CompressionExtension(arrow::Compression::UNCOMPRESSED), "");
  for (const char* plain : {"x.bin", "x", "", ".zst", "x.bin.zstd", "x.tar"}) {
    EXPECT_EQ(CompressionFromObjectPath(plain), arrow::Compression::UNCOMPRESSED) << plain;
  }
}

// ---------------------------------------------------------------------------
// S3 options
// ---------------------------------------------------------------------------

TEST(ToArrowS3Options, AnEmptyBlockKeepsEveryArrowDefault) {
  // The audit case: these used to be copied over unconditionally, so a minimal
  // s3 block turned TLS certificate checking off and emptied the scheme.
  const arrow::fs::S3Options arrow_default;
  auto                       result = ToArrowS3Options(pb::arrow::fs::s3::S3Options{});
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  const auto& o = *result;
  EXPECT_TRUE(o.tls_verify_certificates);
  EXPECT_EQ(o.scheme, "https");
  EXPECT_EQ(o.smart_defaults, arrow_default.smart_defaults);
  EXPECT_EQ(o.connect_timeout, arrow_default.connect_timeout);
  EXPECT_EQ(o.request_timeout, arrow_default.request_timeout);
  EXPECT_EQ(o.load_frequency, arrow_default.load_frequency);
  EXPECT_EQ(o.background_writes, arrow_default.background_writes);
  EXPECT_EQ(o.proxy_options.port, -1);
  EXPECT_EQ(o.credentials_kind, arrow::fs::S3CredentialsKind::Default) << "unset is the provider chain, not anonymous";
  EXPECT_EQ(o.retry_strategy, nullptr);
}

TEST(ToArrowS3Options, SetFieldsOverrideTheDefaultsIncludingFalseAndZero) {
  pb::arrow::fs::s3::S3Options p;
  p.set_tls_verify_certificates(false);
  p.set_scheme("http");
  p.set_background_writes(false);
  p.set_connect_timeout(0);
  p.set_load_frequency(60);
  p.mutable_proxy_options()->set_host("proxy");
  p.mutable_proxy_options()->set_port(3128);
  p.set_retry_max_attempts(7);
  p.set_credentials_kind(pb::arrow::fs::s3::S3_CREDENTIALS_KIND_ANONYMOUS);
  auto result = ToArrowS3Options(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_FALSE(result->tls_verify_certificates);
  EXPECT_EQ(result->scheme, "http");
  EXPECT_FALSE(result->background_writes);
  EXPECT_EQ(result->connect_timeout, 0);
  EXPECT_EQ(result->load_frequency, 60);
  EXPECT_EQ(result->proxy_options.host, "proxy");
  EXPECT_EQ(result->proxy_options.port, 3128);
  EXPECT_NE(result->retry_strategy, nullptr);
  EXPECT_EQ(result->credentials_kind, arrow::fs::S3CredentialsKind::Anonymous);
}

TEST(ToArrowS3Options, ExplicitCredentialsNeedKeysAndUseThem) {
  pb::arrow::fs::s3::S3Options p;
  p.set_credentials_kind(pb::arrow::fs::s3::S3_CREDENTIALS_KIND_EXPLICIT);
  EXPECT_FALSE(ToArrowS3Options(p).ok()) << "EXPLICIT used to fall back to the provider chain without a word";

  p.set_access_key("AKIA");
  p.set_secret_key("secret");
  auto result = ToArrowS3Options(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->credentials_kind, arrow::fs::S3CredentialsKind::Explicit);
  EXPECT_EQ(result->GetAccessKey(), "AKIA");

  // Keys with no kind imply EXPLICIT; keys with another kind are a mistake.
  p.clear_credentials_kind();
  ASSERT_TRUE(ToArrowS3Options(p).ok());
  EXPECT_EQ(ToArrowS3Options(p)->credentials_kind, arrow::fs::S3CredentialsKind::Explicit);
  p.set_credentials_kind(pb::arrow::fs::s3::S3_CREDENTIALS_KIND_DEFAULT);
  EXPECT_FALSE(ToArrowS3Options(p).ok());
}

TEST(ToArrowS3Options, ImpossibleSettingsAreRefused) {
  pb::arrow::fs::s3::S3Options bad_scheme;
  bad_scheme.set_scheme("ftp");
  EXPECT_FALSE(ToArrowS3Options(bad_scheme).ok());

  pb::arrow::fs::s3::S3Options bad_retry;
  bad_retry.set_retry_max_attempts(0);
  EXPECT_FALSE(ToArrowS3Options(bad_retry).ok());

  pb::arrow::fs::s3::S3Options bad_key;
  bad_key.set_sse_customer_key("short");
  EXPECT_FALSE(ToArrowS3Options(bad_key).ok());

  pb::arrow::fs::s3::S3Options no_role;
  no_role.set_credentials_kind(pb::arrow::fs::s3::S3_CREDENTIALS_KIND_ROLE);
  EXPECT_FALSE(ToArrowS3Options(no_role).ok());
}

#ifdef PAYLOAD_MANAGER_ARROW_AZURE
TEST(ToArrowAzureOptions, AnEmptyBlockKeepsTheServiceAuthoritiesAndScheme) {
  const arrow::fs::AzureOptions      arrow_default;
  pb::arrow::fs::azure::AzureOptions p;
  p.set_account_name("acct");
  p.mutable_credentials()->set_kind(pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_ANONYMOUS);
  auto result = ToArrowAzureOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->blob_storage_authority, arrow_default.blob_storage_authority);
  EXPECT_EQ(result->dfs_storage_authority, arrow_default.dfs_storage_authority);
  EXPECT_EQ(result->blob_storage_scheme, "https");
  EXPECT_EQ(result->dfs_storage_scheme, "https");
  EXPECT_EQ(result->background_writes, arrow_default.background_writes);

  p.set_blob_storage_authority("127.0.0.1:10000");
  p.set_blob_storage_scheme("http");
  p.set_background_writes(false);
  result = ToArrowAzureOptions(p);
  ASSERT_TRUE(result.ok());
  EXPECT_EQ(result->blob_storage_authority, "127.0.0.1:10000");
  EXPECT_EQ(result->blob_storage_scheme, "http");
  EXPECT_FALSE(result->background_writes);
}
#endif

#ifdef PAYLOAD_MANAGER_ARROW_HDFS
TEST(ToArrowHdfsOptions, MapsOntoArrowsConfigureApi) {
  pb::arrow::fs::hdfs::HdfsOptions p;
  p.set_host("namenode");
  p.set_port(8020);
  p.set_user("etl");
  p.set_kerb_ticket("/tmp/krb5cc");
  (*p.mutable_extra_conf())["dfs.client.use.datanode.hostname"] = "true";
  p.set_buffer_size(1 << 16);
  p.set_default_block_size(128 << 20);
  auto result = ToArrowHdfsOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->host(), "namenode");
  EXPECT_EQ(result->port(), 8020);
  EXPECT_EQ(result->user(), "etl");
  EXPECT_EQ(result->kerb_ticket(), "/tmp/krb5cc");
  EXPECT_EQ(result->extra_conf().at("dfs.client.use.datanode.hostname"), "true");
  EXPECT_EQ(result->buffer_size, 1 << 16);
  EXPECT_EQ(result->replication, 3) << "unset keeps Arrow's default";
  EXPECT_EQ(result->default_block_size, 128 << 20);

  p.set_replication(2);
  EXPECT_EQ(ToArrowHdfsOptions(p)->replication, 2);
  p.set_replication(40000); // HdfsOptions::replication is int16_t
  EXPECT_FALSE(ToArrowHdfsOptions(p).ok());
  p.set_replication(0);
  EXPECT_FALSE(ToArrowHdfsOptions(p).ok());
}
#endif

// ---------------------------------------------------------------------------
// ResolveFileSystem
// ---------------------------------------------------------------------------

TEST(ResolveFileSystem, LocalReturnsALocalFilesystemAndKeepsThePath) {
  pbs::FileSystemOptions opts;
  auto                   result = ResolveFileSystem("/var/lib/payload-manager/payloads", pbs::FILE_SYSTEM_LOCAL, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();

  const auto& [fs, path] = *result;
  ASSERT_NE(fs, nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(fs), nullptr);
  // The local branch passes the path through untouched — no URI stripping.
  EXPECT_EQ(path, "/var/lib/payload-manager/payloads");
}

TEST(ResolveFileSystem, LocalIgnoresFilesystemOptions) {
  // Options belong to the object backends; setting them must not divert the
  // local branch, which is checked before the options are looked at.
  pbs::FileSystemOptions opts;
  opts.mutable_s3()->set_endpoint_override("minio:9000");

  auto result = ResolveFileSystem("/tmp/payloads", pbs::FILE_SYSTEM_LOCAL, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(result->first), nullptr);
  EXPECT_EQ(result->second, "/tmp/payloads");
}

TEST(ResolveFileSystem, ConfigOverloadDelegatesToTheSameResolution) {
  auto result = ResolveFileSystem("/tmp/payloads", LocalConfig());
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(result->first), nullptr);
  EXPECT_EQ(result->second, "/tmp/payloads");
}

TEST(ResolveFileSystem, RelativeAndEmptyLocalPathsAreAccepted) {
  // The disk tier hands whatever is configured straight in; resolution should
  // not be the thing that rejects it.
  pbs::FileSystemOptions opts;
  for (const char* path : {"payloads", "./payloads", ""}) {
    auto result = ResolveFileSystem(path, pbs::FILE_SYSTEM_LOCAL, opts);
    ASSERT_TRUE(result.ok()) << path;
    EXPECT_EQ(result->second, path);
  }
}

// ---------------------------------------------------------------------------
// Unwrap / ReadAll
// ---------------------------------------------------------------------------

TEST(Unwrap, ReturnsTheValueWhenOk) {
  arrow::Result<int> ok(42);
  EXPECT_EQ(Unwrap(ok), 42);
}

TEST(Unwrap, ThrowsCarryingTheStatusText) {
  arrow::Result<int> bad(arrow::Status::IOError("disk on fire"));
  try {
    (void)Unwrap(bad);
    FAIL() << "expected Unwrap to throw";
  } catch (const std::runtime_error& e) {
    // The message is what surfaces to callers as the failure reason, so it has
    // to carry the status rather than a generic string.
    EXPECT_NE(std::string(e.what()).find("disk on fire"), std::string::npos) << e.what();
  }
}

TEST(Unwrap, StatusOverloadIsANoOpWhenOkAndThrowsOtherwise) {
  EXPECT_NO_THROW(Unwrap(arrow::Status::OK()));
  EXPECT_THROW(Unwrap(arrow::Status::Invalid("bad argument")), std::runtime_error);
}

} // namespace payload::storage::common
