#include "arrow_utils.hpp"

#ifdef PAYLOAD_MANAGER_ARROW_AZURE
#include <arrow/filesystem/azurefs.h>
#endif
#ifdef PAYLOAD_MANAGER_ARROW_GCS
#include <arrow/filesystem/gcsfs.h>
#endif
#ifdef PAYLOAD_MANAGER_ARROW_HDFS
#include <arrow/filesystem/hdfs.h>
#endif
#include <arrow/filesystem/localfs.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <string>
#include <unordered_map>
#include <vector>

namespace payload::storage::common {

namespace {

std::shared_ptr<const arrow::KeyValueMetadata> ToKeyValueMetadata(const google::protobuf::Map<std::string, std::string>& proto_map) {
  std::vector<std::string> keys;
  std::vector<std::string> values;
  keys.reserve(static_cast<size_t>(proto_map.size()));
  values.reserve(static_cast<size_t>(proto_map.size()));
  for (const auto& [key, value] : proto_map) {
    keys.push_back(key);
    values.push_back(value);
  }
  if (keys.empty()) {
    return {};
  }
  return std::static_pointer_cast<const arrow::KeyValueMetadata>(arrow::KeyValueMetadata::Make(std::move(keys), std::move(values)));
}

} // namespace

arrow::Result<arrow::fs::S3Options> ToArrowS3Options(const pb::arrow::fs::s3::S3Options& proto) {
  // S3Options' constructor DCHECKs IsS3Initialized(), and the credentials
  // provider (a shared_ptr) must be set via Configure*Credentials(): just
  // assigning credentials_kind leaves it null and null-derefs in
  // AWSAuthV4Signer::SignRequest when the first request is signed.
  ARROW_RETURN_NOT_OK(arrow::fs::EnsureS3Initialized());

  // Start from Arrow's defaults and override only what the configuration set.
  // Copying every field unconditionally used to replace Arrow's defaults with
  // proto3 zero values: an omitted tls_verify_certificates turned certificate
  // checking off, an omitted scheme was "", both timeouts became 0.
  arrow::fs::S3Options options;

  const bool has_keys = !proto.access_key().empty() || !proto.secret_key().empty() || !proto.session_token().empty();
  const auto kind     = proto.has_credentials_kind()
                            ? proto.credentials_kind()
                            : (has_keys ? pb::arrow::fs::s3::S3_CREDENTIALS_KIND_EXPLICIT : pb::arrow::fs::s3::S3_CREDENTIALS_KIND_DEFAULT);
  if (has_keys && kind != pb::arrow::fs::s3::S3_CREDENTIALS_KIND_EXPLICIT) {
    return arrow::Status::Invalid("s3: access_key/secret_key/session_token are only used with S3_CREDENTIALS_KIND_EXPLICIT, but credentials_kind is ",
                                  pb::arrow::fs::s3::S3CredentialsKind_Name(kind));
  }
  switch (kind) {
    case pb::arrow::fs::s3::S3_CREDENTIALS_KIND_ANONYMOUS:
      options.ConfigureAnonymousCredentials();
      break;
    case pb::arrow::fs::s3::S3_CREDENTIALS_KIND_EXPLICIT:
      // This used to fall through to the default provider chain, silently
      // ignoring the choice: the proto had nowhere to put the keys.
      if (proto.access_key().empty() || proto.secret_key().empty()) {
        return arrow::Status::Invalid("s3: S3_CREDENTIALS_KIND_EXPLICIT needs both access_key and secret_key");
      }
      options.ConfigureAccessKey(proto.access_key(), proto.secret_key(), proto.session_token());
      break;
    case pb::arrow::fs::s3::S3_CREDENTIALS_KIND_ROLE:
      if (proto.role_arn().empty()) return arrow::Status::Invalid("s3: S3_CREDENTIALS_KIND_ROLE needs role_arn");
      options.ConfigureAssumeRoleCredentials(proto.role_arn(), proto.session_name(), proto.external_id(),
                                             proto.has_load_frequency() ? proto.load_frequency() : options.load_frequency);
      break;
    case pb::arrow::fs::s3::S3_CREDENTIALS_KIND_WEB_IDENTITY:
      options.ConfigureAssumeRoleWithWebIdentityCredentials();
      break;
    case pb::arrow::fs::s3::S3_CREDENTIALS_KIND_DEFAULT:
      options.ConfigureDefaultCredentials();
      break;
    default:
      return arrow::Status::Invalid("s3: unknown credentials_kind ", static_cast<int>(kind));
  }

  if (proto.has_smart_defaults()) options.smart_defaults = proto.smart_defaults();
  options.region = proto.region();
  if (proto.has_connect_timeout()) options.connect_timeout = proto.connect_timeout();
  if (proto.has_request_timeout()) options.request_timeout = proto.request_timeout();
  options.endpoint_override = proto.endpoint_override();
  if (proto.has_scheme()) {
    if (proto.scheme() != "http" && proto.scheme() != "https") {
      return arrow::Status::Invalid("s3: scheme must be \"http\" or \"https\", got \"", proto.scheme(), "\"");
    }
    options.scheme = proto.scheme();
  }
  options.role_arn     = proto.role_arn();
  options.session_name = proto.session_name();
  options.external_id  = proto.external_id();
  if (proto.has_load_frequency()) options.load_frequency = proto.load_frequency();
  if (proto.has_proxy_options()) {
    const auto& p                  = proto.proxy_options();
    options.proxy_options.scheme   = p.scheme();
    options.proxy_options.host     = p.host();
    options.proxy_options.username = p.username();
    options.proxy_options.password = p.password();
    if (p.has_port()) options.proxy_options.port = p.port();
  }
  options.force_virtual_addressing = proto.force_virtual_addressing();
  if (proto.has_background_writes()) options.background_writes = proto.background_writes();
  options.allow_bucket_creation                     = proto.allow_bucket_creation();
  options.allow_bucket_deletion                     = proto.allow_bucket_deletion();
  options.check_directory_existence_before_creation = proto.check_directory_existence_before_creation();
  options.allow_delayed_open                        = proto.allow_delayed_open();
  options.default_metadata                          = ToKeyValueMetadata(proto.default_metadata());
  if (!proto.sse_customer_key().empty() && proto.sse_customer_key().size() != 32) {
    return arrow::Status::Invalid("s3: sse_customer_key must be the raw 32-byte AES-256 key, got ", proto.sse_customer_key().size(), " bytes");
  }
  options.sse_customer_key = proto.sse_customer_key();
  options.tls_ca_file_path = proto.tls_ca_file_path();
  options.tls_ca_dir_path  = proto.tls_ca_dir_path();
  if (proto.has_tls_verify_certificates()) options.tls_verify_certificates = proto.tls_verify_certificates();
  if (proto.has_retry_max_attempts()) {
    if (proto.retry_max_attempts() < 1) return arrow::Status::Invalid("s3: retry_max_attempts must be at least 1");
    options.retry_strategy = arrow::fs::S3RetryStrategy::GetAwsStandardRetryStrategy(proto.retry_max_attempts());
  }
  return options;
}

#ifdef PAYLOAD_MANAGER_ARROW_AZURE
arrow::Result<arrow::fs::AzureOptions> ToArrowAzureOptions(const pb::arrow::fs::azure::AzureOptions& proto) {
  // As for S3: Arrow's defaults stand unless the configuration sets a field.
  arrow::fs::AzureOptions options;
  options.account_name = proto.account_name();
  if (proto.has_blob_storage_authority()) options.blob_storage_authority = proto.blob_storage_authority();
  if (proto.has_dfs_storage_authority()) options.dfs_storage_authority = proto.dfs_storage_authority();
  if (proto.has_blob_storage_scheme()) options.blob_storage_scheme = proto.blob_storage_scheme();
  if (proto.has_dfs_storage_scheme()) options.dfs_storage_scheme = proto.dfs_storage_scheme();
  options.default_metadata = ToKeyValueMetadata(proto.default_metadata());
  if (proto.has_background_writes()) options.background_writes = proto.background_writes();

  const auto& c = proto.credentials();
  switch (c.kind()) {
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_DEFAULT:
      ARROW_RETURN_NOT_OK(options.ConfigureDefaultCredential());
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_ANONYMOUS:
      ARROW_RETURN_NOT_OK(options.ConfigureAnonymousCredential());
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_STORAGE_SHARED_KEY:
      ARROW_RETURN_NOT_OK(options.ConfigureAccountKeyCredential(c.storage_shared_key()));
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_SAS_TOKEN:
      ARROW_RETURN_NOT_OK(options.ConfigureSASCredential(c.sas_token()));
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_CLIENT_SECRET:
      ARROW_RETURN_NOT_OK(options.ConfigureClientSecretCredential(c.tenant_id(), c.client_id(), c.client_secret()));
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_MANAGED_IDENTITY:
      ARROW_RETURN_NOT_OK(options.ConfigureManagedIdentityCredential(c.client_id()));
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_CLI:
      ARROW_RETURN_NOT_OK(options.ConfigureCLICredential());
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_WORKLOAD_IDENTITY:
      ARROW_RETURN_NOT_OK(options.ConfigureWorkloadIdentityCredential());
      break;
    case pb::arrow::fs::azure::AZURE_CREDENTIAL_KIND_ENVIRONMENT:
      ARROW_RETURN_NOT_OK(options.ConfigureEnvironmentCredential());
      break;
    default:
      return arrow::Status::Invalid("azure: unsupported credential kind ", static_cast<int>(c.kind()));
  }
  return options;
}
#endif

#ifdef PAYLOAD_MANAGER_ARROW_HDFS
arrow::Result<arrow::fs::HdfsOptions> ToArrowHdfsOptions(const pb::arrow::fs::hdfs::HdfsOptions& proto) {
  // Arrow 23+ keeps the connection settings private behind Configure*(); the
  // public connection_config this used to assign no longer exists.
  arrow::fs::HdfsOptions options;
  if (proto.port() < 0 || proto.port() > 65535) return arrow::Status::Invalid("hdfs: port must be 0-65535, got ", proto.port());
  options.ConfigureEndPoint(proto.host(), proto.port());
  if (!proto.user().empty()) options.ConfigureUser(proto.user());
  if (!proto.kerb_ticket().empty()) options.ConfigureKerberosTicketCachePath(proto.kerb_ticket());
  for (const auto& [key, value] : proto.extra_conf()) options.ConfigureExtraConf(key, value);
  if (proto.buffer_size() < 0) return arrow::Status::Invalid("hdfs: buffer_size must not be negative");
  options.ConfigureBufferSize(proto.buffer_size());
  if (proto.has_replication()) {
    // HdfsOptions::replication is int16_t; a larger value used to be narrowed.
    if (proto.replication() < 1 || proto.replication() > 32767) {
      return arrow::Status::Invalid("hdfs: replication must be 1-32767, got ", proto.replication());
    }
    options.ConfigureReplication(static_cast<int16_t>(proto.replication()));
  }
  if (proto.default_block_size() < 0) return arrow::Status::Invalid("hdfs: default_block_size must not be negative");
  options.ConfigureBlockSize(proto.default_block_size());
  return options;
}
#endif

arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>> ResolveFileSystem(
    const std::string& path, pb::arrow::storage::FileSystem filesystem, const pb::arrow::storage::FileSystemOptions& filesystem_options) {
  std::string resolved_path = path;

  [[maybe_unused]] auto resolve_uri_path = [&resolved_path]() -> arrow::Status {
    ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::FileSystemFromUri(resolved_path, &resolved_path));
    return arrow::Status::OK();
  };

  if (filesystem == pb::arrow::storage::FILE_SYSTEM_LOCAL) {
    return std::make_pair(std::make_shared<arrow::fs::LocalFileSystem>(), resolved_path);
  }

  switch (filesystem_options.options_case()) {
    case pb::arrow::storage::FileSystemOptions::kS3: {
      const auto& proto_options = filesystem_options.s3();

      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowS3Options(proto_options));

      // Strip the s3:// scheme prefix to get the bucket/prefix path.
      // Avoid resolve_uri_path() for S3: that helper calls FileSystemFromUri
      // which constructs a temporary S3FileSystem using the default AWS
      // endpoint (not our custom endpoint_override).  Stripping the scheme
      // manually produces the same result without any network-facing side
      // effects and without creating a disposable S3FileSystem object that
      // could interfere with the AWS SDK global state.
      constexpr std::string_view kS3Scheme = "s3://";
      if (resolved_path.size() > kS3Scheme.size() && resolved_path.substr(0, kS3Scheme.size()) == kS3Scheme) {
        resolved_path = resolved_path.substr(kS3Scheme.size());
      }
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::S3FileSystem::Make(options));
      return std::make_pair(std::move(fs), resolved_path);
    }
    case pb::arrow::storage::FileSystemOptions::kGcs: {
#ifdef PAYLOAD_MANAGER_ARROW_GCS
      const auto& proto_options     = filesystem_options.gcs();
      const auto& proto_credentials = proto_options.credentials();
      auto        to_time_point     = [](const google::protobuf::Timestamp& timestamp) {
        return std::chrono::system_clock::from_time_t(timestamp.seconds()) + std::chrono::nanoseconds(timestamp.nanos());
      };

      arrow::fs::GcsOptions options = arrow::fs::GcsOptions::Defaults();
      if (proto_credentials.anonymous()) {
        options = arrow::fs::GcsOptions::Anonymous();
      } else if (!proto_credentials.json_credentials().empty()) {
        options = arrow::fs::GcsOptions::FromServiceAccountCredentials(proto_credentials.json_credentials());
      } else if (!proto_credentials.access_token().empty()) {
        auto expiration = std::chrono::system_clock::time_point{};
        if (proto_credentials.expiration().seconds() != 0 || proto_credentials.expiration().nanos() != 0) {
          expiration = to_time_point(proto_credentials.expiration());
        }
        options = arrow::fs::GcsOptions::FromAccessToken(proto_credentials.access_token(), expiration);
      }

      options.endpoint_override       = proto_options.endpoint_override();
      options.scheme                  = proto_options.scheme();
      options.default_bucket_location = proto_options.default_bucket_location();
      if (proto_options.has_retry_limit_seconds()) {
        options.retry_limit_seconds = proto_options.retry_limit_seconds();
      }
      options.default_metadata = ToKeyValueMetadata(proto_options.default_metadata());
      if (proto_options.has_project_id()) {
        options.project_id = proto_options.project_id();
      }

      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::GcsFileSystem::Make(options));
      return std::make_pair(std::move(fs), resolved_path);
#else
      return arrow::Status::NotImplemented("GCS support was not compiled in");
#endif
    }
    case pb::arrow::storage::FileSystemOptions::kAzure: {
#ifdef PAYLOAD_MANAGER_ARROW_AZURE
      const auto& proto_options = filesystem_options.azure();
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowAzureOptions(proto_options));

      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::AzureFileSystem::Make(options));
      return std::make_pair(std::move(fs), resolved_path);
#else
      return arrow::Status::NotImplemented("Azure storage support was not compiled in");
#endif
    }
    case pb::arrow::storage::FileSystemOptions::kHdfs: {
#ifdef PAYLOAD_MANAGER_ARROW_HDFS
      const auto& proto_options = filesystem_options.hdfs();
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowHdfsOptions(proto_options));

      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::HadoopFileSystem::Make(options));
      return std::make_pair(std::move(fs), resolved_path);
#else
      return arrow::Status::NotImplemented("HDFS support was not compiled in");
#endif
    }
    case pb::arrow::storage::FileSystemOptions::OPTIONS_NOT_SET:
      break;
  }

  switch (filesystem) {
    case pb::arrow::storage::FILE_SYSTEM_LOCAL:
      return std::make_pair(std::make_shared<arrow::fs::LocalFileSystem>(), resolved_path);
    case pb::arrow::storage::FILE_SYSTEM_S3:
    case pb::arrow::storage::FILE_SYSTEM_GCS:
    case pb::arrow::storage::FILE_SYSTEM_HDFS:
    case pb::arrow::storage::FILE_SYSTEM_AZURE: {
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::FileSystemFromUri(resolved_path, &resolved_path));
      return std::make_pair(std::move(fs), resolved_path);
    }
    case pb::arrow::storage::FILE_SYSTEM_AUTO:
    default: {
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::FileSystemFromUriOrPath(resolved_path, &resolved_path));
      return std::make_pair(std::move(fs), resolved_path);
    }
  }
}

arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>> ResolveFileSystem(
    const std::string& path, const pb::arrow::storage::ObjectStorageConfig& object_storage_config) {
  return ResolveFileSystem(path, object_storage_config.filesystem(), object_storage_config.filesystem_options());
}

arrow::Result<arrow::Compression::type> ObjectCompression(pb::arrow::storage::Compression compression) {
  switch (compression) {
    case pb::arrow::storage::COMPRESSION_AUTO:
    case pb::arrow::storage::COMPRESSION_UNCOMPRESSED:
      return arrow::Compression::UNCOMPRESSED;
    case pb::arrow::storage::COMPRESSION_GZIP:
      return arrow::Compression::GZIP;
    case pb::arrow::storage::COMPRESSION_ZSTD:
      return arrow::Compression::ZSTD;
    case pb::arrow::storage::COMPRESSION_LZ4_FRAME:
      return arrow::Compression::LZ4_FRAME;
    case pb::arrow::storage::COMPRESSION_BROTLI:
      return arrow::Compression::BROTLI;
    case pb::arrow::storage::COMPRESSION_BZ2:
      return arrow::Compression::BZ2;
    case pb::arrow::storage::COMPRESSION_SNAPPY:
    case pb::arrow::storage::COMPRESSION_LZ4:
      return arrow::Status::Invalid("storage.object.compression: ", pb::arrow::storage::Compression_Name(compression),
                                    " has no self-describing file format (neither the framing nor the uncompressed length is recorded), so "
                                    "an object written with it could not be read back by clients; use COMPRESSION_ZSTD, COMPRESSION_LZ4_FRAME, "
                                    "COMPRESSION_GZIP, COMPRESSION_BROTLI or COMPRESSION_BZ2");
    case pb::arrow::storage::COMPRESSION_LZO:
      return arrow::Status::Invalid("storage.object.compression: Arrow has no LZO codec");
    default:
      return arrow::Status::Invalid("storage.object.compression: unknown value ", static_cast<int>(compression));
  }
}

std::string_view CompressionExtension(arrow::Compression::type codec) {
  switch (codec) {
    case arrow::Compression::GZIP:
      return ".gz";
    case arrow::Compression::ZSTD:
      return ".zst";
    case arrow::Compression::LZ4_FRAME:
      return ".lz4";
    case arrow::Compression::BROTLI:
      return ".br";
    case arrow::Compression::BZ2:
      return ".bz2";
    default:
      return "";
  }
}

arrow::Compression::type CompressionFromObjectPath(std::string_view path) {
  for (const auto codec : kObjectCodecs) {
    const auto ext = CompressionExtension(codec);
    if (!ext.empty() && path.size() > ext.size() && path.ends_with(ext)) return codec;
  }
  return arrow::Compression::UNCOMPRESSED;
}

} // namespace payload::storage::common
