// AuthProcessor: bearer-token authentication and scope authorization.
//
// Three layers:
//   - the processor driven directly, with a fake verifier, for every way a
//     header can be wrong and every scope against every kind of method;
//   - the scope table against the service protos, so an RPC added without a
//     scope fails here rather than silently needing admin;
//   - a real TLS server, because the processor only learns which method is
//     being called from the ":path" gRPC puts in its metadata, and nothing
//     short of a real call shows that it does.

#include "internal/auth/auth_processor.hpp"

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "internal/auth/scopes.hpp"
#include "payload/manager/services/v1/payload_admin_service.grpc.pb.h"
#include "payload/manager/services/v1/payload_catalog_service.grpc.pb.h"

namespace {

using payload::auth::AuthorizationPolicy;
using payload::auth::AuthProcessor;
using payload::auth::Scope;
using payload::auth::TokenVerifier;
using payload::auth::VerifiedIdentity;
using payload::auth::VerifyOutcome;

// Tokens are their own description: "scopes:payload:read payload:write",
// "noscope" (a token without a scope claim), or anything else, which fails.
class FakeVerifier final : public TokenVerifier {
 public:
  VerifyOutcome Verify(std::string_view token) const override {
    if (token == "noscope") return VerifyOutcome::Success(VerifiedIdentity{"svc", "iss", std::nullopt});
    if (token.starts_with("scopes:")) {
      std::vector<std::string> scopes;
      std::istringstream       in{std::string(token.substr(7))};
      for (std::string s; in >> s;) scopes.push_back(s);
      return VerifyOutcome::Success(VerifiedIdentity{"svc", "iss", scopes});
    }
    return VerifyOutcome::Failure("bad_signature");
  }
};

constexpr char kList[]    = "/payload.manager.services.v1.PayloadCatalogService/ListPayloads";
constexpr char kDelete[]  = "/payload.manager.services.v1.PayloadCatalogService/Delete";
constexpr char kStats[]   = "/payload.manager.services.v1.PayloadAdminService/Stats";
constexpr char kUnknown[] = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";

struct Call {
  std::string authorization;
  std::string path;
  bool        with_auth = true;
};

grpc::Status Authorize(const Call& call, AuthorizationPolicy policy = {}, grpc::AuthMetadataProcessor::OutputMetadata* consumed = nullptr) {
  AuthProcessor                               processor(std::make_unique<FakeVerifier>(), policy);
  grpc::AuthMetadataProcessor::InputMetadata  in;
  grpc::AuthMetadataProcessor::OutputMetadata consumed_local;
  grpc::AuthMetadataProcessor::OutputMetadata response;
  if (call.with_auth) in.emplace(grpc::string_ref("authorization"), grpc::string_ref(call.authorization));
  in.emplace(grpc::string_ref(":path"), grpc::string_ref(call.path));
  return processor.Process(in, nullptr, consumed ? consumed : &consumed_local, &response);
}

Call Bearer(const std::string& token, const std::string& path) {
  return Call{"Bearer " + token, path};
}

} // namespace

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

TEST(AuthProcessor, AMissingHeaderIsUnauthenticated) {
  const auto status = Authorize(Call{"", kList, false});
  EXPECT_EQ(status.error_code(), grpc::StatusCode::UNAUTHENTICATED);
}

TEST(AuthProcessor, AHeaderThatIsNotABearerTokenIsUnauthenticated) {
  for (const char* value : {"Basic dXNlcjpwYXNz", "Bearer", "Bearer ", "Bearer    ", "", "Bear scopes:payload:admin"}) {
    EXPECT_EQ(Authorize(Call{value, kList}).error_code(), grpc::StatusCode::UNAUTHENTICATED) << "'" << value << "'";
  }
}

TEST(AuthProcessor, TheSchemeIsCaseInsensitiveAndExtraSpacesAreTolerated) {
  for (const char* value : {"bearer scopes:payload:read", "BEARER scopes:payload:read", "Bearer    scopes:payload:read"}) {
    EXPECT_TRUE(Authorize(Call{value, kList}).ok()) << value;
  }
}

TEST(AuthProcessor, AnInvalidTokenIsRefusedWithoutSayingWhy) {
  const auto status = Authorize(Bearer("forged", kList));
  EXPECT_EQ(status.error_code(), grpc::StatusCode::UNAUTHENTICATED);
  EXPECT_EQ(status.error_message(), "invalid bearer token") << "the verifier's reason must not reach the caller";
}

TEST(AuthProcessor, TheAuthorizationHeaderIsConsumed) {
  grpc::AuthMetadataProcessor::OutputMetadata consumed;
  ASSERT_TRUE(Authorize(Bearer("scopes:payload:read", kList), {}, &consumed).ok());
  ASSERT_EQ(consumed.count("authorization"), 1u);
  EXPECT_EQ(consumed.find("authorization")->second, "Bearer scopes:payload:read");
}

// ---------------------------------------------------------------------------
// Authorization
// ---------------------------------------------------------------------------

TEST(AuthProcessor, EachScopeReachesItsOwnMethodsAndThoseBelow) {
  struct Case {
    const char* token;
    const char* path;
    bool        allowed;
  };
  const Case cases[] = {
      {"scopes:payload:read", kList, true},
      {"scopes:payload:read", kDelete, false},
      {"scopes:payload:read", kStats, false},
      {"scopes:payload:write", kList, true},
      {"scopes:payload:write", kDelete, true},
      {"scopes:payload:write", kStats, false},
      {"scopes:payload:admin", kList, true},
      {"scopes:payload:admin", kDelete, true},
      {"scopes:payload:admin", kStats, true},
      {"scopes:payload:write", kUnknown, false},
      {"scopes:payload:admin", kUnknown, true},
      // The highest scope present decides; other services' scopes are ignored.
      {"scopes:openid payload:read payload:write email", kDelete, true},
  };
  for (const auto& c : cases) {
    const auto status = Authorize(Bearer(c.token, c.path));
    EXPECT_EQ(status.ok(), c.allowed) << c.token << " -> " << c.path;
    if (!c.allowed) {
      EXPECT_EQ(status.error_code(), grpc::StatusCode::PERMISSION_DENIED) << c.token << " -> " << c.path;
    }
  }
}

TEST(AuthProcessor, TheRefusalNamesTheScopeTheCallNeeds) {
  const auto status = Authorize(Bearer("scopes:payload:read", kDelete));
  EXPECT_EQ(status.error_code(), grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_NE(status.error_message().find("payload:write"), std::string::npos) << status.error_message();
}

TEST(AuthProcessor, UnscopedTokensKeepFullAccessUnlessScopesAreRequired) {
  for (const char* token : {"noscope", "scopes:", "scopes:openid email"}) {
    EXPECT_TRUE(Authorize(Bearer(token, kStats)).ok()) << token;
    EXPECT_TRUE(Authorize(Bearer(token, kDelete)).ok()) << token;
    AuthorizationPolicy strict;
    strict.require_scopes = true;
    EXPECT_EQ(Authorize(Bearer(token, kList), strict).error_code(), grpc::StatusCode::PERMISSION_DENIED) << token;
  }
  AuthorizationPolicy strict;
  strict.require_scopes = true;
  EXPECT_TRUE(Authorize(Bearer("scopes:payload:read", kList), strict).ok()) << "a scoped token is unaffected";
}

TEST(AuthProcessor, ACallWithoutAPathNeedsAdmin) {
  EXPECT_EQ(Authorize(Bearer("scopes:payload:write", "")).error_code(), grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_TRUE(Authorize(Bearer("scopes:payload:admin", "")).ok());
}

// ---------------------------------------------------------------------------
// The table covers every RPC
// ---------------------------------------------------------------------------

TEST(AuthScopes, EveryRpcInTheServiceProtosIsClassified) {
  const std::filesystem::path dir = std::filesystem::path(PAYLOAD_MANAGER_SOURCE_DIR) / "proto/payload/manager/services/v1";
  const std::regex            service_re(R"(^\s*service\s+(\w+))");
  const std::regex            rpc_re(R"(^\s*rpc\s+(\w+)\s*\()");
  int                         rpcs = 0;
  for (const auto& entry : std::filesystem::directory_iterator(dir)) {
    if (entry.path().extension() != ".proto") continue;
    std::ifstream in(entry.path());
    std::string   line;
    std::string   service;
    while (std::getline(in, line)) {
      std::smatch m;
      if (std::regex_search(line, m, service_re)) service = m[1];
      if (std::regex_search(line, m, rpc_re)) {
        ASSERT_FALSE(service.empty()) << entry.path();
        const std::string path = "/payload.manager.services.v1." + service + "/" + std::string(m[1]);
        EXPECT_TRUE(payload::auth::RequiredScope(path).classified) << path << " has no scope in internal/auth/scopes.cpp";
        ++rpcs;
      }
    }
  }
  EXPECT_GE(rpcs, 30) << "the proto scan found too few RPCs to be reading the right files";
}

TEST(AuthScopes, HighestScopeIgnoresWhatItDoesNotKnow) {
  EXPECT_EQ(payload::auth::HighestScope({}), std::nullopt);
  EXPECT_EQ(payload::auth::HighestScope({"openid", "payload:READ", "payload:"}), std::nullopt);
  EXPECT_EQ(payload::auth::HighestScope({"payload:admin", "payload:read"}), Scope::kAdmin);
}

// ---------------------------------------------------------------------------
// Over a real TLS connection
// ---------------------------------------------------------------------------

namespace {

namespace v1 = payload::manager::services::v1;

struct SelfSigned {
  std::string cert_pem;
  std::string key_pem;
};

// A P-256 certificate for "localhost", made in-process so the test needs no
// files and no openssl(1).
SelfSigned MakeSelfSigned() {
  EVP_PKEY* key = EVP_EC_gen("P-256");
  X509*     x   = X509_new();
  X509_set_version(x, 2);
  ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
  X509_gmtime_adj(X509_getm_notBefore(x), -60);
  X509_gmtime_adj(X509_getm_notAfter(x), 3600);
  X509_set_pubkey(x, key);
  X509_NAME* name = X509_get_subject_name(x);
  X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
  X509_set_issuer_name(x, name);
  X509V3_CTX ctx;
  X509V3_set_ctx_nodb(&ctx);
  X509V3_set_ctx(&ctx, x, x, nullptr, nullptr, 0);
  X509_EXTENSION* san = X509V3_EXT_conf_nid(nullptr, &ctx, NID_subject_alt_name, "DNS:localhost");
  X509_add_ext(x, san, -1);
  X509_EXTENSION_free(san);
  X509_sign(x, key, EVP_sha256());

  auto to_string = [](BIO* bio) {
    char*       data = nullptr;
    const long  n    = BIO_get_mem_data(bio, &data);
    std::string s(data, static_cast<size_t>(n));
    BIO_free(bio);
    return s;
  };
  BIO* cert_bio = BIO_new(BIO_s_mem());
  PEM_write_bio_X509(cert_bio, x);
  BIO* key_bio = BIO_new(BIO_s_mem());
  PEM_write_bio_PrivateKey(key_bio, key, nullptr, nullptr, 0, nullptr, nullptr);
  SelfSigned out{to_string(cert_bio), to_string(key_bio)};
  X509_free(x);
  EVP_PKEY_free(key);
  return out;
}

// Admin.Stats reports back what the processor put in the AuthContext.
class EchoAdmin final : public v1::PayloadAdminService::Service {
 public:
  grpc::Status Stats(grpc::ServerContext* context, const payload::manager::admin::v1::StatsRequest*,
                     payload::manager::admin::v1::StatsResponse*) override {
    const auto auth = context->auth_context();
    const auto sc   = auth->FindPropertyValues("payload.scope");
    const auto id   = auth->GetPeerIdentity();
    seen_scope      = sc.empty() ? "" : std::string(sc[0].data(), sc[0].size());
    seen_subject    = id.empty() ? "" : std::string(id[0].data(), id[0].size());
    return grpc::Status::OK;
  }
  std::string seen_scope;
  std::string seen_subject;
};

class OkCatalog final : public v1::PayloadCatalogService::Service {
 public:
  grpc::Status ListPayloads(grpc::ServerContext*, const payload::manager::runtime::v1::ListPayloadsRequest*,
                            payload::manager::runtime::v1::ListPayloadsResponse*) override {
    return grpc::Status::OK;
  }
  grpc::Status Delete(grpc::ServerContext*, const payload::manager::runtime::v1::DeleteRequest*, google::protobuf::Empty*) override {
    ++deletes;
    return grpc::Status::OK;
  }
  int deletes = 0;
};

class TlsAuthTest : public ::testing::Test {
 protected:
  void SetUp() override {
    pki_ = MakeSelfSigned();
    grpc::SslServerCredentialsOptions opts;
    opts.pem_key_cert_pairs.push_back({pki_.key_pem, pki_.cert_pem});
    auto creds = grpc::SslServerCredentials(opts);
    creds->SetAuthMetadataProcessor(std::make_shared<AuthProcessor>(std::make_unique<FakeVerifier>()));
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", creds, &port_);
    builder.RegisterService(&admin_);
    builder.RegisterService(&catalog_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    ASSERT_GT(port_, 0);

    grpc::SslCredentialsOptions client_opts;
    client_opts.pem_root_certs = pki_.cert_pem;
    grpc::ChannelArguments args;
    args.SetSslTargetNameOverride("localhost");
    channel_ = grpc::CreateCustomChannel("127.0.0.1:" + std::to_string(port_), grpc::SslCredentials(client_opts), args);
  }
  void TearDown() override {
    if (server_) server_->Shutdown();
  }

  grpc::Status Stats(const std::string& token) {
    grpc::ClientContext ctx;
    if (!token.empty()) ctx.AddMetadata("authorization", "Bearer " + token);
    payload::manager::admin::v1::StatsResponse resp;
    return v1::PayloadAdminService::NewStub(channel_)->Stats(&ctx, {}, &resp);
  }
  grpc::Status Delete(const std::string& token) {
    grpc::ClientContext ctx;
    ctx.AddMetadata("authorization", "Bearer " + token);
    google::protobuf::Empty resp;
    return v1::PayloadCatalogService::NewStub(channel_)->Delete(&ctx, {}, &resp);
  }
  grpc::Status List(const std::string& token) {
    grpc::ClientContext ctx;
    ctx.AddMetadata("authorization", "Bearer " + token);
    payload::manager::runtime::v1::ListPayloadsResponse resp;
    return v1::PayloadCatalogService::NewStub(channel_)->ListPayloads(&ctx, {}, &resp);
  }

  SelfSigned                     pki_;
  int                            port_ = 0;
  EchoAdmin                      admin_;
  OkCatalog                      catalog_;
  std::unique_ptr<grpc::Server>  server_;
  std::shared_ptr<grpc::Channel> channel_;
};

} // namespace

TEST_F(TlsAuthTest, ScopesAreEnforcedPerMethodOnARealCall) {
  EXPECT_TRUE(List("scopes:payload:read").ok());
  EXPECT_EQ(Delete("scopes:payload:read").error_code(), grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_EQ(catalog_.deletes, 0) << "a refused call must not reach the service";
  EXPECT_TRUE(Delete("scopes:payload:write").ok());
  EXPECT_EQ(catalog_.deletes, 1);
  EXPECT_EQ(Stats("scopes:payload:write").error_code(), grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_EQ(Stats("").error_code(), grpc::StatusCode::UNAUTHENTICATED);
  EXPECT_EQ(Stats("forged").error_code(), grpc::StatusCode::UNAUTHENTICATED);
}

TEST_F(TlsAuthTest, TheServiceSeesTheCallersSubjectAndScope) {
  ASSERT_TRUE(Stats("scopes:payload:admin").ok());
  EXPECT_EQ(admin_.seen_scope, "payload:admin");
  EXPECT_EQ(admin_.seen_subject, "svc");
  ASSERT_TRUE(Stats("noscope").ok());
  EXPECT_EQ(admin_.seen_scope, "payload:admin") << "an unscoped token is let in as admin when scopes are not required";
}
