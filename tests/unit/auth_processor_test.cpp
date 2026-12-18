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
#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "internal/auth/scopes.hpp"
#include "payload/manager/services/v1/payload_admin_service.grpc.pb.h"
#include "payload/manager/services/v1/payload_catalog_service.grpc.pb.h"
#include "tests/unit/test_pki.hpp"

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

TEST(AuthProcessor, AFloodOfInvalidTokensWritesOneWarning) {
  // Every rejection is counted by the metric; the log line is limited, since
  // any client that can reach the port can cause it and WARN lines flush.
  std::ostringstream captured;
  auto               logger = std::make_shared<spdlog::logger>("auth-capture", std::make_shared<spdlog::sinks::ostream_sink_mt>(captured));
  logger->set_pattern("%v");
  auto previous = spdlog::default_logger();
  spdlog::set_default_logger(logger);

  AuthProcessor                               processor(std::make_unique<FakeVerifier>());
  grpc::AuthMetadataProcessor::InputMetadata  in;
  grpc::AuthMetadataProcessor::OutputMetadata consumed, response;
  const std::string                           header = "Bearer forged";
  in.emplace(grpc::string_ref("authorization"), grpc::string_ref(header));
  in.emplace(grpc::string_ref(":path"), grpc::string_ref(kList));
  for (int i = 0; i < 500; ++i) {
    EXPECT_EQ(processor.Process(in, nullptr, &consumed, &response).error_code(), grpc::StatusCode::UNAUTHENTICATED);
  }
  spdlog::set_default_logger(previous);

  const std::string out   = captured.str();
  size_t            lines = 0;
  for (size_t at = out.find("rejected an RPC with an invalid token"); at != std::string::npos;
       at        = out.find("rejected an RPC with an invalid token", at + 1)) {
    ++lines;
  }
  // One, unless the loop straddled a ten-second boundary on a stalled host.
  EXPECT_GE(lines, 1u) << out;
  EXPECT_LE(lines, 2u) << out;
  EXPECT_NE(out.find("reason=bad_signature"), std::string::npos) << out;
}

TEST(LogRateLimit, LetsOneThroughPerIntervalAndCountsTheRest) {
  using namespace std::chrono_literals;
  payload::auth::LogRateLimit limit(10s);
  const auto                  t0 = std::chrono::steady_clock::now();

  EXPECT_EQ(limit.Acquire(t0), std::optional<std::uint64_t>(0)) << "the first is logged";
  EXPECT_EQ(limit.Acquire(t0 + 1s), std::nullopt);
  EXPECT_EQ(limit.Acquire(t0 + 9s), std::nullopt);
  EXPECT_EQ(limit.Acquire(t0 + 10s), std::optional<std::uint64_t>(2)) << "the next interval's line says how many were held back";
  EXPECT_EQ(limit.Acquire(t0 + 11s), std::nullopt);
  EXPECT_EQ(limit.Acquire(t0 + 60s), std::optional<std::uint64_t>(1));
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
    pki_ = payload::test::MakeSelfSigned();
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

  payload::test::SelfSigned      pki_;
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
