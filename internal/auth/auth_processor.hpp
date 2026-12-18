#pragma once

// gRPC server-side authentication.
//
// An AuthMetadataProcessor rather than an interceptor or a per-method check:
// gRPC runs it before dispatch, so a rejected call never reaches a service, and
// none of the methods across internal/grpc/*_server.cpp needs to know
// authentication exists. Authorization happens here too: gRPC hands the
// processor the call's :path, and scopes.hpp maps it to the scope it needs,
// so per-route permissions still cost the services nothing.
//
// It is installed on the ServerCredentials, which is also why this cannot work
// without TLS: gRPC only consults a processor on non-insecure credentials.

#include <grpcpp/security/auth_metadata_processor.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>

#include "internal/auth/scopes.hpp"
#include "internal/auth/token_verifier.hpp"

namespace payload::auth {

struct AuthorizationPolicy {
  /// AuthConfig.require_scopes: a token with none of the payload:* scopes may
  /// call nothing (true) or everything (false, the behaviour before scopes).
  bool require_scopes = false;
};

/// At most one log line per interval, lock-free. Acquire returns how many
/// lines were held back since the last one it let through, or nullopt when
/// this one should be held back too.
class LogRateLimit {
 public:
  explicit LogRateLimit(std::chrono::nanoseconds interval) : interval_ns_(interval.count()) {
  }

  std::optional<std::uint64_t> Acquire(std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());

 private:
  std::int64_t               interval_ns_;
  std::atomic<std::int64_t>  next_ns_{INT64_MIN};
  std::atomic<std::uint64_t> suppressed_{0};
};

class AuthProcessor final : public grpc::AuthMetadataProcessor {
 public:
  explicit AuthProcessor(std::unique_ptr<TokenVerifier> verifier, AuthorizationPolicy policy = {});

  /// True so gRPC runs this on its own threads rather than blocking the
  /// transport. Verification is CPU-only — no network, no I/O — but an RSA
  /// verify is not free, and this is reachable by unauthenticated callers.
  bool IsBlocking() const override {
    return true;
  }

  grpc::Status Process(const InputMetadata& auth_metadata, grpc::AuthContext* context, OutputMetadata* consumed_auth_metadata,
                       OutputMetadata* response_metadata) override;

 private:
  std::unique_ptr<TokenVerifier> verifier_;
  AuthorizationPolicy            policy_;
  /// The "invalid token" warning: one line every ten seconds at most.
  LogRateLimit invalid_token_log_{std::chrono::seconds(10)};
};

} // namespace payload::auth
