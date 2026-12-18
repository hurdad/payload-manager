#include "internal/auth/auth_processor.hpp"

#include <optional>
#include <string>
#include <string_view>

#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"

namespace payload::auth {

namespace {

constexpr char             kAuthorizationKey[] = "authorization";
constexpr char             kPathKey[]          = ":path";
constexpr std::string_view kBearerPrefix       = "Bearer ";

/// Identity is published into the AuthContext under these names so anything
/// downstream can read it via ServerContext::auth_context(): who called, and
/// the scope they were allowed in with.
constexpr char kSubjectProperty[] = "payload.subject";
constexpr char kIssuerProperty[]  = "payload.issuer";
constexpr char kScopeProperty[]   = "payload.scope";

/// Case-insensitive prefix match. HTTP/2 lowercases header names, so the key
/// arrives as "authorization", but the *value*'s scheme is case-insensitive per
/// RFC 7235 and clients do send "bearer".
bool StripBearer(std::string_view value, std::string_view* token) {
  if (value.size() < kBearerPrefix.size()) return false;
  for (size_t i = 0; i < kBearerPrefix.size(); ++i) {
    const char a = static_cast<char>(std::tolower(static_cast<unsigned char>(value[i])));
    const char b = static_cast<char>(std::tolower(static_cast<unsigned char>(kBearerPrefix[i])));
    if (a != b) return false;
  }
  *token = value.substr(kBearerPrefix.size());
  // Tolerate extra spaces after the scheme.
  while (!token->empty() && token->front() == ' ') token->remove_prefix(1);
  return !token->empty();
}

} // namespace

std::optional<std::uint64_t> LogRateLimit::Acquire(std::chrono::steady_clock::time_point now) {
  const std::int64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count();
  std::int64_t       next   = next_ns_.load(std::memory_order_relaxed);
  // Whoever moves next_ns_ forward logs; everyone else in the interval counts.
  while (now_ns >= next) {
    if (next_ns_.compare_exchange_weak(next, now_ns + interval_ns_, std::memory_order_relaxed)) {
      return suppressed_.exchange(0, std::memory_order_relaxed);
    }
  }
  suppressed_.fetch_add(1, std::memory_order_relaxed);
  return std::nullopt;
}

AuthProcessor::AuthProcessor(std::unique_ptr<TokenVerifier> verifier, AuthorizationPolicy policy) : verifier_(std::move(verifier)), policy_(policy) {
}

grpc::Status AuthProcessor::Process(const InputMetadata& auth_metadata, grpc::AuthContext* context, OutputMetadata* consumed_auth_metadata,
                                    OutputMetadata* /*response_metadata*/) {
  const auto entry = auth_metadata.find(kAuthorizationKey);
  if (entry == auth_metadata.end()) {
    payload::observability::Metrics::Instance().RecordAuthRejection("missing");
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "missing bearer token");
  }

  std::string_view value(entry->second.data(), entry->second.length());
  std::string_view token;
  if (!StripBearer(value, &token)) {
    payload::observability::Metrics::Instance().RecordAuthRejection("malformed_header");
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "authorization header is not a bearer token");
  }

  const VerifyOutcome outcome = verifier_->Verify(token);
  if (!outcome.ok) {
    // The reason is a bounded label — see VerifyOutcome — so it is safe both as
    // a metric dimension and in a log line. It is deliberately NOT returned to
    // the caller: "expired" versus "bad_signature" tells an attacker which half
    // of a guess was right, and a caller who holds a valid token does not need
    // to be told which way an invalid one failed.
    payload::observability::Metrics::Instance().RecordAuthRejection(outcome.error);
    // The metric counts every one. The log line is for a person, and anyone
    // who can reach the port can cause it, so it is limited: WARN lines are
    // flushed as they are written, and one per bad token let an
    // unauthenticated client fill the log and pace the server by it.
    if (const auto suppressed = invalid_token_log_.Acquire()) {
      PAYLOAD_LOG_WARN("rejected an RPC with an invalid token",
                       {payload::observability::StringField("reason", outcome.error),
                        payload::observability::IntField("suppressed_since_last", static_cast<std::int64_t>(*suppressed))});
    }
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "invalid bearer token");
  }

  // Authorization. The token is genuine; may it make this call?
  std::optional<Scope> granted;
  if (outcome.identity.scopes) granted = HighestScope(*outcome.identity.scopes);
  if (!granted && !policy_.require_scopes) granted = Scope::kAdmin; // unscoped tokens keep full access

  const auto path_entry = auth_metadata.find(kPathKey);
  const auto path = path_entry == auth_metadata.end() ? std::string_view() : std::string_view(path_entry->second.data(), path_entry->second.length());
  const auto required = RequiredScope(path);
  if (!granted || *granted < required.scope) {
    payload::observability::Metrics::Instance().RecordAuthRejection("insufficient_scope");
    PAYLOAD_LOG_WARN(
        "refused an RPC the token's scope does not cover",
        {payload::observability::StringField("method", std::string(path)), payload::observability::StringField("subject", outcome.identity.subject),
         payload::observability::StringField("required", std::string(ScopeName(required.scope)))});
    // Saying which scope is needed tells the caller nothing about the token
    // and everything about what to ask its issuer for.
    return grpc::Status(grpc::StatusCode::PERMISSION_DENIED, std::string("this call needs scope ") + std::string(ScopeName(required.scope)));
  }

  if (context != nullptr) {
    context->AddProperty(kScopeProperty, std::string(ScopeName(*granted)));
    if (!outcome.identity.subject.empty()) {
      context->AddProperty(kSubjectProperty, outcome.identity.subject);
      // Makes ServerContext::auth_context()->GetPeerIdentity() return the
      // subject, which is where anything generic looks for a caller's name.
      context->SetPeerIdentityPropertyName(kSubjectProperty);
    }
    if (!outcome.identity.issuer.empty()) {
      context->AddProperty(kIssuerProperty, outcome.identity.issuer);
    }
  }

  // Consume the header so it is not also visible to the service as ordinary
  // client metadata. It has served its purpose, and a credential that keeps
  // travelling is one that can be logged or forwarded by accident.
  if (consumed_auth_metadata != nullptr) {
    consumed_auth_metadata->insert(std::make_pair(std::string(kAuthorizationKey), std::string(value)));
  }

  return grpc::Status::OK;
}

} // namespace payload::auth
