#pragma once

// Which RPCs a bearer token may call.
//
// Three nested scopes, each including the ones below it:
//
//   payload:admin  the admin service, and anything not classified below
//   payload:write  allocate, commit, delete, move, pin, label, annotate;
//                  produce to rings and streams
//   payload:read   resolve, lease and release; list and lineage; consume
//                  from rings and streams, including consumer-group offsets
//
// A token carries them in its scope claim (RFC 8693: a space-separated
// string, or a JSON array of strings). The highest one present decides.
// Enforcement is in AuthProcessor, from the method path gRPC hands it, before
// a call reaches any service.
//
// Deny by default: a method this table does not name needs admin. Adding an
// RPC without classifying it here therefore locks it to admin rather than
// opening it to every token, and auth_scopes_test fails until it is listed.

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace payload::auth {

enum class Scope { kRead = 1, kWrite = 2, kAdmin = 3 };

inline constexpr std::string_view kReadScope  = "payload:read";
inline constexpr std::string_view kWriteScope = "payload:write";
inline constexpr std::string_view kAdminScope = "payload:admin";

std::string_view ScopeName(Scope scope);

/// The scope a call to `method_path` ("/package.Service/Method") needs, and
/// whether the table names it. Unnamed methods need kAdmin.
struct MethodScope {
  Scope scope;
  bool  classified;
};
MethodScope RequiredScope(std::string_view method_path);

/// The highest of the recognised scopes in `granted`, or nullopt if none.
/// Unrecognised entries (another service's scopes) are ignored.
std::optional<Scope> HighestScope(const std::vector<std::string>& granted);

} // namespace payload::auth
