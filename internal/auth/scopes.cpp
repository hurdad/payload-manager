#include "internal/auth/scopes.hpp"

#include <array>
#include <utility>

namespace payload::auth {

namespace {

constexpr std::string_view kPackage = "/payload.manager.services.v1.";

struct Entry {
  std::string_view service; // without the package
  std::string_view method;
  Scope            scope;
};

// Every RPC in proto/payload/manager/services/v1. auth_scopes_test checks this
// against the service descriptors, so a missing or stale entry fails a test.
constexpr std::array kTable{
    // Data: reading what is there.
    Entry{"PayloadDataService", "ResolveSnapshot", Scope::kRead},
    Entry{"PayloadDataService", "AcquireReadLease", Scope::kRead},
    Entry{"PayloadDataService", "ReleaseLease", Scope::kRead},

    // Catalog: listing and lineage read; everything else changes a payload.
    Entry{"PayloadCatalogService", "ListPayloads", Scope::kRead},
    Entry{"PayloadCatalogService", "GetLineage", Scope::kRead},
    Entry{"PayloadCatalogService", "AllocatePayload", Scope::kWrite},
    Entry{"PayloadCatalogService", "CommitPayload", Scope::kWrite},
    Entry{"PayloadCatalogService", "ImportPayload", Scope::kWrite},
    Entry{"PayloadCatalogService", "Delete", Scope::kWrite},
    Entry{"PayloadCatalogService", "Promote", Scope::kWrite},
    Entry{"PayloadCatalogService", "Spill", Scope::kWrite},
    Entry{"PayloadCatalogService", "Prefetch", Scope::kWrite},
    Entry{"PayloadCatalogService", "Pin", Scope::kWrite},
    Entry{"PayloadCatalogService", "Unpin", Scope::kWrite},
    Entry{"PayloadCatalogService", "AddLineage", Scope::kWrite},
    Entry{"PayloadCatalogService", "UpdatePayloadMetadata", Scope::kWrite},
    Entry{"PayloadCatalogService", "AppendPayloadMetadataEvent", Scope::kWrite},
    Entry{"PayloadCatalogService", "UpdatePayloadLabels", Scope::kWrite},

    // Rings: consumers map, lease and release; producers acquire and commit.
    Entry{"PayloadRingService", "MapRing", Scope::kRead},
    Entry{"PayloadRingService", "LeaseRingSlot", Scope::kRead},
    Entry{"PayloadRingService", "ReleaseRingSlot", Scope::kRead},
    Entry{"PayloadRingService", "AcquireRingSlot", Scope::kWrite},
    Entry{"PayloadRingService", "CommitRingSlot", Scope::kWrite},

    // Streams: Commit records a consumer group's offset, which is part of
    // consuming, so a read-only consumer can keep its place.
    Entry{"PayloadStreamService", "Read", Scope::kRead},
    Entry{"PayloadStreamService", "Subscribe", Scope::kRead},
    Entry{"PayloadStreamService", "GetRange", Scope::kRead},
    Entry{"PayloadStreamService", "Commit", Scope::kRead},
    Entry{"PayloadStreamService", "GetCommitted", Scope::kRead},
    Entry{"PayloadStreamService", "CreateStream", Scope::kWrite},
    Entry{"PayloadStreamService", "Append", Scope::kWrite},
    Entry{"PayloadStreamService", "DeleteStream", Scope::kWrite},

    // Admin: per-tier capacity and usage.
    Entry{"PayloadAdminService", "Stats", Scope::kAdmin},
};

} // namespace

std::string_view ScopeName(Scope scope) {
  switch (scope) {
    case Scope::kRead:
      return kReadScope;
    case Scope::kWrite:
      return kWriteScope;
    case Scope::kAdmin:
      return kAdminScope;
  }
  return kAdminScope;
}

MethodScope RequiredScope(std::string_view method_path) {
  if (method_path.starts_with(kPackage)) {
    const auto rest  = method_path.substr(kPackage.size());
    const auto slash = rest.find('/');
    if (slash != std::string_view::npos) {
      const auto service = rest.substr(0, slash);
      const auto method  = rest.substr(slash + 1);
      for (const auto& e : kTable) {
        if (e.service == service && e.method == method) return {e.scope, true};
      }
    }
  }
  return {Scope::kAdmin, false};
}

std::optional<Scope> HighestScope(const std::vector<std::string>& granted) {
  std::optional<Scope> best;
  for (const auto& s : granted) {
    std::optional<Scope> this_one;
    if (s == kAdminScope)
      this_one = Scope::kAdmin;
    else if (s == kWriteScope)
      this_one = Scope::kWrite;
    else if (s == kReadScope)
      this_one = Scope::kRead;
    if (this_one && (!best || *this_one > *best)) best = this_one;
  }
  return best;
}

} // namespace payload::auth
