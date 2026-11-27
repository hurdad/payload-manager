#include "catalog_service.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <optional>
#include <queue>
#include <stdexcept>
#include <string_view>
#include <unordered_set>

#include "internal/core/payload_manager.hpp"
#include "internal/db/api/repository.hpp"
#include "internal/db/model/lineage_record.hpp"
#include "internal/db/model/metadata_event_record.hpp"
#include "internal/db/model/metadata_record.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/lineage/lineage_graph.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/service/observe_rpc.hpp"
#include "internal/spill/spill_scheduler.hpp"
#include "internal/spill/spill_task.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/time.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::service {

using namespace payload::manager::v1;

namespace {

// Label limits, checked here so a bad label is INVALID_ARGUMENT naming the
// problem rather than a database error. Keys are lowercase so selectors do
// not depend on case; values are free text.
constexpr size_t kMaxLabels        = payload::core::PayloadManager::kMaxLabels;
constexpr size_t kMaxLabelKeyLen   = 63;
constexpr size_t kMaxLabelValueLen = 256;

void ValidateLabelKey(const std::string& what, const std::string& key) {
  if (key.empty() || key.size() > kMaxLabelKeyLen) {
    throw payload::util::InvalidArgument(what + ": label key '" + key + "' must be 1-" + std::to_string(kMaxLabelKeyLen) + " characters");
  }
  for (const char c : key) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '/' || c == '-';
    if (!ok) throw payload::util::InvalidArgument(what + ": label key '" + key + "' may contain only a-z, 0-9, '.', '_', '/' and '-'");
  }
}

void ValidateLabels(const std::string& what, const google::protobuf::Map<std::string, std::string>& labels) {
  if (labels.size() > kMaxLabels) {
    throw payload::util::InvalidArgument(what + ": at most " + std::to_string(kMaxLabels) + " labels, got " + std::to_string(labels.size()));
  }
  for (const auto& [k, v] : labels) {
    ValidateLabelKey(what, k);
    if (v.size() > kMaxLabelValueLen) {
      throw payload::util::InvalidArgument(what + ": label '" + k + "' has a " + std::to_string(v.size()) + "-byte value; the limit is " +
                                           std::to_string(kMaxLabelValueLen));
    }
  }
}

std::map<std::string, std::string> ToMap(const google::protobuf::Map<std::string, std::string>& m) {
  return {m.begin(), m.end()};
}

// ListPayloads page tokens: "c1:<created_at_ms>:<uuid>", the last row of the
// page. Opaque to clients; the prefix versions the format.
constexpr std::string_view kPageTokenPrefix = "c1:";

std::string EncodePageToken(const payload::db::PayloadListCursor& c) {
  return std::string(kPageTokenPrefix) + std::to_string(c.created_at_ms) + ":" + payload::util::ToString(c.id);
}

std::optional<payload::db::PayloadListCursor> DecodePageToken(std::string_view token) {
  if (!token.starts_with(kPageTokenPrefix)) return std::nullopt;
  token.remove_prefix(kPageTokenPrefix.size());
  const auto colon = token.find(':');
  if (colon == std::string_view::npos || colon == 0) return std::nullopt;
  payload::db::PayloadListCursor c;
  const auto                     ms = token.substr(0, colon);
  const auto [end, ec]              = std::from_chars(ms.data(), ms.data() + ms.size(), c.created_at_ms);
  if (ec != std::errc{} || end != ms.data() + ms.size()) return std::nullopt;
  const auto id = token.substr(colon + 1);
  if (id.size() != 36) return std::nullopt;
  try {
    c.id = payload::util::FromString(std::string(id));
  } catch (const std::exception&) {
    return std::nullopt;
  }
  // FromString is lenient about what it skips; only a canonical id is ours.
  if (payload::util::ToString(c.id) != id) return std::nullopt;
  return c;
}

void ThrowIfDbError(const payload::db::Result& result, const std::string& context) {
  if (result) {
    return;
  }

  const auto message = result.message.empty() ? context : context + ": " + result.message;
  switch (result.code) {
    case payload::db::ErrorCode::AlreadyExists:
      throw payload::util::AlreadyExists(message);
    case payload::db::ErrorCode::NotFound:
      throw payload::util::NotFound(message);
    case payload::db::ErrorCode::Conflict:
      throw payload::util::InvalidState(message);
    default:
      throw std::runtime_error(message);
  }
}

LineageEdge ToLineageEdge(const payload::db::model::LineageRecord& record) {
  LineageEdge edge;
  edge.mutable_parent()->set_value(record.parent_id);
  edge.set_operation(record.operation);
  edge.set_role(record.role);
  edge.set_parameters(record.parameters);
  return edge;
}

} // namespace

CatalogService::CatalogService(ServiceContext ctx) : ctx_(std::move(ctx)) {
}

AllocatePayloadResponse CatalogService::Allocate(const AllocatePayloadRequest& req) {
  return ObserveRpc("CatalogService.Allocate", nullptr, [&] {
    if (req.preferred_tier() == TIER_UNSPECIFIED) {
      throw payload::util::InvalidState("allocate: preferred_tier must be specified");
    }
    ValidateLabels("allocate", req.labels());
    AllocatePayloadResponse resp;
    const auto              descriptor =
        ctx_.manager->Allocate(req.size_bytes(), req.preferred_tier(), req.ttl_ms(), req.no_evict(), req.eviction_policy(), ToMap(req.labels()));
    *resp.mutable_payload_descriptor() = descriptor;
    if (req.preferred_tier() == TIER_OBJECT) {
      resp.set_object_upload_path(ctx_.manager->GetObjectUploadPath(descriptor.payload_id()));
    }
    return resp;
  });
}

CommitPayloadResponse CatalogService::Commit(const CommitPayloadRequest& req) {
  return ObserveRpc("CatalogService.Commit", &req.id(), [&] {
    CommitPayloadResponse resp;
    *resp.mutable_payload_descriptor() = ctx_.manager->Commit(req.id());
    return resp;
  });
}

PromoteResponse CatalogService::Promote(const PromoteRequest& req) {
  return ObserveRpc("CatalogService.Promote", &req.id(), [&] {
    if (req.target_tier() == TIER_UNSPECIFIED) {
      throw payload::util::InvalidState("promote: target_tier must be specified");
    }
    PromoteResponse resp;
    *resp.mutable_payload_descriptor() = ctx_.manager->Promote(req.id(), req.target_tier());
    return resp;
  });
}

SpillResponse CatalogService::Spill(const SpillRequest& req) {
  return ObserveRpc("CatalogService.Spill", nullptr, [&] {
    SpillResponse resp;

    const bool best_effort = (req.policy() == SPILL_POLICY_BEST_EFFORT) && ctx_.spill_scheduler;

    for (const auto& id : req.ids()) {
      auto* result          = resp.add_results();
      *result->mutable_id() = id;

      try {
        // If requested, wait for all active read leases to expire before spilling.
        // Leases will naturally expire; we wait up to max_lease_ms rather than
        // spinning indefinitely.
        if (req.wait_for_leases() && ctx_.lease_mgr) {
          const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ctx_.spill_wait_timeout_ms);
          if (!ctx_.lease_mgr->WaitUntilNoLeases(id, deadline)) {
            throw payload::util::LeaseConflict("spill: active leases remain after wait timeout; release leases or retry without wait_for_leases");
          }
        }

        // Resolve effective target: caller override takes precedence over per-payload default.
        const auto effective_target = (req.target_tier() != TIER_UNSPECIFIED) ? req.target_tier() : ctx_.manager->GetSpillTarget(id);

        if (best_effort) {
          // Fire-and-forget: enqueue to the background spill workers.
          spill::SpillTask task;
          task.id          = id;
          task.target_tier = effective_target;
          task.fsync       = req.fsync();
          ctx_.spill_scheduler->Enqueue(task);
          result->set_ok(true);
          // No descriptor: data movement has not completed yet.
        } else {
          // Blocking: execute synchronously and return the final descriptor.
          payload::observability::SpanScope spill_span("CatalogService.SpillItem");
          spill_span.SetAttribute("payload.id", payload::util::PayloadIdToHex(id));
          const auto spill_start = std::chrono::steady_clock::now();
          ctx_.manager->ExecuteSpill(id, effective_target, req.fsync());
          const auto spill_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - spill_start).count();
          payload::observability::Metrics::Instance().ObserveSpillDurationMs("rpc", spill_ms);
          result->set_ok(true);
          *result->mutable_payload_descriptor() = ctx_.manager->ResolveSnapshot(id);
        }
      } catch (const std::exception& e) {
        // Also log it: the message goes back on the wire, but a spill failing
        // otherwise leaves nothing at all in the service log, so an operator
        // seeing payloads stuck in their source tier has nowhere to look.
        PAYLOAD_LOG_ERROR("spill failed", {payload::observability::StringField("payload_id", payload::util::PayloadIdToHex(id)),
                                           payload::observability::StringField("error", e.what())});
        result->set_ok(false);
        result->set_error_message(e.what());
      }
    }

    return resp;
  });
}

void CatalogService::Prefetch(const PrefetchRequest& req) {
  ObserveRpc("CatalogService.Prefetch", &req.id(), [&] { ctx_.manager->Prefetch(req.id(), req.target_tier()); });
}

void CatalogService::Pin(const PinRequest& req) {
  ObserveRpc("CatalogService.Pin", &req.id(), [&] { ctx_.manager->Pin(req.id(), req.duration_ms()); });
}

void CatalogService::Unpin(const UnpinRequest& req) {
  ObserveRpc("CatalogService.Unpin", &req.id(), [&] { ctx_.manager->Unpin(req.id()); });
}

void CatalogService::AddLineage(const AddLineageRequest& req) {
  ObserveRpc("CatalogService.AddLineage", &req.child(), [&] {
    auto tx = ctx_.repository->Begin();
    for (const auto& edge : req.parents()) {
      payload::db::model::LineageRecord record;
      record.parent_id     = payload::util::PayloadIdToHex(edge.parent());
      record.child_id      = payload::util::PayloadIdToHex(req.child());
      record.operation     = edge.operation();
      record.role          = edge.role();
      record.parameters    = edge.parameters();
      record.created_at_ms = payload::util::ToUnixMillis(payload::util::Now());
      ThrowIfDbError(ctx_.repository->InsertLineage(*tx, record), "insert lineage");
    }
    tx->Commit();

    if (ctx_.lineage) {
      ctx_.lineage->Add(req);
    }
  });
}

GetLineageResponse CatalogService::GetLineage(const GetLineageRequest& req) {
  return ObserveRpc("CatalogService.GetLineage", &req.id(), [&] {
    GetLineageResponse resp;

    auto tx = ctx_.repository->Begin();

    // max_depth 0 used to mean unlimited, so one request could walk and
    // return every connected payload with no bound on the response. Now it
    // means a default depth, depth has a ceiling, and the edges stop at a cap
    // with `truncated` set.
    constexpr uint32_t kDefaultDepth = 32;
    constexpr uint32_t kMaxDepth     = 256;
    constexpr int      kMaxEdges     = 10'000;

    const auto                                   upstream  = req.upstream();
    const uint32_t                               max_depth = req.max_depth() == 0 ? kDefaultDepth : std::min(req.max_depth(), kMaxDepth);
    std::queue<std::pair<std::string, uint32_t>> q;
    std::unordered_set<std::string>              visited;

    q.emplace(payload::util::PayloadIdToHex(req.id()), 0);
    visited.insert(payload::util::PayloadIdToHex(req.id()));

    while (!q.empty() && !resp.truncated()) {
      const auto [node, depth] = q.front();
      q.pop();

      if (depth >= max_depth) {
        continue;
      }

      const auto records = upstream ? ctx_.repository->GetParents(*tx, node) : ctx_.repository->GetChildren(*tx, node);

      for (const auto& record : records) {
        if (resp.edges_size() >= kMaxEdges) {
          resp.set_truncated(true);
          break;
        }
        *resp.add_edges() = ToLineageEdge(record);

        const auto& next_id = upstream ? record.parent_id : record.child_id;
        if (visited.insert(next_id).second) {
          q.emplace(next_id, depth + 1);
        }
      }
    }

    tx->Commit();

    return resp;
  });
}

void CatalogService::Delete(const DeleteRequest& req) {
  ObserveRpc("CatalogService.Delete", &req.id(), [&] {
    // PayloadManager::Delete() handles metadata cache removal internally.
    ctx_.manager->Delete(req.id(), req.force());
  });
}

UpdatePayloadMetadataResponse CatalogService::UpdateMetadata(const UpdatePayloadMetadataRequest& req) {
  return ObserveRpc("CatalogService.UpdateMetadata", &req.id(), [&] {
    UpdatePayloadMetadataResponse resp;

    auto tx = ctx_.repository->Begin();
    // Hold the payload until commit: two concurrent merges both read the old
    // document otherwise, and the second write discards the first.
    ThrowIfDbError(ctx_.repository->LockPayload(*tx, payload::util::PayloadIdToHex(req.id())), "update metadata");
    auto current_record = ctx_.repository->GetMetadata(*tx, payload::util::PayloadIdToHex(req.id()));

    payload::db::model::MetadataRecord record;
    record.id = payload::util::PayloadIdToHex(req.id());

    if (req.mode() == METADATA_UPDATE_MODE_REPLACE || !current_record.has_value()) {
      record.json   = req.metadata().data();
      record.schema = req.metadata().schema();
    } else {
      record.json   = req.metadata().data().empty() ? current_record->json : req.metadata().data();
      record.schema = req.metadata().schema().empty() ? current_record->schema : req.metadata().schema();
    }
    record.updated_at_ms = payload::util::ToUnixMillis(payload::util::Now());

    ThrowIfDbError(ctx_.repository->UpsertMetadata(*tx, record), "upsert metadata");
    tx->Commit();

    PayloadMetadata stored;
    *stored.mutable_id() = req.id();
    stored.set_data(record.json);
    stored.set_schema(record.schema);

    if (ctx_.metadata) {
      ctx_.metadata->Put(req.id(), stored);
    }

    *resp.mutable_id()         = req.id();
    *resp.mutable_metadata()   = stored;
    *resp.mutable_updated_at() = payload::util::ToProto(payload::util::Now());
    return resp;
  });
}

AppendPayloadMetadataEventResponse CatalogService::AppendMetadataEvent(const AppendPayloadMetadataEventRequest& req) {
  return ObserveRpc("CatalogService.AppendMetadataEvent", &req.id(), [&] {
    const auto now = payload::util::Now();

    payload::db::model::MetadataEventRecord record;
    record.id      = payload::util::PayloadIdToHex(req.id());
    record.data    = req.metadata().data();
    record.schema  = req.metadata().schema();
    record.source  = req.source();
    record.version = req.version();
    record.ts_ms   = payload::util::ToUnixMillis(now);

    auto tx = ctx_.repository->Begin();
    ThrowIfDbError(ctx_.repository->InsertMetadataEvent(*tx, record), "insert metadata event");
    tx->Commit();

    AppendPayloadMetadataEventResponse resp;
    *resp.mutable_id()         = req.id();
    *resp.mutable_event_time() = payload::util::ToProto(now);
    return resp;
  });
}

void CatalogService::Import(const ImportPayloadRequest& req) {
  ObserveRpc("CatalogService.Import", &req.id(), [&] { ctx_.manager->Import(req.id(), req.size_bytes()); });
}

ListPayloadsResponse CatalogService::ListPayloads(const ListPayloadsRequest& req) {
  return ObserveRpc("CatalogService.ListPayloads", nullptr, [&] {
    // Clamp page_size: 0 → server default (50); hard max 500.
    const int32_t page_size = (req.page_size() <= 0) ? 50 : std::min(req.page_size(), 500);

    ValidateLabels("list payloads: label_selector", req.label_selector());
    payload::db::PayloadListQuery query;
    query.tier   = req.tier_filter();
    query.labels = ToMap(req.label_selector());
    if (!req.page_token().empty()) {
      query.after = DecodePageToken(req.page_token());
      if (!query.after) {
        // Restarting from the first page instead left a client holding a
        // corrupt token looping over page one forever.
        throw payload::util::InvalidArgument("list payloads: page_token was not issued by this server");
      }
    }
    // One row past the page says whether there is a next one.
    query.limit = page_size + 1;

    ListPayloadsResponse resp;

    auto       tx      = ctx_.repository->Begin();
    const auto total   = ctx_.repository->CountPayloads(*tx, query);
    auto       records = ctx_.repository->ListPayloads(*tx, query);
    tx->Commit();

    resp.set_total_count(total);

    if (records.size() > static_cast<size_t>(page_size)) {
      records.resize(static_cast<size_t>(page_size));
      resp.set_next_page_token(EncodePageToken({records.back().created_at_ms, records.back().id}));
    }

    for (const auto& r : records) {
      const auto proto_id  = payload::util::ToProto(r.id);
      auto*      entry     = resp.add_payloads();
      *entry->mutable_id() = proto_id;

      entry->set_tier(r.tier);
      entry->set_state(r.state);
      entry->set_size_bytes(r.size_bytes);
      entry->set_created_at_ms(r.created_at_ms);
      entry->set_expires_at_ms(r.expires_at_ms);
      entry->mutable_labels()->insert(r.labels.begin(), r.labels.end());

      if (ctx_.lease_mgr) {
        entry->set_active_leases(ctx_.lease_mgr->CountActiveLeases(proto_id));
      }
    }

    return resp;
  });
}

UpdatePayloadLabelsResponse CatalogService::UpdateLabels(const UpdatePayloadLabelsRequest& req) {
  return ObserveRpc("CatalogService.UpdatePayloadLabels", &req.id(), [&] {
    ValidateLabels("update payload labels", req.set());
    for (const auto& k : req.remove()) ValidateLabelKey("update payload labels", k);
    const std::vector<std::string> remove(req.remove().begin(), req.remove().end());
    const auto                     labels = ctx_.manager->UpdateLabels(req.id(), ToMap(req.set()), remove);
    UpdatePayloadLabelsResponse    resp;
    *resp.mutable_id() = req.id();
    resp.mutable_labels()->insert(labels.begin(), labels.end());
    return resp;
  });
}

} // namespace payload::service
