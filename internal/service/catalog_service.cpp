#include "catalog_service.hpp"

#include <algorithm>
#include <chrono>
#include <optional>
#include <queue>
#include <stdexcept>
#include <string_view>
#include <unordered_set>

#include "internal/core/payload_manager.hpp"
#include "internal/core/placement_engine.hpp"
#include "internal/db/api/repository.hpp"
#include "internal/db/model/lineage_record.hpp"
#include "internal/db/model/metadata_event_record.hpp"
#include "internal/db/model/metadata_record.hpp"
#include "internal/lease/lease_manager.hpp"
#include "internal/metadata/metadata_cache.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/service/label_validation.hpp"
#include "internal/service/observe_rpc.hpp"
#include "internal/service/page_token.hpp"
#include "internal/service/payload_id.hpp"
#include "internal/spill/spill_scheduler.hpp"
#include "internal/spill/spill_task.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/time.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::service {

using namespace payload::manager::v1;

namespace {

// Most payload ids one Spill request may name.
constexpr int kMaxSpillIdsPerRequest = 512;

std::map<std::string, std::string> ToMap(const google::protobuf::Map<std::string, std::string>& m) {
  return {m.begin(), m.end()};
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
  // The record keeps ids as text; the API's ids are 16 bytes. Sending the
  // text back made the id useless as an argument to any other call.
  try {
    *edge.mutable_parent() = payload::util::ToProto(payload::util::FromString(record.parent_id));
  } catch (const std::exception&) {
    edge.mutable_parent()->set_value(record.parent_id); // a row from before ids were checked
  }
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

    // One request used to take any number of ids and, with wait_for_leases,
    // wait up to max_lease for each in turn, holding a server thread for hours.
    if (req.ids_size() > kMaxSpillIdsPerRequest) {
      throw payload::util::InvalidArgument("spill: at most " + std::to_string(kMaxSpillIdsPerRequest) + " ids per request, got " +
                                           std::to_string(req.ids_size()));
    }
    // One lease-wait deadline for the whole request, not one per id.
    const auto lease_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ctx_.spill_wait_timeout_ms);

    for (const auto& id : req.ids()) {
      auto* result          = resp.add_results();
      *result->mutable_id() = id;

      try {
        RequirePayloadId("spill: id", id);

        // If requested, wait for all active read leases to expire before spilling.
        // Leases will naturally expire; we wait up to max_lease_ms rather than
        // spinning indefinitely.
        if (req.wait_for_leases() && ctx_.lease_mgr) {
          const auto deadline = lease_deadline;
          if (!ctx_.lease_mgr->WaitUntilNoLeases(id, deadline)) {
            throw payload::util::LeaseConflict("spill: active leases remain after wait timeout; release leases or retry without wait_for_leases");
          }
        }

        // Resolve effective target: caller override takes precedence over
        // the default for the tier the payload is on now. That default used
        // to be the RAM-level spill target whatever the tier, so for a
        // payload already on the hot disk it named the hot disk, and the
        // call reported ok having moved nothing. From a disk level it is now
        // where eviction would send the payload next. From RAM and GPU it is
        // still the payload's spill target: a Spill asks for durability, and
        // GPU eviction's own next stop is RAM.
        Tier effective_target = req.target_tier();
        if (effective_target == TIER_UNSPECIFIED) {
          const Tier current = ctx_.manager->ResolveSnapshot(id).tier();
          effective_target   = current == TIER_GPU ? ctx_.manager->GetSpillTarget(id) : ctx_.manager->EvictionTarget(id, current);
          if (effective_target == TIER_UNSPECIFIED ||
              (effective_target != TIER_VOID && !payload::core::PlacementEngine::IsHigherTier(current, effective_target))) {
            throw payload::util::InvalidState("spill: payload is on " + Tier_Name(current) +
                                              ", which has no tier below it to spill to by default; name a target_tier");
          }
        }

        if (best_effort) {
          // Fire-and-forget: enqueue to the background spill workers.
          spill::SpillTask task;
          task.id          = id;
          task.target_tier = effective_target;
          task.fsync       = req.fsync();
          // The queue holds one task per payload. When one is already there
          // this request's target and fsync are not what will run, so say so
          // rather than reporting a spill that was never scheduled.
          if (!ctx_.spill_scheduler->Enqueue(task)) {
            result->set_ok(false);
            result->set_error_message("spill: a spill of this payload is already scheduled; retry once it has finished");
            continue;
          }
          payload::observability::Metrics::Instance().SetSpillQueueDepth(ctx_.spill_scheduler->QueueDepth());
          result->set_ok(true);
          // No descriptor: data movement has not completed yet.
        } else {
          // Blocking: execute synchronously and return the final descriptor.
          payload::observability::SpanScope spill_span("CatalogService.SpillItem");
          spill_span.SetAttribute("payload.id", payload::util::PayloadIdForLog(id));
          ctx_.manager->ExecuteSpill(id, effective_target, req.fsync(), "rpc");
          result->set_ok(true);
          *result->mutable_payload_descriptor() = ctx_.manager->ResolveSnapshot(id);
        }
      } catch (const std::exception& e) {
        // Also log it: the message goes back on the wire, but a spill failing
        // otherwise leaves nothing at all in the service log, so an operator
        // seeing payloads stuck in their source tier has nowhere to look.
        const auto reason = payload::util::Classify(e).reason;
        PAYLOAD_LOG_ERROR("spill failed",
                          {payload::observability::StringField("payload_id", payload::util::PayloadIdForLog(id)),
                           payload::observability::StringField("reason", reason), payload::observability::StringField("error", e.what())});
        payload::observability::Metrics::Instance().RecordSpillFailure("rpc", reason);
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
    RequirePayloadId("add lineage: child", req.child());
    for (const auto& edge : req.parents()) RequirePayloadId("add lineage: parent", edge.parent());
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
  });
}

GetLineageResponse CatalogService::GetLineage(const GetLineageRequest& req) {
  return ObserveRpc("CatalogService.GetLineage", &req.id(), [&] {
    RequirePayloadId("get lineage: id", req.id());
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
    RequirePayloadId("update metadata: id", req.id());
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

    // Through the manager, which holds the payload while it checks it still
    // exists: put straight into the cache, this entry could land after a
    // concurrent Delete had cleared the payload's, and then stayed for good.
    if (ctx_.manager) {
      ctx_.manager->PutMetadataIfLive(req.id(), stored);
    } else if (ctx_.metadata) {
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
    RequirePayloadId("append metadata event: id", req.id());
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
      if (ctx_.manager) {
        entry->set_pinned(ctx_.manager->IsPinned(proto_id));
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
