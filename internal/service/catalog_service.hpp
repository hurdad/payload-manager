#pragma once

#include "payload/manager/services/v1/payload_catalog_service.pb.h"
#include "payload/manager/v1.hpp"
#include "service_context.hpp"

namespace payload::service {

class CatalogService {
 public:
  explicit CatalogService(ServiceContext ctx);

  payload::manager::v1::AllocatePayloadResponse Allocate(const payload::manager::v1::AllocatePayloadRequest& req);

  payload::manager::v1::CommitPayloadResponse Commit(const payload::manager::v1::CommitPayloadRequest& req);

  void Delete(const payload::manager::v1::DeleteRequest& req);

  payload::manager::v1::PromoteResponse Promote(const payload::manager::v1::PromoteRequest& req);

  payload::manager::v1::SpillResponse Spill(const payload::manager::v1::SpillRequest& req);

  void Prefetch(const payload::manager::v1::PrefetchRequest& req);

  void Pin(const payload::manager::v1::PinRequest& req);

  void Unpin(const payload::manager::v1::UnpinRequest& req);

  void AddLineage(const payload::manager::v1::AddLineageRequest& req);

  payload::manager::v1::GetLineageResponse GetLineage(const payload::manager::v1::GetLineageRequest& req);

  payload::manager::v1::UpdatePayloadMetadataResponse UpdateMetadata(const payload::manager::v1::UpdatePayloadMetadataRequest& req);

  payload::manager::v1::AppendPayloadMetadataEventResponse AppendMetadataEvent(const payload::manager::v1::AppendPayloadMetadataEventRequest& req);

  payload::manager::v1::ListPayloadsResponse        ListPayloads(const payload::manager::v1::ListPayloadsRequest& req);
  payload::manager::v1::UpdatePayloadLabelsResponse UpdateLabels(const payload::manager::v1::UpdatePayloadLabelsRequest& req);

  void Import(const payload::manager::v1::ImportPayloadRequest& req);

 private:
  ServiceContext ctx_;
};

} // namespace payload::service
