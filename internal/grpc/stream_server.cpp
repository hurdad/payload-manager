#include "stream_server.hpp"

#include <chrono>

#include "grpc_error.hpp"
#include "payload/manager/v1.hpp"

namespace payload::grpc {

StreamServer::StreamServer(std::shared_ptr<payload::service::StreamService> svc, std::chrono::milliseconds poll_interval)
    : service_(std::move(svc)), poll_interval_(poll_interval) {
}

::grpc::Status StreamServer::CreateStream(::grpc::ServerContext*, const payload::manager::v1::CreateStreamRequest* req, google::protobuf::Empty*) {
  try {
    service_->CreateStream(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

::grpc::Status StreamServer::DeleteStream(::grpc::ServerContext*, const payload::manager::v1::DeleteStreamRequest* req, google::protobuf::Empty*) {
  try {
    service_->DeleteStream(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

::grpc::Status StreamServer::Append(::grpc::ServerContext*, const payload::manager::v1::AppendRequest* req,
                                    payload::manager::v1::AppendResponse* resp) {
  try {
    *resp = service_->Append(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

::grpc::Status StreamServer::Read(::grpc::ServerContext*, const payload::manager::v1::ReadRequest* req, payload::manager::v1::ReadResponse* resp) {
  try {
    *resp = service_->Read(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

namespace {
// What a subscriber gets when the server stops under it. It used to be OK,
// which reads as "the stream is finished" and stopped clients from retrying.
::grpc::Status ShutdownStatus() {
  return {::grpc::StatusCode::UNAVAILABLE, "server shutting down; resubscribe from the last offset received"};
}
} // namespace

::grpc::Status StreamServer::Subscribe(::grpc::ServerContext* ctx, const payload::manager::v1::SubscribeRequest* req,
                                       ::grpc::ServerWriter<payload::manager::v1::SubscribeResponse>* writer) {
  // Once the first query has returned, failures come from the unobserved
  // polls that follow it, and are logged here or not at all.
  bool polling = false;
  try {
    // Read before the first query, so an append that lands between the query
    // and the wait still wakes this subscriber.
    uint64_t seen = service_->AppendSequence(req->stream());

    // The start position and any existing entries. This is the observed part:
    // one span and one request per Subscribe call.
    auto batch = service_->Subscribe(*req);
    polling    = true;

    payload::manager::v1::SubscribeRequest poll_req;
    *poll_req.mutable_stream() = req->stream();

    for (;;) {
      for (const auto& response : batch.responses) {
        if (!writer->Write(response)) {
          return ::grpc::Status::OK;
        }
      }
      if (batch.responses.empty()) {
        // Caught up: wait for an append to this stream, and query only once
        // there is one. It used to query every 50 ms, a transaction each
        // time. On a repository only this process writes, the timeout is only
        // for noticing a client that went away. On a shared one (several
        // instances on one Postgres) an append through another instance never
        // wakes this wait, so a timeout re-reads too; before, such a
        // subscriber saw nothing until something was appended through its own
        // instance.
        const bool shared = service_->AppendsMayComeFromElsewhere();
        for (;;) {
          if (ctx->IsCancelled()) return ::grpc::Status::OK;
          if (service_->ShuttingDown()) return ShutdownStatus();
          const uint64_t now = service_->WaitForAppend(req->stream(), seen, poll_interval_);
          if (now != seen || shared) {
            seen = now;
            break;
          }
        }
      } else {
        // A full batch may have more behind it: read on at once.
        seen = service_->AppendSequence(req->stream());
      }
      if (ctx->IsCancelled()) break;
      if (service_->ShuttingDown()) return ShutdownStatus();
      poll_req.set_offset(batch.next_offset);
      batch = service_->PollSubscribe(poll_req);
    }

    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return polling ? ToStatusLogged("StreamService.Subscribe", e) : ToStatus(e);
  }
}

void StreamServer::BeginShutdown() {
  service_->BeginShutdown();
}

::grpc::Status StreamServer::Commit(::grpc::ServerContext*, const payload::manager::v1::CommitRequest* req, google::protobuf::Empty*) {
  try {
    service_->Commit(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

::grpc::Status StreamServer::GetCommitted(::grpc::ServerContext*, const payload::manager::v1::GetCommittedRequest* req,
                                          payload::manager::v1::GetCommittedResponse* resp) {
  try {
    *resp = service_->GetCommitted(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

::grpc::Status StreamServer::GetRange(::grpc::ServerContext*, const payload::manager::v1::GetRangeRequest* req,
                                      payload::manager::v1::GetRangeResponse* resp) {
  try {
    *resp = service_->GetRange(*req);
    return ::grpc::Status::OK;
  } catch (const std::exception& e) {
    return ToStatus(e);
  }
}

} // namespace payload::grpc
