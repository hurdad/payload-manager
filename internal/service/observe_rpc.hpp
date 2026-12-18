#pragma once

#include <chrono>
#include <exception>
#include <initializer_list>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/util/error_class.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::service {

namespace detail {

// "CatalogService.Spill" -> {"CatalogService", "Spill"}.
inline std::pair<std::string_view, std::string_view> SplitRoute(std::string_view route) {
  const auto dot = route.find('.');
  if (dot == std::string_view::npos) return {route, route};
  return {route.substr(0, dot), route.substr(dot + 1)};
}

// The span, metrics and log line every RPC gets. `annotate` adds the span
// attributes and log fields particular to the request.
template <typename Annotate, typename Fn>
auto ObserveRpcImpl(std::string_view route, const Annotate& annotate, Fn&& fn) {
  namespace obs = payload::observability;
  obs::SpanScope span(route, obs::SpanKind::kServer);
  const auto [service, method] = SplitRoute(route);
  span.SetAttribute("rpc.system", std::string_view("grpc"));
  span.SetAttribute("rpc.service", service);
  span.SetAttribute("rpc.method", method);
  std::vector<obs::LogField> fields{obs::StringField("route", route)};
  annotate(span, fields);

  auto&      metrics    = obs::Metrics::Instance();
  const auto started_at = std::chrono::steady_clock::now();
  const auto finish     = [&](const payload::util::ErrorClass& result) {
    span.SetAttribute("rpc.grpc.status_code", static_cast<std::int64_t>(result.code));
    metrics.RecordRequest(route, result.code_name, std::chrono::duration<double>(std::chrono::steady_clock::now() - started_at).count());
  };

  metrics.RequestStarted(route);
  try {
    if constexpr (std::is_void_v<std::invoke_result_t<Fn>>) {
      std::forward<Fn>(fn)();
      finish(payload::util::kOk);
      return;
    } else {
      auto result = std::forward<Fn>(fn)();
      finish(payload::util::kOk);
      return result;
    }
  } catch (const std::exception& ex) {
    const auto classified = payload::util::Classify(ex);
    span.RecordException(ex.what());
    finish(classified);
    fields.push_back(obs::StringField("error", ex.what()));
    fields.push_back(obs::StringField("grpc_code", classified.code_name));
    // A caller's mistake (an unknown id, a bad argument, a lost race for a
    // lease) is routine and goes to INFO; ERROR is kept for failures that are
    // the service's own, so alerting on ERROR lines means something.
    if (classified.server_fault) {
      obs::LogError("RPC failed", fields);
    } else {
      obs::LogInfo("RPC failed", fields);
    }
    throw;
  }
}

} // namespace detail

// Shared RPC observability wrapper used by all service implementations:
// a server span, request count, duration and in-flight gauge labelled by
// route and gRPC status code, and a log line on failure.
template <typename Fn>
auto ObserveRpc(std::string_view route, const payload::manager::v1::PayloadID* payload_id, Fn&& fn) {
  return detail::ObserveRpcImpl(
      route,
      [&](payload::observability::SpanScope& span, std::vector<payload::observability::LogField>& fields) {
        if (payload_id) {
          const auto hex = payload::util::PayloadIdForLog(*payload_id);
          span.SetAttribute("payload.id", hex);
          fields.push_back(payload::observability::StringField("payload_id", hex));
        }
      },
      std::forward<Fn>(fn));
}

template <typename Fn>
auto ObserveRpc(std::string_view route, const payload::manager::v1::StreamID* stream_id, const payload::manager::v1::PayloadID* payload_id, Fn&& fn) {
  return detail::ObserveRpcImpl(
      route,
      [&](payload::observability::SpanScope& span, std::vector<payload::observability::LogField>& fields) {
        if (stream_id) {
          span.SetAttribute("stream.namespace", stream_id->namespace_());
          span.SetAttribute("stream.name", stream_id->name());
          fields.push_back(payload::observability::StringField("stream", stream_id->namespace_() + "/" + stream_id->name()));
        }
        if (payload_id) {
          const auto hex = payload::util::PayloadIdForLog(*payload_id);
          span.SetAttribute("payload.id", hex);
          fields.push_back(payload::observability::StringField("payload_id", hex));
        }
      },
      std::forward<Fn>(fn));
}

} // namespace payload::service
