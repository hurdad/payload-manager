#pragma once

#ifdef ENABLE_OTEL

#include <opentelemetry/sdk/resource/resource.h>
#include <unistd.h>

#include <cstdlib>
#include <string>
#include <string_view>

#include "internal/observability/version.hpp"

namespace payload::observability {

// Whether OTEL_RESOURCE_ATTRIBUTES ("k1=v1,k2=v2") names `key`.
inline bool EnvResourceAttributesName(std::string_view key) {
  const char* raw = std::getenv("OTEL_RESOURCE_ATTRIBUTES");
  if (raw == nullptr) return false;
  std::string_view rest(raw);
  while (!rest.empty()) {
    const auto       comma = rest.find(',');
    std::string_view pair  = rest.substr(0, comma);
    rest                   = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
    std::string_view name  = pair.substr(0, pair.find('='));
    while (!name.empty() && name.front() == ' ') name.remove_prefix(1);
    while (!name.empty() && name.back() == ' ') name.remove_suffix(1);
    if (name == key) return true;
  }
  return false;
}

// The resource every signal carries. Resource::Create merges the SDK
// defaults and the standard environment (OTEL_SERVICE_NAME,
// OTEL_RESOURCE_ATTRIBUTES) and then these attributes on top, so a key the
// environment sets is left out here: the operator's value has to win.
//
// service.version used to be "0.1.0" for every build, and
// deployment.environment "production" for every stack, dev and CI included.
inline opentelemetry::sdk::resource::Resource BuildServiceResource(const std::string& service_name) {
  opentelemetry::sdk::resource::ResourceAttributes attrs;

  if (std::getenv("OTEL_SERVICE_NAME") == nullptr && !EnvResourceAttributesName("service.name")) {
    attrs.SetAttribute("service.name", service_name);
  }
  if (!EnvResourceAttributesName("service.version")) {
    const char* env_version = std::getenv("PAYLOAD_SERVICE_VERSION");
    attrs.SetAttribute("service.version", env_version != nullptr ? std::string(env_version) : ServiceVersion());
  }
  if (!EnvResourceAttributesName("deployment.environment")) {
    const char* env_deploy = std::getenv("PAYLOAD_DEPLOYMENT_ENV");
    attrs.SetAttribute("deployment.environment", std::string(env_deploy != nullptr ? env_deploy : "unknown"));
  }
  if (!EnvResourceAttributesName("host.name")) {
    char hostname[256] = {};
    gethostname(hostname, sizeof(hostname) - 1);
    attrs.SetAttribute("host.name", std::string(hostname));
  }
  return opentelemetry::sdk::resource::Resource::Create(attrs);
}

} // namespace payload::observability

#endif // ENABLE_OTEL
