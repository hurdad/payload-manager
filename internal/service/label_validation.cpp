#include "internal/service/label_validation.hpp"

#include "internal/core/payload_manager.hpp"
#include "internal/util/errors.hpp"
#include "internal/util/utf8.hpp"

namespace payload::service {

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
  constexpr std::size_t kMaxLabels = payload::core::PayloadManager::kMaxLabels;
  if (labels.size() > kMaxLabels) {
    throw payload::util::InvalidArgument(what + ": at most " + std::to_string(kMaxLabels) + " labels, got " + std::to_string(labels.size()));
  }
  for (const auto& [k, v] : labels) {
    ValidateLabelKey(what, k);
    if (v.size() > kMaxLabelValueLen) {
      throw payload::util::InvalidArgument(what + ": label '" + k + "' has a " + std::to_string(v.size()) + "-byte value; the limit is " +
                                           std::to_string(kMaxLabelValueLen));
    }
    // gRPC's parser already refuses this for proto3 strings; the in-process
    // API does not pass through it, and the labels JSON codec would otherwise
    // store a mangled value without complaint.
    if (!payload::util::IsValidUtf8(v)) {
      throw payload::util::InvalidArgument(what + ": label '" + k + "' has a value that is not valid UTF-8");
    }
  }
}

} // namespace payload::service
