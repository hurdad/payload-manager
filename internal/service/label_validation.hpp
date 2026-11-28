#pragma once

#include <google/protobuf/map.h>

#include <cstddef>
#include <string>

namespace payload::service {

// Label limits, checked at the API so a bad label is INVALID_ARGUMENT naming
// the problem rather than a database error. Keys are lowercase so selectors do
// not depend on case; values are free text.
inline constexpr std::size_t kMaxLabelKeyLen   = 63;
inline constexpr std::size_t kMaxLabelValueLen = 256;

/// Throws payload::util::InvalidArgument (prefixed with `what`) unless `key`
/// is 1-63 characters of a-z, 0-9, '.', '_', '/' and '-'.
void ValidateLabelKey(const std::string& what, const std::string& key);

/// Every key as above, every value valid UTF-8 of at most 256 bytes, and at most
/// PayloadManager::kMaxLabels labels.
void ValidateLabels(const std::string& what, const google::protobuf::Map<std::string, std::string>& labels);

} // namespace payload::service
