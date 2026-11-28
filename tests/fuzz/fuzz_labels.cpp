// Labels arrive from clients (validation) and come back from the labels JSONB
// column (decoding).
//  - ValidateLabels accepts exactly what the documented rule allows.
//  - LabelsToJson then LabelsFromJson returns the same labels.
//  - LabelsFromJson on arbitrary text either throws or returns; never crashes.
//
// Input: lines of key=value; the whole input is also tried as JSON.
#include <google/protobuf/map.h>

#include <exception>
#include <map>
#include <string>
#include <string_view>

#include "fuzz_check.hpp"
#include "internal/core/payload_manager.hpp"
#include "internal/db/postgres/labels_json.hpp"
#include "internal/service/label_validation.hpp"
#include "internal/util/utf8.hpp"

namespace {
bool KeyAllowed(const std::string& key) {
  if (key.empty() || key.size() > payload::service::kMaxLabelKeyLen) return false;
  for (const char c : key) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '/' || c == '-';
    if (!ok) return false;
  }
  return true;
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  const std::string input(reinterpret_cast<const char*>(data), size);

  google::protobuf::Map<std::string, std::string> labels;
  std::map<std::string, std::string>              plain;
  std::string_view                                rest(input);
  while (!rest.empty()) {
    const auto nl   = rest.find('\n');
    const auto line = rest.substr(0, nl);
    rest            = nl == std::string_view::npos ? std::string_view{} : rest.substr(nl + 1);
    const auto eq   = line.find('=');
    if (eq == std::string_view::npos) continue;
    const std::string key(line.substr(0, eq));
    const std::string value(line.substr(eq + 1));
    labels[key] = value;
    plain[key]  = value;
  }

  bool expected = labels.size() <= payload::core::PayloadManager::kMaxLabels;
  for (const auto& [k, v] : labels) {
    expected = expected && KeyAllowed(k) && v.size() <= payload::service::kMaxLabelValueLen && payload::util::IsValidUtf8(v);
  }
  bool accepted = true;
  try {
    payload::service::ValidateLabels("fuzz", labels);
  } catch (const std::exception&) {
    accepted = false;
  }
  FUZZ_CHECK(accepted == expected);

  // LabelsToJson refuses strings that are not UTF-8 (a refusal, not a
  // failure); what it does encode must come back unchanged. The badutf8 seed
  // is the case that used to encode "successfully" into something else.
  std::string json;
  try {
    json = payload::db::postgres::LabelsToJson(plain);
  } catch (const std::exception&) {
    json.clear();
  }
  if (!json.empty()) FUZZ_CHECK(payload::db::postgres::LabelsFromJson(json) == plain);

  try {
    (void)payload::db::postgres::LabelsFromJson(input);
  } catch (const std::exception&) {
  }
  return 0;
}
