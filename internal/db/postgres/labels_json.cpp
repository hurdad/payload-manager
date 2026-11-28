#include "labels_json.hpp"

#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>

#include <stdexcept>

#include "internal/util/utf8.hpp"

namespace payload::db::postgres {

std::string LabelsToJson(const std::map<std::string, std::string>& labels) {
  google::protobuf::Struct s;
  for (const auto& [k, v] : labels) {
    // MessageToJsonString logs and carries on for a non-UTF-8 string, and
    // what it writes is not the input. Refuse instead of storing a corruption.
    if (!payload::util::IsValidUtf8(k) || !payload::util::IsValidUtf8(v)) throw std::runtime_error("labels: '" + k + "' is not valid UTF-8");
    (*s.mutable_fields())[k].set_string_value(v);
  }
  std::string out;
  if (!google::protobuf::util::MessageToJsonString(s, &out).ok()) throw std::runtime_error("labels: cannot encode as JSON");
  return out;
}

std::map<std::string, std::string> LabelsFromJson(const std::string& json) {
  google::protobuf::Struct s;
  if (!google::protobuf::util::JsonStringToMessage(json, &s).ok()) throw std::runtime_error("labels: stored value is not a JSON object");
  std::map<std::string, std::string> out;
  for (const auto& [k, v] : s.fields()) {
    if (v.kind_case() != google::protobuf::Value::kStringValue) throw std::runtime_error("labels: value for '" + k + "' is not a string");
    out.emplace(k, v.string_value());
  }
  return out;
}

} // namespace payload::db::postgres
