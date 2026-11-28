#pragma once

#include <map>
#include <string>

namespace payload::db::postgres {

// Labels are a flat JSON object of strings in the labels JSONB column. The
// protobuf JSON codec does the quoting, so no value can break out of it.
std::string LabelsToJson(const std::map<std::string, std::string>& labels);

/// Throws std::runtime_error for anything but a JSON object of strings.
std::map<std::string, std::string> LabelsFromJson(const std::string& json);

} // namespace payload::db::postgres
