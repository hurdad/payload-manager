#include "config_loader.hpp"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>
#include <yaml-cpp/yaml.h>

#include <cstdlib>
#include <sstream>
#include <stdexcept>

namespace payload::config {

// `type` is the message the node is being read as, when it is one: the config
// message at the root, a sub-message under a message-typed key, an element of
// a repeated message field. Null for scalars and for anything under an
// unknown key (which the JSON parser rejects by name afterwards).
static void YamlToProtoValue(const YAML::Node& node, google::protobuf::Value* value, const google::protobuf::Descriptor* type);

// google.protobuf.* messages (Struct, Value, Duration, the wrappers) have JSON
// forms of their own in which null or a scalar is meaningful; they are passed
// through untouched.
static bool IsWellKnown(const google::protobuf::Descriptor* type) {
  return type->file()->package() == "google.protobuf";
}

// The field `key` names in a message of type `parent`, matched as the JSON
// parser matches it: by proto name or by lowerCamelCase name.
static const google::protobuf::FieldDescriptor* FindField(const google::protobuf::Descriptor* parent, const std::string& key) {
  const auto* field = parent->FindFieldByName(key);
  return field != nullptr ? field : parent->FindFieldByCamelcaseName(key);
}

static void SetScalarValue(const YAML::Node& node, google::protobuf::Value* value) {
  std::string scalar_value = node.Scalar();

  // A quoted scalar is a string, full stop — that is the whole reason YAML has
  // quoting. yaml-cpp reports the non-specific tag "!" for single- and
  // double-quoted scalars and "?" for plain ones, which is the only place that
  // distinction survives into the parsed node.
  //
  // Without this check the inference below runs on quoted text too, and
  // `ring_id: "42"` became a JSON number, which the proto's string field then
  // rejected with `invalid value 42 for type TYPE_STRING`. An operator who did
  // the one thing YAML offers to disambiguate got a type error for their
  // trouble. Numbered rings and all-digit object-store credentials are the
  // realistic cases; this also keeps "nan", "inf" and "0x10" — all of which
  // strtod happily accepts — as the strings they were written as.
  if (node.Tag() == "!") {
    value->set_string_value(scalar_value);
    return;
  }

  // detect numeric / bool
  if (scalar_value == "true" || scalar_value == "false") {
    value->set_bool_value(scalar_value == "true");
    return;
  }

  char*        endptr        = nullptr;
  const double numeric_value = strtod(scalar_value.c_str(), &endptr);
  if (endptr && *endptr == '\0') {
    value->set_number_value(numeric_value);
    return;
  }

  value->set_string_value(scalar_value);
}

static void YamlToProtoValue(const YAML::Node& node, google::protobuf::Value* value, const google::protobuf::Descriptor* type) {
  switch (node.Type()) {
    case YAML::NodeType::Null:
      value->set_null_value(google::protobuf::NullValue::NULL_VALUE);
      break;

    case YAML::NodeType::Scalar:
      SetScalarValue(node, value);
      break;

    case YAML::NodeType::Sequence: {
      auto* list_value = value->mutable_list_value();
      for (const auto& child : node) {
        // Elements of a repeated message field have the field's type.
        YamlToProtoValue(child, list_value->add_values(), type);
      }
      break;
    }

    case YAML::NodeType::Map: {
      auto*      struct_value = value->mutable_struct_value();
      const bool known        = type != nullptr && !IsWellKnown(type);
      for (auto it : node) {
        const std::string key   = it.first.Scalar();
        auto*             child = &(*struct_value->mutable_fields())[key];
        const auto*       field = known ? FindField(type, key) : nullptr;
        const bool  is_message  = field != nullptr && field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE && !field->is_map();
        const auto* child_type  = is_message ? field->message_type() : nullptr;

        // A key with nothing under it -- `tls:` with every line below
        // commented out, or a template that rendered no children -- is a YAML
        // null, and JSON null for a message field means "absent". For
        // server.tls and server.auth, absent means off, so a block the
        // operator plainly wrote started the server in plaintext with no
        // authentication and no warning. A message-typed key that is present
        // is a present, empty message: `tls:` reads as `tls: {}`, which is
        // on, and fails the start for its missing certificate paths.
        // (Repeated and map fields keep null, which reads as empty.)
        if (it.second.IsNull() && is_message && !field->is_repeated() && !IsWellKnown(child_type)) {
          child->mutable_struct_value();
          continue;
        }
        YamlToProtoValue(it.second, child, child_type);
      }
      break;
    }

    default:
      throw std::runtime_error("Unsupported YAML node");
  }
}

// ------------------------------------------------------------
// Public loader
// ------------------------------------------------------------

payload::runtime::config::RuntimeConfig ConfigLoader::LoadFromYaml(const std::string& path) {
  YAML::Node yaml;
  try {
    yaml = YAML::LoadFile(path);
  } catch (const std::exception& e) {
    throw std::runtime_error("Failed to load YAML config: " + std::string(e.what()));
  }
  return FromYamlNode(yaml);
}

payload::runtime::config::RuntimeConfig ConfigLoader::LoadFromYamlString(const std::string& text) {
  YAML::Node yaml;
  try {
    yaml = YAML::Load(text);
  } catch (const std::exception& e) {
    throw std::runtime_error("Failed to load YAML config: " + std::string(e.what()));
  }
  return FromYamlNode(yaml);
}

payload::runtime::config::RuntimeConfig ConfigLoader::FromYamlNode(const YAML::Node& yaml) {
  google::protobuf::Value json_value;
  YamlToProtoValue(yaml, &json_value, payload::runtime::config::RuntimeConfig::descriptor());

  std::string json;
  auto        to_json_status = google::protobuf::util::MessageToJsonString(json_value, &json);
  if (!to_json_status.ok()) {
    throw std::runtime_error("Failed to serialize YAML to JSON: " + std::string(to_json_status.message()));
  }

  payload::runtime::config::RuntimeConfig config;

  google::protobuf::util::JsonParseOptions options;
  options.ignore_unknown_fields = false;

  auto status = google::protobuf::util::JsonStringToMessage(json, &config, options);

  if (!status.ok()) {
    throw std::runtime_error("Invalid configuration: " + std::string(status.message()));
  }

  return config;
}

} // namespace payload::config
