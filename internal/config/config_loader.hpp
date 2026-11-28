#pragma once

#include <string>

#include "config/config.pb.h"

namespace YAML {
class Node;
}

namespace payload::config {

/*
  Loads RuntimeConfig from YAML file.

  YAML is converted to JSON then parsed into protobuf.
*/
class ConfigLoader {
 public:
  static payload::runtime::config::RuntimeConfig LoadFromYaml(const std::string& path);

  /// The same, from YAML text rather than a file. Throws std::runtime_error
  /// for anything that is not a valid configuration.
  static payload::runtime::config::RuntimeConfig LoadFromYamlString(const std::string& yaml);

 private:
  static payload::runtime::config::RuntimeConfig FromYamlNode(const YAML::Node& yaml);
};

} // namespace payload::config
