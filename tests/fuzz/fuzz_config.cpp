// The YAML config loader: YAML -> protobuf Value -> JSON -> RuntimeConfig.
// Any input either loads or throws std::exception; nothing else.
#include <exception>
#include <string>

#include "internal/config/config_loader.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  try {
    (void)payload::config::ConfigLoader::LoadFromYamlString(std::string(reinterpret_cast<const char*>(data), size));
  } catch (const std::exception&) {
  }
  return 0;
}
