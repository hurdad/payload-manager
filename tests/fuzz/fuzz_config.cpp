// The YAML config loader: YAML -> protobuf Value -> JSON -> RuntimeConfig.
// Any input either loads or throws std::exception; nothing else.
#include <google/protobuf/stubs/logging.h>

#include <exception>
#include <string>

#include "internal/config/config_loader.hpp"

namespace {
// Most fuzzer inputs carry bytes that are not UTF-8, and protobuf logs a
// "String field ... contains invalid UTF-8 data" ERROR for each one before
// the loader rejects the input. That was ~1,500 lines a second, about 90,000
// lines per CI run, burying anything that mattered. The loader's own
// behaviour (load or throw) is what this target checks, so the log is noise.
const bool kProtobufLogSilenced = [] {
  google::protobuf::SetLogHandler(nullptr);
  return true;
}();
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  try {
    (void)payload::config::ConfigLoader::LoadFromYamlString(std::string(reinterpret_cast<const char*>(data), size));
  } catch (const std::exception&) {
  }
  return 0;
}
