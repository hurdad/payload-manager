// The small config-value parsers: bind addresses, octal modes, group ids.
//  - UnixSocketPath: empty for non-unix targets; otherwise a suffix of the
//    target, and never the two-slash authority form.
//  - ParseOctalMode: anything accepted is at most four octal digits and <= 0777.
//  - ResolveGroup (numeric only, so no NSS lookups): an accepted id is the
//    number written, never a wrapped one.
#include <charconv>
#include <exception>
#include <string>

#include "fuzz_check.hpp"
#include "internal/runtime/credentials.hpp"
#include "internal/util/file_mode.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  const std::string input(reinterpret_cast<const char*>(data), size);

  try {
    const auto path = payload::runtime::UnixSocketPath(input);
    if (!path.empty()) {
      FUZZ_CHECK(input.rfind("unix:", 0) == 0);
      FUZZ_CHECK(input.size() >= path.size() && input.compare(input.size() - path.size(), path.size(), path) == 0);
      FUZZ_CHECK(input.rfind("unix://", 0) != 0 || input.rfind("unix:///", 0) == 0);
    } else {
      FUZZ_CHECK(input.rfind("unix:", 0) != 0 || input.size() == 5);
    }
  } catch (const std::exception&) {
  }

  try {
    if (const auto mode = payload::util::ParseOctalMode(input, "fuzz")) {
      FUZZ_CHECK(input.size() <= 4);
      FUZZ_CHECK(*mode <= 0777);
    }
  } catch (const std::exception&) {
  }

  if (!input.empty() && input.find_first_not_of("0123456789") == std::string::npos) {
    try {
      if (const auto gid = payload::util::ResolveGroup(input, "fuzz")) {
        unsigned long long written = 0;
        const auto [end, ec]       = std::from_chars(input.data(), input.data() + input.size(), written);
        FUZZ_CHECK(ec == std::errc{} && end == input.data() + input.size());
        FUZZ_CHECK(static_cast<unsigned long long>(*gid) == written);
      }
    } catch (const std::exception&) {
    }
  }
  return 0;
}
