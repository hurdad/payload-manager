// Runs a fuzz target over files and directories of saved inputs, for builds
// without libFuzzer (GCC, the sanitizer jobs). This is how the seed corpus,
// and every crash ever minimised into it, stays a regression test.
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size);

namespace {
void RunFile(const std::filesystem::path& path, int& count) {
  std::ifstream              in(path, std::ios::binary);
  const std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  LLVMFuzzerTestOneInput(bytes.data(), bytes.size());
  ++count;
}
} // namespace

int main(int argc, char** argv) {
  int count = 0;
  for (int i = 1; i < argc; ++i) {
    const std::filesystem::path arg(argv[i]);
    if (std::filesystem::is_directory(arg)) {
      for (const auto& entry : std::filesystem::recursive_directory_iterator(arg)) {
        if (entry.is_regular_file()) RunFile(entry.path(), count);
      }
    } else {
      RunFile(arg, count);
    }
  }
  LLVMFuzzerTestOneInput(nullptr, 0); // the empty input, always
  std::printf("replayed %d inputs\n", count + 1);
  return count > 0 ? 0 : 1; // an empty corpus means the path is wrong
}
