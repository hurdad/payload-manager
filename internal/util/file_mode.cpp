#include "internal/util/file_mode.hpp"

#include <grp.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <stdexcept>
#include <vector>

namespace payload::util {

std::optional<mode_t> ParseOctalMode(const std::string& text, const std::string& what) {
  if (text.empty()) return std::nullopt;
  if (text.size() > 4 || text.find_first_not_of("01234567") != std::string::npos) {
    throw std::runtime_error(what + " '" + text + "' is not an octal mode such as \"0660\"");
  }
  const auto mode = static_cast<mode_t>(std::stoul(text, nullptr, 8));
  if (mode & ~mode_t{0777}) {
    throw std::runtime_error(what + " '" + text + "' sets bits beyond 0777; only read/write/execute permissions are accepted");
  }
  return mode;
}

std::optional<gid_t> ResolveGroup(const std::string& text, const std::string& what) {
  if (text.empty()) return std::nullopt;
  if (text.find_first_not_of("0123456789") == std::string::npos) {
    // Range-checked before the cast: gid_t is 32 bits, so "4294967296" used to
    // wrap to 0 and hand the files to root's group without a word.
    gid_t gid{};
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), gid);
    if (ec != std::errc{} || end != text.data() + text.size() || gid == static_cast<gid_t>(-1)) {
      throw std::runtime_error(what + " '" + text + "' is out of range for a group id");
    }
    return gid;
  }
  std::vector<char> buf(16384);
  struct group      grp{};
  struct group*     found = nullptr;
  const int         err   = ::getgrnam_r(text.c_str(), &grp, buf.data(), buf.size(), &found);
  if (err != 0 || found == nullptr) {
    throw std::runtime_error(what + " '" + text + "' is not a known group" + (err != 0 ? std::string(": ") + std::strerror(err) : ""));
  }
  return found->gr_gid;
}

namespace {
// errno is read first, before anything here can disturb it.
[[noreturn]] void RefusedChown(const std::string& what, gid_t gid) {
  const int saved = errno;
  throw std::runtime_error("cannot give " + what + " group " + std::to_string(gid) +
                           " (the process must belong to the group): " + std::strerror(saved));
}

[[noreturn]] void RefusedChmod(const std::string& what, mode_t mode) {
  const int saved = errno;
  char      text[8];
  (void)std::snprintf(text, sizeof(text), "%04o", static_cast<unsigned>(mode));
  throw std::runtime_error("cannot give " + what + " mode " + std::string(text) + ": " + std::strerror(saved));
}
} // namespace

void ApplyPermissions(int fd, const FilePermissions& p, const std::string& what) {
  if (p.gid && ::fchown(fd, static_cast<uid_t>(-1), *p.gid) != 0) RefusedChown(what, *p.gid);
  if (p.mode && ::fchmod(fd, *p.mode) != 0) RefusedChmod(what, *p.mode);
}

void ApplyPermissions(const std::string& path, const FilePermissions& p, const std::string& what) {
  if (p.gid && ::chown(path.c_str(), static_cast<uid_t>(-1), *p.gid) != 0) RefusedChown(what, *p.gid);
  if (p.mode && ::chmod(path.c_str(), *p.mode) != 0) RefusedChmod(what, *p.mode);
}

} // namespace payload::util
