#include "internal/util/file_mode.hpp"

#include <grp.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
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
    return static_cast<gid_t>(std::stoul(text));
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
[[noreturn]] void Refused(const char* op, const std::string& what, const FilePermissions& p) {
  const int   saved = errno;
  std::string detail;
  if (std::string(op) == "chown") {
    detail = " group " + std::to_string(*p.gid) + " (the process must belong to the group)";
  } else {
    char mode[8];
    std::snprintf(mode, sizeof(mode), "%04o", static_cast<unsigned>(*p.mode));
    detail = " mode " + std::string(mode);
  }
  throw std::runtime_error("cannot give " + what + detail + ": " + std::strerror(saved));
}
} // namespace

void ApplyPermissions(int fd, const FilePermissions& p, const std::string& what) {
  if (p.gid && ::fchown(fd, static_cast<uid_t>(-1), *p.gid) != 0) Refused("chown", what, p);
  if (p.mode && ::fchmod(fd, *p.mode) != 0) Refused("chmod", what, p);
}

void ApplyPermissions(const std::string& path, const FilePermissions& p, const std::string& what) {
  if (p.gid && ::chown(path.c_str(), static_cast<uid_t>(-1), *p.gid) != 0) Refused("chown", what, p);
  if (p.mode && ::chmod(path.c_str(), *p.mode) != 0) Refused("chmod", what, p);
}

} // namespace payload::util
