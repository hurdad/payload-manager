#pragma once

// Parsing and applying a configured file mode and group: shared by the Unix
// socket settings (server.socket_mode / socket_group) and the data files the
// storage tiers create (storage.data_mode / data_group).

#include <sys/types.h>

#include <optional>
#include <string>

namespace payload::util {

struct FilePermissions {
  std::optional<mode_t> mode;
  std::optional<gid_t>  gid;

  bool empty() const {
    return !mode && !gid;
  }
};

/// An octal mode written as a string ("0660"); empty yields nullopt. Throws
/// std::runtime_error naming `what` for anything that is not octal or that
/// sets bits beyond 0777: setuid/setgid/sticky are never wanted here.
std::optional<mode_t> ParseOctalMode(const std::string& text, const std::string& what);

/// A group name or numeric gid; empty yields nullopt. Throws naming `what`
/// for a name the system does not know.
std::optional<gid_t> ResolveGroup(const std::string& text, const std::string& what);

/// fchown then fchmod (group first: until the group is right, a group-only
/// mode admits no one). Fields that are unset are left alone. Throws naming
/// `what` when the kernel refuses.
void ApplyPermissions(int fd, const FilePermissions& permissions, const std::string& what);

/// The same, by path.
void ApplyPermissions(const std::string& path, const FilePermissions& permissions, const std::string& what);

} // namespace payload::util
