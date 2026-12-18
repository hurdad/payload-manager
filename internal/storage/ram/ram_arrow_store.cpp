#include "ram_arrow_store.hpp"

#include <arrow/buffer.h>
#include <arrow/memory_pool.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>

#include "internal/util/errors.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

using namespace payload::manager::v1;

// ---------------------------------------------------------------------------
// ShmBuffer — Arrow buffer backed by a POSIX shm mmap.
// Munmaps on destruction; does NOT unlink (caller's job). It holds no file
// descriptor: a mapping outlives the fd it was made from, and the store keeps
// one of these per RAM payload, so holding the fd as well ran the process
// into RLIMIT_NOFILE at about a thousand payloads.
// ---------------------------------------------------------------------------
namespace {

class ShmBuffer final : public arrow::MutableBuffer {
 public:
  ShmBuffer(void* ptr, int64_t size) : arrow::MutableBuffer(static_cast<uint8_t*>(ptr), size), ptr_(ptr), size_(size) {
  }

  ~ShmBuffer() override {
    if (ptr_ && ptr_ != MAP_FAILED) {
      munmap(ptr_, static_cast<size_t>(size_));
    }
  }

 private:
  void*   ptr_;
  int64_t size_;
};

} // namespace

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/*static*/
std::string RamArrowStore::Key(const PayloadID& id) {
  if (id.value().size() == 16) {
    payload::util::UUID uuid{};
    static_assert(sizeof(uuid) == 16, "UUID must be exactly 16 bytes");
    std::memcpy(uuid.data(), id.value().data(), sizeof(uuid));
    return payload::util::ToString(uuid);
  }
  return id.value();
}

std::string RamArrowStore::ShmName(const PayloadID& id) const {
  return ShmName(id, shm_prefix_);
}

/*static*/
std::string RamArrowStore::ShmName(const PayloadID& id, const std::string& prefix) {
  return "/" + prefix + "-" + Key(id);
}

namespace {

// Take the segment's pages now. ftruncate only sets a size: tmpfs hands out
// pages on first touch, and when it has none left the touch is a SIGBUS -- in
// the client writing its payload, or here in the memcpy of a promotion, which
// takes the whole server down. posix_fallocate makes the shortage an error
// code at the one point that can still report it.
//
// Returns 0 or an errno value (posix_fallocate does not set errno).
int ReservePages(int fd, size_t size_bytes) {
  int rc = 0;
  do {
    rc = posix_fallocate(fd, 0, static_cast<off_t>(size_bytes));
  } while (rc == EINTR);
  return rc;
}

} // namespace

/*static*/
std::shared_ptr<arrow::Buffer> RamArrowStore::OpenShm(const std::string& name, size_t size_bytes, ShmOpenMode mode,
                                                      const payload::util::FilePermissions& perms) {
  const bool writable = mode != ShmOpenMode::kRead;
  int        fd       = -1;

  if (writable) {
    if (size_bytes == 0) {
      // Before anything is created: there used to be a segment left behind.
      throw std::runtime_error("shm segment has zero size: " + name);
    }
    // O_EXCL always. Without it, opening a name that is already a payload
    // truncated that payload's segment in place and handed it out again, and
    // the caller's rollback then unlinked it.
    fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
    if (fd < 0 && errno == EEXIST && mode == ShmOpenMode::kReplace) {
      // A payload moving back into RAM can find a segment under its own name:
      // the copy an earlier move left when the process died before recording
      // it (the start-up sweep keeps it, the id being a known payload). The
      // catalog says the bytes live elsewhere, so the leftover is replaced --
      // by a new segment, not by truncating the old one, so that anything
      // still mapping the old one keeps its pages.
      shm_unlink(name.c_str());
      fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
    }
    if (fd < 0) {
      const int saved = errno;
      if (saved == EEXIST) {
        throw std::runtime_error("shm segment " + name + " already exists; refusing to overwrite it");
      }
      throw std::runtime_error("shm_open(create) failed for " + name + ": " + strerror(saved));
    }
    if (!perms.empty()) {
      // Configured (storage.data_mode / data_group): it has to take effect,
      // since it is the access control on the payload's bytes.
      try {
        payload::util::ApplyPermissions(fd, perms, "shm segment " + name);
      } catch (...) {
        close(fd);
        shm_unlink(name.c_str());
        throw;
      }
    } else if (fchmod(fd, 0666) != 0) {
      // Historic default: fchmod overrides the process umask so cross-user
      // access works. Best-effort (an NFS-mounted tmpfs may not honour it);
      // the segment remains usable by the owning process.
      (void)errno;
    }
    if (ftruncate(fd, static_cast<off_t>(size_bytes)) != 0) {
      const int saved = errno;
      close(fd);
      shm_unlink(name.c_str());
      throw std::runtime_error("ftruncate failed for " + name + ": " + strerror(saved));
    }
    if (const int rc = ReservePages(fd, size_bytes); rc != 0) {
      close(fd);
      shm_unlink(name.c_str());
      if (rc == ENOSPC || rc == ENOMEM || rc == EDQUOT) {
        // The tier's accounting thought there was room and the tmpfs (or the
        // container's memory limit) disagrees: something else is using it.
        throw payload::util::ResourceExhausted("RAM tier: no room in /dev/shm for a " + std::to_string(size_bytes) + "-byte payload (" +
                                               strerror(rc) + ")");
      }
      throw std::runtime_error("posix_fallocate(" + std::to_string(size_bytes) + ") failed for " + name + ": " + strerror(rc));
    }
  } else {
    fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) {
      throw std::runtime_error("shm_open(read) failed for " + name + ": " + strerror(errno));
    }
    if (size_bytes == 0) {
      struct stat st{};
      if (fstat(fd, &st) == 0) {
        size_bytes = static_cast<size_t>(st.st_size);
      }
    }
    if (size_bytes == 0) {
      close(fd);
      throw std::runtime_error("shm segment has zero size: " + name);
    }
  }

  const int prot = writable ? (PROT_READ | PROT_WRITE) : PROT_READ;
  void*     ptr  = mmap(nullptr, size_bytes, prot, MAP_SHARED, fd, 0);
  if (ptr == MAP_FAILED) {
    const int saved = errno;
    close(fd);
    if (writable) shm_unlink(name.c_str()); // ours, and nothing refers to it yet
    throw std::runtime_error("mmap failed for " + name + ": " + strerror(saved));
  }

  close(fd);
  return std::make_shared<ShmBuffer>(ptr, static_cast<int64_t>(size_bytes));
}

// ---------------------------------------------------------------------------
// StorageBackend implementation
// ---------------------------------------------------------------------------

/*
  Allocate: create the shm segment so the client can map and write into it.
  The server holds the mmap'd buffer so spill/promotion can read it.

  The id is new, so the name must be too: an existing segment is an error
  (and is left as it is), never something to reuse.
*/
std::shared_ptr<arrow::Buffer> RamArrowStore::Allocate(const PayloadID& id, uint64_t size_bytes) {
  const auto name = ShmName(id);
  auto       buf  = OpenShm(name, size_bytes, ShmOpenMode::kCreate, data_permissions_);

  std::unique_lock lock(mutex_);
  buffers_[Key(id)] = buf;
  return buf;
}

/*
  Read: return the cached mmap buffer. If not cached (after a restart, the
  shm segment persists), re-open and cache it.
*/
std::shared_ptr<arrow::Buffer> RamArrowStore::Read(const PayloadID& id) {
  {
    std::shared_lock lock(mutex_);
    auto             it = buffers_.find(Key(id));
    if (it != buffers_.end()) {
      return it->second;
    }
  }

  // Re-open after restart
  const auto name = ShmName(id);
  auto       buf  = OpenShm(name, 0, ShmOpenMode::kRead);

  std::unique_lock lock(mutex_);
  buffers_[Key(id)] = buf;
  return buf;
}

/*
  Write: used for promotions (DISK → RAM). Create shm and copy data in.
  The pages are reserved before the copy, so a full tmpfs is an error here
  rather than a SIGBUS in the memcpy.
*/
void RamArrowStore::Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool /*fsync*/) {
  const auto name       = ShmName(id);
  const auto size_bytes = static_cast<size_t>(buffer->size());
  auto       buf        = OpenShm(name, size_bytes, ShmOpenMode::kReplace, data_permissions_);

  std::memcpy(reinterpret_cast<uint8_t*>(buf->mutable_data()), buffer->data(), size_bytes);

  std::unique_lock lock(mutex_);
  buffers_[Key(id)] = buf;
}

namespace {

// Where glibc's shm_open places POSIX shared memory objects on Linux.
constexpr const char* kShmDir = "/dev/shm";

// xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx in lower-case hex: what util::ToString
// writes, and so what every payload segment's name ends in.
bool IsCanonicalUuid(const std::string& s) {
  if (s.size() != 36) return false;
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (c != '-') return false;
    } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
      return false;
    }
  }
  return true;
}

} // namespace

/*static*/
std::optional<uint64_t> RamArrowStore::ShmTotalBytes() {
  struct statvfs st{};
  if (statvfs(kShmDir, &st) != 0) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(st.f_blocks) * static_cast<uint64_t>(st.f_frsize);
}

/*static*/
std::optional<uint64_t> RamArrowStore::ShmFreeBytes() {
  struct statvfs st{};
  if (statvfs(kShmDir, &st) != 0) {
    return std::nullopt;
  }
  // f_bavail, not f_bfree: the former excludes blocks reserved for root, which
  // an unprivileged process cannot use anyway.
  return static_cast<uint64_t>(st.f_bavail) * static_cast<uint64_t>(st.f_frsize);
}

std::optional<uint64_t> RamArrowStore::AvailableBytes() const {
  const auto now = std::chrono::steady_clock::now();

  std::lock_guard<std::mutex> lock(avail_guard_);
  if (avail_checked_at_.time_since_epoch().count() != 0 && now - avail_checked_at_ < kCacheTtl) {
    return avail_cached_;
  }

  avail_cached_     = ShmFreeBytes();
  avail_checked_at_ = now;
  return avail_cached_;
}

/*
  PurgeOrphans: reclaim segments left behind by a previous process.

  POSIX shm segments live in /dev/shm on Linux (glibc's shm_open maps names
  there directly), so enumerating that directory is how we find ours.
*/
std::size_t RamArrowStore::PurgeOrphans(const std::unordered_set<std::string>& known_uuid_hex) {
  namespace fs = std::filesystem;

  const std::string prefix = shm_prefix_ + "-";

  std::error_code ec;
  if (!fs::is_directory(kShmDir, ec)) {
    // No tmpfs to sweep (unusual, but not fatal — Allocate would fail later
    // with a clearer error than anything we could raise here).
    return 0;
  }

  std::size_t removed = 0;
  for (fs::directory_iterator it(kShmDir, ec), end; !ec && it != end; it.increment(ec)) {
    const std::string name = it->path().filename().string();
    if (name.size() <= prefix.size() || name.compare(0, prefix.size(), prefix) != 0) {
      continue; // not ours
    }

    // Only a name that is exactly "<prefix>-<uuid>" is a payload segment of
    // this prefix. Everything else that merely starts the same way is left
    // alone: "pm-ring-<id>-slot<n>" is a ring slot (the ring recreates its
    // own at start-up), and "pm-b-<uuid>" belongs to an instance whose prefix
    // is "pm-b". Taking every "pm-*" name unlinked a neighbour's live
    // payloads and ring slots whenever this instance started.
    const std::string uuid_hex = name.substr(prefix.size());
    if (!IsCanonicalUuid(uuid_hex)) {
      continue;
    }
    if (known_uuid_hex.count(uuid_hex) != 0) {
      continue; // live payload
    }

    // shm_unlink takes the /-prefixed name, not the filesystem path.
    if (shm_unlink(("/" + name).c_str()) == 0) {
      ++removed;
    }
    // A failure here is benign: another process may have unlinked it first, or
    // it may belong to a different user. Either way it is not ours to reclaim.
  }

  std::unique_lock lock(mutex_);
  for (auto it = buffers_.begin(); it != buffers_.end();) {
    it = (known_uuid_hex.count(it->first) == 0) ? buffers_.erase(it) : std::next(it);
  }

  return removed;
}

/*
  Remove: unlink the shm segment and drop the cached buffer.
  Existing client mappings continue to work until they munmap.
*/
void RamArrowStore::Remove(const PayloadID& id) {
  const auto name = ShmName(id);
  shm_unlink(name.c_str()); // best-effort; ignore error if already gone

  std::unique_lock lock(mutex_);
  buffers_.erase(Key(id));
}

} // namespace payload::storage
