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

/*static*/
std::shared_ptr<arrow::Buffer> RamArrowStore::OpenShm(const std::string& name, size_t size_bytes, bool writable,
                                                      const payload::util::FilePermissions& perms) {
  int fd = -1;

  if (writable) {
    fd = shm_open(name.c_str(), O_CREAT | O_RDWR, 0666);
    if (fd < 0) {
      throw std::runtime_error("shm_open(create) failed for " + name + ": " + strerror(errno));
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
  }

  if (size_bytes == 0) {
    close(fd);
    throw std::runtime_error("shm segment has zero size: " + name);
  }

  const int prot = writable ? (PROT_READ | PROT_WRITE) : PROT_READ;
  void*     ptr  = mmap(nullptr, size_bytes, prot, MAP_SHARED, fd, 0);
  if (ptr == MAP_FAILED) {
    const int saved = errno;
    close(fd);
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
*/
std::shared_ptr<arrow::Buffer> RamArrowStore::Allocate(const PayloadID& id, uint64_t size_bytes) {
  const auto name = ShmName(id);
  auto       buf  = OpenShm(name, size_bytes, /*writable=*/true, data_permissions_);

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
  auto       buf  = OpenShm(name, 0, /*writable=*/false);

  std::unique_lock lock(mutex_);
  buffers_[Key(id)] = buf;
  return buf;
}

/*
  Write: used for promotions (DISK → RAM). Create shm and copy data in.
*/
void RamArrowStore::Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool /*fsync*/) {
  const auto name       = ShmName(id);
  const auto size_bytes = static_cast<size_t>(buffer->size());
  auto       buf        = OpenShm(name, size_bytes, /*writable=*/true, data_permissions_);

  std::memcpy(reinterpret_cast<uint8_t*>(buf->mutable_data()), buffer->data(), size_bytes);

  std::unique_lock lock(mutex_);
  buffers_[Key(id)] = buf;
}

namespace {

// Where glibc's shm_open places POSIX shared memory objects on Linux.
constexpr const char* kShmDir = "/dev/shm";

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

    const std::string uuid_hex = name.substr(prefix.size());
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
