#include "disk_arrow_store.hpp"

#include <arrow/io/file.h>
#include <fcntl.h>
#include <google/protobuf/util/json_util.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>

#include "internal/storage/common/arrow_utils.hpp"
#include "internal/storage/common/path_utils.hpp"
#include "internal/util/uuid.hpp"
#include "payload/manager/v1.hpp"

namespace payload::storage {

using namespace payload::storage::common;
using namespace payload::manager::v1;

namespace {

// Convert a PayloadID to its hex-string key, handling binary (16-byte) UUIDs.
std::string Key(const PayloadID& id) {
  if (id.value().size() == 16) {
    payload::util::UUID uuid{};
    static_assert(sizeof(uuid) == 16, "UUID must be exactly 16 bytes");
    std::memcpy(uuid.data(), id.value().data(), sizeof(uuid));
    return payload::util::ToString(uuid);
  }
  return id.value();
}

} // namespace

namespace {

// fsync a file or directory by path. Throws: a sync that fails means the
// bytes may not be on disk, and the caller is about to say they are.
void SyncPath(const std::filesystem::path& path, int flags) {
  const int fd = open(path.c_str(), flags | O_CLOEXEC);
  if (fd < 0) {
    throw std::runtime_error("disk fsync: open failed for " + path.string() + ": " + std::strerror(errno));
  }
  const int rc    = ::fsync(fd);
  const int saved = errno;
  close(fd);
  if (rc != 0) {
    throw std::runtime_error("disk fsync failed for " + path.string() + ": " + std::strerror(saved));
  }
}

void SyncDirectory(const std::filesystem::path& dir) {
  SyncPath(dir, O_RDONLY | O_DIRECTORY);
}

} // namespace

DiskArrowStore::DiskArrowStore(const std::filesystem::path& root, Tier tier, payload::util::FilePermissions data_permissions, bool fsync)
    : root_(std::filesystem::absolute(root).lexically_normal()), tier_(tier), data_permissions_(data_permissions), fsync_(fsync) {
  std::filesystem::create_directories(root_);
  // Leftovers of a Write or WriteSidecar a crash interrupted.
  std::error_code ec;
  for (std::filesystem::directory_iterator it(root_, ec), end; !ec && it != end; it.increment(ec)) {
    if (it->path().extension() == ".tmp") {
      std::error_code remove_ec;
      std::filesystem::remove(it->path(), remove_ec);
    }
  }
}

std::filesystem::path DiskArrowStore::PayloadFile(const PayloadID& id) const {
  return PayloadPath(root_, Key(id));
}

/*
  Pre-allocate the backing file so the client can mmap it writable.
  Uses open(O_CREAT|O_EXCL) + ftruncate to reserve space atomically.
  The return value is unused by PayloadManager::Allocate.
*/
std::shared_ptr<arrow::Buffer> DiskArrowStore::Allocate(const PayloadID& id, uint64_t size_bytes) {
  const auto path = PayloadPath(root_, Key(id));

  int fd = open(path.c_str(), O_RDWR | O_CREAT | O_EXCL, S_IRUSR | S_IWUSR);
  if (fd < 0) {
    throw std::runtime_error("disk allocate: open failed for " + path.string() + ": " + std::strerror(errno));
  }
  try {
    payload::util::ApplyPermissions(fd, data_permissions_, "payload file " + path.string());
  } catch (...) {
    close(fd);
    std::filesystem::remove(path);
    throw;
  }

  if (size_bytes > 0 && ftruncate(fd, static_cast<off_t>(size_bytes)) != 0) {
    const int saved = errno;
    close(fd);
    std::filesystem::remove(path);
    throw std::runtime_error("disk allocate: ftruncate failed for " + path.string() + ": " + std::strerror(saved));
  }

  close(fd);
  return nullptr;
}

/*
  Read entire payload from disk.
*/
std::shared_ptr<arrow::Buffer> DiskArrowStore::Read(const PayloadID& id) {
  auto path = PayloadPath(root_, Key(id));

  auto file = Unwrap(arrow::io::ReadableFile::Open(path.string()));
  return ReadAll(file);
}

uint64_t DiskArrowStore::Size(const PayloadID& id) {
  return static_cast<uint64_t>(std::filesystem::file_size(PayloadPath(root_, Key(id))));
}

/*
  Atomic write:
      write tmp → flush → rename
*/
void DiskArrowStore::Write(const PayloadID& id, const std::shared_ptr<arrow::Buffer>& buffer, bool fsync) {
  auto       final_path = PayloadPath(root_, Key(id));
  auto       tmp_path   = final_path.string() + ".tmp";
  const bool sync       = fsync || fsync_;

  // Plain POSIX rather than arrow::io::FileOutputStream, whose Flush() does
  // not fsync: with it, fsync=true reached the disk no sooner than false.
  {
    const int fd = open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH);
    if (fd < 0) {
      throw std::runtime_error("disk write: open failed for " + tmp_path + ": " + std::strerror(errno));
    }
    const auto* data = buffer->data();
    auto        left = static_cast<size_t>(buffer->size());
    while (left > 0) {
      const ssize_t n = ::write(fd, data, left);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) {
        const int saved = errno;
        close(fd);
        std::error_code ec;
        std::filesystem::remove(tmp_path, ec);
        throw std::runtime_error("disk write: write failed for " + tmp_path + ": " + std::strerror(saved));
      }
      data += n;
      left -= static_cast<size_t>(n);
    }
    if (sync && ::fsync(fd) != 0) {
      const int saved = errno;
      close(fd);
      std::error_code ec;
      std::filesystem::remove(tmp_path, ec);
      throw std::runtime_error("disk write: fsync failed for " + tmp_path + ": " + std::strerror(saved));
    }
    if (close(fd) != 0) {
      const int       saved = errno;
      std::error_code ec;
      std::filesystem::remove(tmp_path, ec);
      throw std::runtime_error("disk write: close failed for " + tmp_path + ": " + std::strerror(saved));
    }
  }

  try {
    // On the tmp file, so the payload never appears under its final name
    // with the wrong mode.
    payload::util::ApplyPermissions(tmp_path, data_permissions_, "payload file " + final_path.string());
    std::filesystem::rename(tmp_path, final_path);
  } catch (...) {
    std::error_code ec;
    std::filesystem::remove(tmp_path, ec);
    throw;
  }
  // The rename is only durable once the directory entry is.
  if (sync) SyncDirectory(root_);
}

void DiskArrowStore::Sync(const PayloadID& id) {
  if (!fsync_) return;
  SyncPath(PayloadPath(root_, Key(id)), O_RDONLY);
  SyncDirectory(root_);
}

/*
  Remove payload from disk. Sidecar is cleaned up best-effort.
*/
void DiskArrowStore::Remove(const PayloadID& id) {
  std::filesystem::remove(PayloadPath(root_, Key(id)));
  std::error_code ec;
  std::filesystem::remove(SidecarPath(root_, Key(id)), ec);
}

/*
  Write <uuid>.meta.json alongside the data file.
  Uses write-to-tmp + atomic rename for crash safety.
*/
void DiskArrowStore::WriteSidecar(const PayloadID& id, const payload::manager::catalog::v1::PayloadArchiveMetadata& meta) {
  google::protobuf::util::JsonPrintOptions opts;
  opts.add_whitespace = true;

  std::string json;
  auto        status = google::protobuf::util::MessageToJsonString(meta, &json, opts);
  if (!status.ok()) {
    throw std::runtime_error("WriteSidecar: serialization failed for " + Key(id) + ": " + status.ToString());
  }

  const auto path = SidecarPath(root_, Key(id));
  const auto tmp  = path.string() + ".tmp";

  // Written with write(2) like the payload itself, so that every step can
  // fail visibly: an ofstream that could not write (a full disk) was closed
  // by its destructor without a word, and the short file was then renamed
  // over a good sidecar.
  const auto fail = [&](const char* what, int saved) {
    std::error_code ec;
    std::filesystem::remove(tmp, ec);
    throw std::runtime_error(std::string("WriteSidecar: ") + what + " failed for " + tmp + ": " + std::strerror(saved));
  };
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0666);
  if (fd < 0) {
    throw std::runtime_error("WriteSidecar: open failed for " + tmp + ": " + std::strerror(errno));
  }
  const char* data = json.data();
  size_t      left = json.size();
  while (left > 0) {
    const ssize_t n = ::write(fd, data, left);
    if (n < 0) {
      if (errno == EINTR) continue;
      const int saved = errno;
      close(fd);
      fail("write", saved);
    }
    data += n;
    left -= static_cast<size_t>(n);
  }
  // The sidecar is as durable as the payload it describes.
  if (fsync_ && ::fsync(fd) != 0) {
    const int saved = errno;
    close(fd);
    fail("fsync", saved);
  }
  if (close(fd) != 0) {
    fail("close", errno);
  }

  try {
    payload::util::ApplyPermissions(tmp, data_permissions_, "sidecar " + path.string());
    std::filesystem::rename(tmp, path);
  } catch (...) {
    std::error_code ec;
    std::filesystem::remove(tmp, ec);
    throw;
  }
  // The rename is only durable once the directory entry is.
  if (fsync_) SyncDirectory(root_);
}

} // namespace payload::storage
