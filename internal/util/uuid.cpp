
#include "uuid.hpp"

#include <sys/random.h>

#include <cerrno>
#include <cstring>
#include <iomanip>
#include <sstream>
#include <stdexcept>

#include "payload/manager/v1.hpp"

namespace payload::util {

namespace {

// Fills `out` from the kernel's CSPRNG. getrandom(2) on the urandom pool only
// blocks before the pool is first seeded (early boot) and, for requests this
// small, is never interrupted part-way; EINTR is retried all the same.
void FillRandom(uint8_t* out, size_t size) {
  size_t done = 0;
  while (done < size) {
    const ssize_t n = ::getrandom(out + done, size - done, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("GenerateUUID: getrandom failed: ") + std::strerror(errno));
    }
    done += static_cast<size_t>(n);
  }
}

} // namespace

// Version 4, all 122 random bits from the OS. This used to be a thread_local
// mt19937_64 seeded with one 32-bit random_device value: only 2^32 sequences
// existed, so two threads (or two starts) that drew the same seed minted the
// same payload ids, and anyone who saw a few ids could predict the next ones.
// Payload and lease ids are both capabilities of a sort -- a lease id is all
// Release asks for -- so they come from the CSPRNG.
UUID GenerateUUID() {
  UUID id{};
  FillRandom(id.data(), id.size());

  id[6] = (id[6] & 0x0fu) | 0x40u; // version 4
  id[8] = (id[8] & 0x3fu) | 0x80u; // RFC4122 variant

  return id;
}

std::string ToString(const UUID& id) {
  std::ostringstream oss;

  for (size_t i = 0; i < id.size(); ++i) {
    if (i == 4 || i == 6 || i == 8 || i == 10) oss << "-";
    oss << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(id[i]);
  }
  return oss.str();
}

UUID FromString(const std::string& str) {
  UUID        id{};
  std::string hex;

  for (char c : str)
    if (c != '-') hex += c;

  if (hex.size() != 32) throw std::runtime_error("Invalid UUID string");

  for (size_t i = 0; i < 16; ++i) id[i] = static_cast<uint8_t>(std::stoul(hex.substr(i * 2, 2), nullptr, 16));

  return id;
}

payload::manager::v1::PayloadID ToProto(const UUID& id) {
  payload::manager::v1::PayloadID p;
  p.set_value(id.data(), id.size());
  return p;
}

payload::manager::v1::LeaseID ToLeaseProto(const UUID& id) {
  payload::manager::v1::LeaseID lease_id;
  lease_id.set_value(id.data(), id.size());
  return lease_id;
}

UUID FromProto(const payload::manager::v1::PayloadID& p) {
  static_assert(std::tuple_size<UUID>::value == 16, "UUID must be exactly 16 bytes");
  if (p.value().size() != sizeof(UUID{})) throw std::runtime_error("Invalid PayloadID size");

  UUID id{};
  std::memcpy(id.data(), p.value().data(), sizeof(id));
  return id;
}

UUID FromProto(const payload::manager::v1::LeaseID& p) {
  static_assert(std::tuple_size<UUID>::value == 16, "UUID must be exactly 16 bytes");
  if (p.value().size() != sizeof(UUID{})) throw std::runtime_error("Invalid LeaseID size");

  UUID id{};
  std::memcpy(id.data(), p.value().data(), sizeof(id));
  return id;
}

std::string PayloadIdToHex(const payload::manager::v1::PayloadID& id) {
  if (id.value().size() == 16) {
    return ToString(FromProto(id));
  }
  return id.value();
}

std::string PayloadIdForLog(const payload::manager::v1::PayloadID& id) {
  if (id.value().size() == 16) {
    return ToString(FromProto(id));
  }
  return "<invalid id, " + std::to_string(id.value().size()) + " bytes>";
}

} // namespace payload::util
