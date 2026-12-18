
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/cpp/channel.h"
#include "payload/manager/services/v1/payload_admin_service.grpc.pb.h"
#include "payload/manager/services/v1/payload_catalog_service.grpc.pb.h"
#include "payload/manager/services/v1/payload_data_service.grpc.pb.h"
#include "payload/manager/v1.hpp"

using namespace payload::manager::v1;

static void Usage() {
  std::cout << "Usage:\n"
            << "  payloadctl <addr> allocate <size_bytes> [tier=ram|disk-hot|disk-cold|gpu] [-l key=value]...\n"
            << "  payloadctl <addr> commit <uuid>\n"
            << "  payloadctl <addr> resolve <uuid>\n"
            << "  payloadctl <addr> lease <uuid>\n"
            << "  payloadctl <addr> release <lease_id>\n"
            << "  payloadctl <addr> delete <uuid>\n"
            << "  payloadctl <addr> promote <uuid> <tier=ram|disk-hot|disk-cold|gpu|object>\n"
            << "  payloadctl <addr> spill <uuid>\n"
            << "  payloadctl <addr> prefetch <uuid> <tier=ram|disk-hot|disk-cold|gpu|object>\n"
            << "  payloadctl <addr> pin <uuid> [duration_ms]\n"
            << "  payloadctl <addr> unpin <uuid>\n"
            << "  payloadctl <addr> stats\n"
            << "  payloadctl <addr> list [tier=ram|disk-hot|disk-cold|gpu|object] [-l key=value]...\n"
            << "  payloadctl <addr> label <uuid> [key=value | key-]...   set or remove labels; prints the result\n"
            << "\n"
            << "-l/--label key=value attaches a label on allocate, and on list keeps only\n"
            << "payloads that carry every given label.\n"
            << "\n"
            << "<addr> is a gRPC target:\n"
            << "  host:port                              TCP\n"
            << "  unix:///run/payload-manager/pm.sock    Unix socket (three slashes)\n"
            << "\n"
            << "TLS and authentication come from the environment:\n"
            << "  PAYLOAD_MANAGER_TLS_CA           PEM CA bundle; enables TLS\n"
            << "  PAYLOAD_MANAGER_TOKEN            bearer token\n"
            << "  PAYLOAD_MANAGER_TOKEN_FILE       file holding the token, instead of the above\n"
            << "  PAYLOAD_MANAGER_TLS_CERT/_KEY    client certificate, for mutual TLS\n"
            << "  PAYLOAD_MANAGER_TLS_SERVER_NAME  name to verify against, when <addr> is not it\n";
}

static int HexNibble(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
  if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
  return -1;
}

static PayloadID MakeID(const std::string& s) {
  // Strip dashes and collect hex characters.
  std::string hex;
  hex.reserve(32);
  for (char c : s) {
    if (c == '-') continue;
    if (HexNibble(c) < 0) {
      // Thrown rather than std::exit: exit runs atexit handlers while gRPC's
      // threads are still live. main reports it and returns 1 as before.
      throw std::runtime_error("invalid uuid: non-hex character in '" + s + "'");
    }
    hex.push_back(c);
  }
  if (hex.size() != 32) {
    throw std::runtime_error("invalid uuid: expected 32 hex chars, got " + std::to_string(hex.size()));
  }

  // Convert 32 hex chars to 16 raw bytes.
  std::string bytes(16, '\0');
  for (size_t i = 0; i < 16; ++i) {
    bytes[i] = static_cast<char>((HexNibble(hex[2 * i]) << 4) | HexNibble(hex[2 * i + 1]));
  }

  PayloadID id;
  id.set_value(bytes);
  return id;
}

static LeaseID MakeLeaseID(const std::string& s) {
  auto    id = MakeID(s);
  LeaseID lease_id;
  lease_id.set_value(id.value());
  return lease_id;
}

static std::string ToUuidString(const std::string& bytes) {
  if (bytes.size() != 16) {
    return "<invalid id>";
  }

  static constexpr char kHex[] = "0123456789abcdef";
  std::string           out;
  out.reserve(36);
  for (size_t i = 0; i < bytes.size(); ++i) {
    const auto b = static_cast<unsigned char>(bytes[i]);
    if (i == 4 || i == 6 || i == 8 || i == 10) out.push_back('-');
    out.push_back(kHex[b >> 4]);
    out.push_back(kHex[b & 0x0F]);
  }
  return out;
}

// "key=value" -> {key, value}. The server checks the key's characters and
// the limits; this only splits.
static std::optional<std::pair<std::string, std::string>> ParseLabel(const std::string& arg) {
  const auto eq = arg.find('=');
  if (eq == std::string::npos || eq == 0) return std::nullopt;
  return std::make_pair(arg.substr(0, eq), arg.substr(eq + 1));
}

// Splits the arguments after a command into -l/--label pairs and the rest.
// Returns false, having said why, on a malformed label.
static bool SplitLabelArgs(int argc, char** argv, int first, google::protobuf::Map<std::string, std::string>* labels,
                           std::vector<std::string>* rest) {
  for (int i = first; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "-l" || arg == "--label") {
      if (i + 1 >= argc) {
        std::cerr << arg << " needs a key=value\n";
        return false;
      }
      const auto kv = ParseLabel(argv[++i]);
      if (!kv) {
        std::cerr << "invalid label '" << argv[i] << "': expected key=value\n";
        return false;
      }
      (*labels)[kv->first] = kv->second;
    } else {
      rest->push_back(arg);
    }
  }
  return true;
}

static std::string FormatLabels(const google::protobuf::Map<std::string, std::string>& labels) {
  const std::map<std::string, std::string> sorted(labels.begin(), labels.end());
  std::string                              out;
  for (const auto& [k, v] : sorted) out += (out.empty() ? "" : ",") + k + "=" + v;
  return out.empty() ? "-" : out;
}

// A non-negative decimal integer argument, or nullopt after saying on stderr
// what is wrong with it. std::stoull alone throws on "abc", reads "-1" as
// 2^64-1 and "5s" as 5; all three used to end in an uncaught exception or a
// request nobody meant.
static std::optional<uint64_t> ParseCount(const std::string& arg, const char* what) {
  if (arg.empty() || arg.find_first_not_of("0123456789") != std::string::npos) {
    std::cerr << "invalid " << what << ": '" << arg << "' is not a non-negative integer\n";
    return std::nullopt;
  }
  try {
    return std::stoull(arg);
  } catch (const std::out_of_range&) {
    std::cerr << "invalid " << what << ": '" << arg << "' is too large\n";
    return std::nullopt;
  }
}

static std::optional<Tier> ParseTier(std::string value) {
  // The usage text, the README and every example spell this `tier=ram`, but
  // only the bare name used to parse, so the documented form was rejected
  // with "unsupported tier: tier=ram". Accept both.
  constexpr std::string_view kPrefix = "tier=";
  if (value.rfind(kPrefix, 0) == 0) {
    value.erase(0, kPrefix.size());
  }
  if (value == "ram") {
    return TIER_RAM;
  }
  if (value == "disk-hot") {
    return TIER_DISK_HOT;
  }
  if (value == "disk-cold") {
    return TIER_DISK_COLD;
  }
  if (value == "gpu") {
    return TIER_GPU;
  }
  if (value == "object") {
    return TIER_OBJECT;
  }
  return std::nullopt;
}

namespace {
int Run(int argc, char** argv) {
  if (argc < 3) {
    Usage();
    return 1;
  }

  std::string addr = argv[1];
  std::string cmd  = argv[2];

  // Transport security and the bearer token come from the environment rather
  // than from flags: this CLI's arguments are positional (<addr> <cmd> ...),
  // and the connection settings are per-deployment rather than per-invocation,
  // so they belong with PAYLOAD_MANAGER_ENDPOINT and not in argv. Unset
  // variables mean an insecure channel, exactly as before.
  std::shared_ptr<grpc::Channel> channel;
  try {
    channel = payload::client::MakeChannel(addr);
  } catch (const std::exception& e) {
    std::cerr << "payloadctl: " << e.what() << "\n";
    return 1;
  }

  auto data_stub    = PayloadDataService::NewStub(channel);
  auto catalog_stub = PayloadCatalogService::NewStub(channel);
  auto admin_stub   = PayloadAdminService::NewStub(channel);

  grpc::ClientContext ctx;

  // ------------------------------------------------------------

  if (cmd == "allocate") {
    if (argc < 4) return 1;

    const auto parsed_size = ParseCount(argv[3], "size_bytes");
    if (!parsed_size) return 1;
    const uint64_t size_bytes = *parsed_size;

    AllocatePayloadRequest   req;
    std::vector<std::string> rest;
    if (!SplitLabelArgs(argc, argv, 4, req.mutable_labels(), &rest)) return 1;
    if (rest.size() > 1) {
      std::cerr << "unexpected argument: " << rest[1] << "\n";
      return 1;
    }

    Tier preferred_tier = TIER_RAM;
    if (!rest.empty()) {
      auto parsed = ParseTier(rest[0]);
      if (!parsed.has_value()) {
        std::cerr << "unsupported tier: " << rest[0] << "\n";
        return 1;
      }
      preferred_tier = parsed.value();
    }

    req.set_size_bytes(size_bytes);
    req.set_preferred_tier(preferred_tier);

    AllocatePayloadResponse resp;

    auto status = catalog_stub->AllocatePayload(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    // Without the id this command's output is unusable: allocate is the only
    // way to mint a payload, and every command after it takes the uuid.
    std::cout << "id=" << ToUuidString(resp.payload_descriptor().payload_id().value()) << "\n";
    std::cout << "tier=" << resp.payload_descriptor().tier() << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "commit") {
    if (argc < 4) return 1;

    CommitPayloadRequest req;
    *req.mutable_id() = MakeID(argv[3]);

    CommitPayloadResponse resp;

    auto status = catalog_stub->CommitPayload(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "committed\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "resolve") {
    if (argc < 4) return 1;

    ResolveSnapshotRequest req;
    *req.mutable_id() = MakeID(argv[3]);

    ResolveSnapshotResponse resp;

    auto status = data_stub->ResolveSnapshot(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "tier=" << resp.payload_descriptor().tier() << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "lease") {
    if (argc < 4) return 1;

    AcquireReadLeaseRequest req;
    *req.mutable_id() = MakeID(argv[3]);
    req.set_min_lease_duration_ms(5000);

    AcquireReadLeaseResponse resp;

    auto status = data_stub->AcquireReadLease(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "lease=" << ToUuidString(resp.lease_id().value()) << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "delete") {
    if (argc < 4) return 1;

    DeleteRequest req;
    *req.mutable_id() = MakeID(argv[3]);

    google::protobuf::Empty resp;

    auto status = catalog_stub->Delete(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "deleted\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "release") {
    if (argc < 4) return 1;

    ReleaseLeaseRequest req;
    *req.mutable_lease_id() = MakeLeaseID(argv[3]);

    google::protobuf::Empty resp;

    auto status = data_stub->ReleaseLease(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "released\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "promote") {
    if (argc < 5) return 1;

    auto parsed = ParseTier(argv[4]);
    if (!parsed.has_value()) {
      std::cerr << "unsupported tier: " << argv[4] << "\n";
      return 1;
    }

    PromoteRequest req;
    *req.mutable_id() = MakeID(argv[3]);
    req.set_target_tier(parsed.value());
    req.set_policy(PROMOTION_POLICY_BEST_EFFORT);

    PromoteResponse resp;

    auto status = catalog_stub->Promote(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "tier=" << resp.payload_descriptor().tier() << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "spill") {
    if (argc < 4) return 1;

    SpillRequest req;
    *req.add_ids() = MakeID(argv[3]);
    req.set_policy(SPILL_POLICY_BEST_EFFORT);

    SpillResponse resp;

    auto status = catalog_stub->Spill(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "results=" << resp.results_size() << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "prefetch") {
    if (argc < 5) return 1;

    auto parsed = ParseTier(argv[4]);
    if (!parsed.has_value()) {
      std::cerr << "unsupported tier: " << argv[4] << "\n";
      return 1;
    }

    PrefetchRequest req;
    *req.mutable_id() = MakeID(argv[3]);
    req.set_target_tier(parsed.value());

    google::protobuf::Empty resp;

    auto status = catalog_stub->Prefetch(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "prefetched\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "pin") {
    if (argc < 4) return 1;

    PinRequest req;
    *req.mutable_id() = MakeID(argv[3]);
    if (argc >= 5) {
      // Milliseconds, digits only: "-1" was a pin of 2^64-1 ms and "5s" one of 5 ms.
      const auto duration_ms = ParseCount(argv[4], "duration_ms");
      if (!duration_ms) return 1;
      req.set_duration_ms(*duration_ms);
    }

    google::protobuf::Empty resp;

    auto status = catalog_stub->Pin(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "pinned\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "unpin") {
    if (argc < 4) return 1;

    UnpinRequest req;
    *req.mutable_id() = MakeID(argv[3]);

    google::protobuf::Empty resp;

    auto status = catalog_stub->Unpin(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    std::cout << "unpinned\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "stats") {
    StatsRequest  req;
    StatsResponse resp;

    auto status = admin_stub->Stats(&ctx, req, &resp);

    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }

    // Payload counts per tier, then the bytes they hold. The first four
    // lines are as they have always been; the cold tier and the byte totals
    // used to be left out, so a deployment's cold storage did not show at all.
    std::cout << "ram=" << resp.payloads_ram() << "\n";
    std::cout << "disk_hot=" << resp.payloads_disk_hot() << "\n";
    std::cout << "gpu=" << resp.payloads_gpu() << "\n";
    std::cout << "object=" << resp.payloads_object() << "\n";
    std::cout << "disk_cold=" << resp.payloads_disk_cold() << "\n";
    std::cout << "bytes_ram=" << resp.bytes_ram() << "\n";
    std::cout << "bytes_disk_hot=" << resp.bytes_disk_hot() << "\n";
    std::cout << "bytes_gpu=" << resp.bytes_gpu() << "\n";
    std::cout << "bytes_object=" << resp.bytes_object() << "\n";
    std::cout << "bytes_disk_cold=" << resp.bytes_disk_cold() << "\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "list") {
    ListPayloadsRequest      req;
    std::vector<std::string> rest;
    if (!SplitLabelArgs(argc, argv, 3, req.mutable_label_selector(), &rest)) return 1;
    if (rest.size() > 1) {
      std::cerr << "unexpected argument: " << rest[1] << "\n";
      return 1;
    }
    if (!rest.empty()) {
      auto parsed = ParseTier(rest[0]);
      if (!parsed.has_value()) {
        std::cerr << "unsupported tier: " << rest[0] << "\n";
        return 1;
      }
      req.set_tier_filter(parsed.value());
    }

    std::cout << std::left << std::setw(38) << "UUID" << std::setw(11) << "TIER" << std::setw(12) << "STATE" << std::setw(14) << "SIZE"
              << std::setw(10) << "AGE(s)" << std::setw(8) << "LEASES" << "LABELS" << "\n";

    const uint64_t now_ms =
        static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());

    // Indexed by Tier enum value, so every slot up to the highest value must be
    // filled — including TIER_VOID (5) and TIER_RAM_RING (6), which printed as
    // "?" before TIER_DISK_COLD (7) forced this array to grow.
    //
    // These are the same spellings ParseTier accepts, so a tier read out of a
    // list can be pasted straight back into a `list tier=` or `promote` call.
    // "obj" was not one of them.
    static const char* kTierName[]  = {"?", "gpu", "ram", "disk-hot", "object", "void", "ring", "disk-cold"};
    static const char* kStateName[] = {"?", "allocated", "active", "spilling", "durable", "evicting", "deleting", "expired", "deleted"};

    // Every page, not the first: with no page_size the server sends its
    // default of 50, and the count printed below was of that page -- a
    // catalog of thousands listed as "50 payload(s)". The largest page the
    // server allows keeps the round trips down.
    req.set_page_size(500);
    uint64_t shown = 0;
    for (;;) {
      ListPayloadsResponse resp;
      grpc::ClientContext  page_ctx; // a ClientContext is good for one call

      auto status = catalog_stub->ListPayloads(&page_ctx, req, &resp);

      if (!status.ok()) {
        std::cerr << status.error_message() << "\n";
        return 2;
      }

      for (const auto& p : resp.payloads()) {
        const std::string uuid = ToUuidString(p.id().value());

        int tier_idx  = (p.tier() >= 0 && p.tier() < static_cast<int>(std::size(kTierName))) ? p.tier() : 0;
        int state_idx = (p.state() >= 0 && p.state() < 9) ? p.state() : 0;

        const std::string age = (p.created_at_ms() > 0 && now_ms >= p.created_at_ms()) ? std::to_string((now_ms - p.created_at_ms()) / 1000) : "?";

        std::cout << std::left << std::setw(38) << uuid << std::setw(11) << kTierName[tier_idx] << std::setw(12) << kStateName[state_idx]
                  << std::setw(14) << p.size_bytes() << std::setw(10) << age << std::setw(8) << p.active_leases() << FormatLabels(p.labels()) << "\n";
      }
      shown += static_cast<uint64_t>(resp.payloads_size());

      // An empty page with a token would loop for ever on a server that
      // misbehaves; treat it as the end.
      if (resp.next_page_token().empty() || resp.payloads_size() == 0) break;
      req.set_page_token(resp.next_page_token());
    }

    std::cout << shown << " payload(s)\n";
    return 0;
  }

  // ------------------------------------------------------------

  if (cmd == "label") {
    if (argc < 4) {
      Usage();
      return 1;
    }
    UpdatePayloadLabelsRequest req;
    *req.mutable_id() = MakeID(argv[3]);
    for (int i = 4; i < argc; ++i) {
      const std::string arg = argv[i];
      if (arg.size() > 1 && arg.back() == '-' && arg.find('=') == std::string::npos) {
        req.add_remove(arg.substr(0, arg.size() - 1));
      } else if (const auto kv = ParseLabel(arg)) {
        (*req.mutable_set())[kv->first] = kv->second;
      } else {
        std::cerr << "invalid label '" << arg << "': expected key=value to set or key- to remove\n";
        return 1;
      }
    }

    UpdatePayloadLabelsResponse resp;
    auto                        status = catalog_stub->UpdatePayloadLabels(&ctx, req, &resp);
    if (!status.ok()) {
      std::cerr << status.error_message() << "\n";
      return 2;
    }
    const std::map<std::string, std::string> sorted(resp.labels().begin(), resp.labels().end());
    for (const auto& [k, v] : sorted) std::cout << k << "=" << v << "\n";
    return 0;
  }

  Usage();
  return 1;
}
} // namespace

int main(int argc, char** argv) {
  // Anything Run does not handle itself (a bad_alloc, a stray std::exception
  // from a helper) is reported, not left to std::terminate.
  try {
    return Run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "payloadctl: " << e.what() << "\n";
  } catch (...) {
    std::cerr << "payloadctl: unknown error\n";
  }
  return 1;
}
