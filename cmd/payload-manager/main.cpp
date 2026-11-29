#include <execinfo.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

#include "internal/config/config_loader.hpp"
#include "internal/factory.hpp"
#include "internal/observability/logging.hpp"
#include "internal/observability/spans.hpp"
#include "internal/runtime/credentials.hpp"
#include "internal/runtime/server.hpp"
#include "internal/storage/storage_factory.hpp"

using payload::runtime::Server;

static volatile std::sig_atomic_t g_running = 1;

void HandleSignal(int) {
  g_running = 0;
}

static void HandleSigsegv(int /*sig*/) {
  void* buf[64];
  int   n = backtrace(buf, 64);
  // Only async-signal-safe calls: backtrace_symbols mallocs, so a crash inside
  // the allocator deadlocked here instead of printing anything. (backtrace
  // itself can allocate on its first call, which is why main calls it once.)
  static constexpr char kHeader[] = "\n[SIGSEGV] backtrace:\n";
  (void)!write(STDERR_FILENO, kHeader, sizeof(kHeader) - 1);
  backtrace_symbols_fd(buf, n, STDERR_FILENO);
  _exit(139);
}

namespace {

void PrintUsage(std::ostream& out) {
  out << "Usage:\n"
      << "  payload-manager <config.yaml>\n"
      << "  payload-manager --config <config.yaml>\n"
      << "  payload-manager --config=<config.yaml>\n"
      << "  payload-manager --help\n";
}

} // namespace

int main(int argc, char** argv) {
  // Accept all three spellings. --config=<path> used to fall through to the
  // usage message, which is the form most other services take and the one an
  // operator reaches for first.
  std::string config_path;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];

    if (arg == "--help" || arg == "-h") {
      PrintUsage(std::cout);
      return 0;
    }

    if (arg.rfind("--config=", 0) == 0) {
      config_path = arg.substr(std::string("--config=").size());
    } else if (arg == "--config") {
      if (i + 1 >= argc) {
        std::cerr << "payload-manager: --config requires a path" << std::endl;
        PrintUsage(std::cerr);
        return 1;
      }
      config_path = argv[++i];
    } else if (!arg.empty() && arg[0] == '-') {
      std::cerr << "payload-manager: unrecognised option '" << arg << "'" << std::endl;
      PrintUsage(std::cerr);
      return 1;
    } else {
      config_path = arg; // bare positional
    }
  }

  if (config_path.empty()) {
    std::cerr << "payload-manager: no config file given" << std::endl;
    PrintUsage(std::cerr);
    return 1;
  }

  try {
    // ------------------------------------------------------------
    // Load configuration
    // ------------------------------------------------------------
    auto config = payload::config::ConfigLoader::LoadFromYaml(config_path);

    payload::observability::InitializeTracing(config);
    payload::observability::InitializeMetrics(config);
    payload::observability::InitializeLogging(config);

    // ------------------------------------------------------------
    // Check how to listen, before building anything
    // ------------------------------------------------------------
    // All three throw rather than start wrong: a tls block that is present but
    // unusable, a Unix socket another instance is listening on, a socket mode
    // or group that does not parse. They run before Build because Build is not
    // side-effect free — it opens the shm prefix and disk root and purges
    // orphaned segments — so a second instance started by mistake must be
    // turned away before it touches the first one's storage.
    auto bind_addresses     = payload::runtime::ResolveBindAddresses(config.server());
    auto credentials        = payload::runtime::BuildServerCredentials(config.server());
    auto socket_permissions = payload::runtime::ResolveSocketPermissions(config.server());
    (void)payload::storage::StorageFactory::DataPermissions(config.storage());     // a bad storage.data_mode fails here, before Build
    payload::storage::StorageFactory::ValidateObjectCompression(config.storage()); // and an unusable object codec
    // gRPC needs a few threads of its own for polling, so a tiny cap would
    // refuse every call; turn that away here rather than start unusable.
    constexpr uint32_t kDefaultMaxThreads = 1024;
    const uint32_t     max_threads        = config.server().max_threads() == 0 ? kDefaultMaxThreads : config.server().max_threads();
    if (max_threads < 16) {
      throw std::runtime_error("server.max_threads must be at least 16 (got " + std::to_string(max_threads) + ")");
    }

    // ------------------------------------------------------------
    // Build application (dependency graph)
    // ------------------------------------------------------------
    // Both on the heap so shutdown can destroy them, in order, before the
    // telemetry they log and report through: the tiering loop, spill workers
    // and ring publisher in `app` kept running while logging was shut down,
    // and a warning from one of them then dereferenced the destroyed logger.
    auto app = std::make_unique<payload::factory::Application>(payload::factory::Build(config));

    // ------------------------------------------------------------
    // Start server
    // ------------------------------------------------------------

    auto server_holder =
        std::make_unique<Server>(bind_addresses, std::move(credentials), std::move(app->grpc_services), static_cast<int>(max_threads));
    auto& server = *server_holder;

    // Register signal handlers before starting server to avoid race window.
    (void)std::signal(SIGINT, HandleSignal);
    (void)std::signal(SIGTERM, HandleSignal);
    {
      void* warm[1];
      (void)backtrace(warm, 1); // loads libgcc now, not inside the handler
    }
    (void)std::signal(SIGSEGV, HandleSigsegv);

    {
      payload::runtime::SocketUmaskGuard umask_guard(socket_permissions);
      server.Start();
    }
    payload::runtime::ApplySocketPermissions(bind_addresses, socket_permissions);
    {
      std::string listening;
      for (const auto& address : bind_addresses) {
        if (!listening.empty()) listening += ", ";
        listening += address;
      }
      PAYLOAD_LOG_INFO("Payload Manager started", {payload::observability::StringField("bind_address", listening),
                                                   payload::observability::BoolField("tls", payload::runtime::TlsEnabled(config.server())),
                                                   payload::observability::BoolField("auth", payload::runtime::AuthEnabled(config.server())),
                                                   payload::observability::IntField("max_threads", max_threads)});
    }

    while (g_running) std::this_thread::sleep_for(std::chrono::seconds(1));

    PAYLOAD_LOG_INFO("Shutting down payload manager");

    server.Stop();
    // The services (RingService holds pointers into app's ring state), then
    // the background workers, then telemetry.
    server_holder.reset();
    app.reset();
    payload::observability::ShutdownLogging();
    payload::observability::ShutdownMetrics();
    payload::observability::ShutdownTracing();
  } catch (const std::exception& e) {
    PAYLOAD_LOG_ERROR("Fatal error", {payload::observability::StringField("error", e.what())});
    payload::observability::ShutdownLogging();
    payload::observability::ShutdownMetrics();
    payload::observability::ShutdownTracing();
    return 2;
  }

  return 0;
}
