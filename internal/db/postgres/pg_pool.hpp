#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <pqxx/pqxx>
#include <string>
#include <string_view>
#include <vector>

namespace payload::db::postgres {

/*
  PgPool

  Bounded connection pool used by PgRepository.

  Design notes:
  -------------
  - Each transaction gets its own connection; libpqxx connections are NOT
    thread-safe, so they are never shared while checked out.
  - Connections are reused. Acquire() takes one off the idle list, opens a new
    one only while under max_connections, and otherwise waits, up to
    acquire_timeout, for another transaction to return one. Past the timeout
    it throws payload::util::Unavailable rather than waiting forever: a
    request stuck here holds whatever locks its caller took.
  - A connection that is no longer open is never reused. libpqxx 7 does not
    reconnect, so after a Postgres restart every pooled connection is dead;
    Release() closes those instead of returning them, and DiscardIdle() lets
    a transaction that found one dead throw the rest away too.
  - Prepared statements are installed once per connection, when it is opened,
    and live for as long as the connection does.

  Do not put a transaction-pooling proxy (PgBouncer and friends) in front of
  this. Two things here need a pinned session and would break quietly:

    - The prepared statements above are named and server-side. Under
      transaction pooling a given query can land on any backend, where the
      name does not exist.
    - factory::BuildRepository holds a session-level pg_try_advisory_lock for
      the life of the process as the single-instance guard. Session-level
      locks need the session to stay put; proxied, the guard stops guarding
      without saying so.

  There is also nothing to gain: one process holding at most max_connections
  long-lived connections is not the many-short-lived-clients problem those
  proxies solve, and the single-instance lock rules out running several
  instances against one database anyway.

  Lifetime:
    Repository owns shared_ptr<PgPool>
    Transaction acquires shared_ptr<pqxx::connection>
*/

class PgPool : public std::enable_shared_from_this<PgPool> {
 public:
  static constexpr std::size_t               kDefaultMaxConnections = 16;
  static constexpr std::chrono::milliseconds kDefaultAcquireTimeout{10'000};

  // max_connections 0 means kDefaultMaxConnections, acquire_timeout 0 means
  // kDefaultAcquireTimeout: both are what an unset config field reads as.
  explicit PgPool(std::string conninfo, std::size_t max_connections = kDefaultMaxConnections,
                  std::chrono::milliseconds acquire_timeout = kDefaultAcquireTimeout);

  // Take a ready-to-use connection from the pool, opening one if the pool is
  // below max_connections and waiting up to acquire_timeout if it is not.
  std::shared_ptr<pqxx::connection> Acquire();

  // Close every idle connection. Called when one turned out to be dead, which
  // after a server restart means they all are.
  void DiscardIdle();

  struct Stats {
    std::size_t idle   = 0;
    std::size_t in_use = 0;
    std::size_t max    = 0;
  };
  Stats GetStats() const;

  // Telemetry hooks. The db library sits below observability, so the pool
  // reports through these and the factory points them at the metrics. Set
  // once, before the pool is shared; any may be left empty.
  struct Events {
    std::function<void(std::size_t idle, std::size_t in_use)> on_stats; // after every change
    std::function<void(double seconds)>                       on_wait;  // per successful Acquire
    std::function<void(std::string_view kind)>                on_error; // "pool_timeout" | "broken_connection"
  };
  void SetEvents(Events events);
  // A transaction found its connection broken (pg_tx.cpp).
  void ReportError(std::string_view kind) const;

 private:
  // Reports idle and in-use counts through events_.on_stats. Called with
  // mutex_ held.
  void                              PublishStatsLocked() const;
  static void                       PrepareStatements(pqxx::connection& conn);
  std::shared_ptr<pqxx::connection> Wrap(pqxx::connection* conn);
  void                              Release(pqxx::connection* conn);

  std::string               conninfo_;
  std::size_t               max_connections_;
  std::chrono::milliseconds acquire_timeout_;
  Events                    events_;

  mutable std::mutex                             mutex_;
  std::condition_variable                        cv_;
  std::vector<std::unique_ptr<pqxx::connection>> idle_;
  std::size_t                                    live_connections_ = 0;
};

} // namespace payload::db::postgres
