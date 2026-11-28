#include "pg_pool.hpp"

#include <string>

#include "internal/util/errors.hpp"

namespace payload::db::postgres {

PgPool::PgPool(std::string conninfo, std::size_t max_connections, std::chrono::milliseconds acquire_timeout)
    : conninfo_(std::move(conninfo)),
      max_connections_(max_connections == 0 ? kDefaultMaxConnections : max_connections),
      acquire_timeout_(acquire_timeout.count() <= 0 ? kDefaultAcquireTimeout : acquire_timeout) {
}

namespace {
double SecondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}
} // namespace

void PgPool::SetEvents(Events events) {
  std::lock_guard lock(mutex_);
  events_ = std::move(events);
  PublishStatsLocked();
}

void PgPool::ReportError(std::string_view kind) const {
  if (events_.on_error) events_.on_error(kind);
}

void PgPool::PublishStatsLocked() const {
  if (events_.on_stats) events_.on_stats(idle_.size(), live_connections_ - idle_.size());
}

std::shared_ptr<pqxx::connection> PgPool::Acquire() {
  const auto       started  = std::chrono::steady_clock::now();
  const auto       deadline = started + acquire_timeout_;
  std::unique_lock lock(mutex_);
  for (;;) {
    while (!idle_.empty()) {
      auto conn = std::move(idle_.back());
      idle_.pop_back();
      if (conn->is_open()) {
        PublishStatsLocked();
        lock.unlock();
        if (events_.on_wait) events_.on_wait(SecondsSince(started));
        return Wrap(conn.release());
      }
      // Closed while idle (the server went away, or this was discarded by a
      // transaction that found its own connection dead). Free the slot.
      --live_connections_;
    }

    if (live_connections_ < max_connections_) {
      ++live_connections_;
      PublishStatsLocked();
      lock.unlock();

      try {
        auto conn = std::make_unique<pqxx::connection>(conninfo_);
        PrepareStatements(*conn);
        if (events_.on_wait) events_.on_wait(SecondsSince(started));
        return Wrap(conn.release());
      } catch (...) {
        std::lock_guard rollback_lock(mutex_);
        --live_connections_;
        PublishStatsLocked();
        cv_.notify_one();
        throw;
      }
    }

    // Bounded. Every caller waiting here may be holding a payload lock, and a
    // wait with no end turned a saturated pool into a process-wide hang.
    if (!cv_.wait_until(lock, deadline, [this] { return !idle_.empty() || live_connections_ < max_connections_; })) {
      ReportError("pool_timeout");
      throw payload::util::Unavailable("database: all " + std::to_string(max_connections_) + " pooled connections stayed in use for " +
                                       std::to_string(acquire_timeout_.count()) + " ms; retry, or raise database.postgres.max_connections");
    }
  }
}

void PgPool::DiscardIdle() {
  std::vector<std::unique_ptr<pqxx::connection>> dropped;
  {
    std::lock_guard lock(mutex_);
    live_connections_ -= idle_.size();
    dropped.swap(idle_);
    PublishStatsLocked();
  }
  cv_.notify_all();
  // Closed outside the lock: closing a dead socket can block briefly.
}

PgPool::Stats PgPool::GetStats() const {
  std::lock_guard lock(mutex_);
  return Stats{.idle = idle_.size(), .in_use = live_connections_ - idle_.size(), .max = max_connections_};
}

void PgPool::PrepareStatements(pqxx::connection& conn) {
  conn.prepare("get_payload",
               "SELECT id, tier, state, size_bytes, version, expires_at_ms, no_evict, eviction_priority, spill_target, created_at_ms, "
               "min_residency_tier, require_durable, labels::text "
               "FROM payload WHERE id=$1");

  // NULLIF on expires_at_ms is deliberate: the column is nullable and 0 on the
  // record means "never expires", which is stored as NULL.
  //
  // created_at_ms is NOT NULL, so the same treatment made the statement
  // unsatisfiable for any record carrying 0 — the insert simply failed with a
  // not-null violation. Pass it through.
  conn.prepare("insert_payload",
               "INSERT INTO payload(id,tier,state,size_bytes,version,expires_at_ms,no_evict,eviction_priority,spill_target,created_at_ms,"
               "min_residency_tier,require_durable,labels) "
               "VALUES($1,$2,$3,$4,$5,NULLIF($6::bigint,0),$7,$8,$9,$10,$11,$12,$13::jsonb)");

  conn.prepare("update_payload",
               "UPDATE payload SET tier=$2,state=$3,size_bytes=$4,version=$5,expires_at_ms=NULLIF($6::bigint,0),"
               "no_evict=$7,eviction_priority=$8,spill_target=$9,min_residency_tier=$10,require_durable=$11 WHERE id=$1");

  conn.prepare("delete_payload", "DELETE FROM payload WHERE id=$1");
}

std::shared_ptr<pqxx::connection> PgPool::Wrap(pqxx::connection* conn) {
  std::weak_ptr<PgPool> weak_self = shared_from_this();
  return std::shared_ptr<pqxx::connection>(conn, [weak_self](pqxx::connection* released_conn) {
    if (auto self = weak_self.lock()) {
      self->Release(released_conn);
      return;
    }
    delete released_conn;
  });
}

void PgPool::Release(pqxx::connection* conn) {
  std::unique_ptr<pqxx::connection> owned(conn);
  {
    std::lock_guard lock(mutex_);
    if (owned->is_open()) {
      idle_.push_back(std::move(owned));
    } else {
      // Broken mid-transaction. Reusing it would fail every later request
      // that drew it, which is how one Postgres restart used to need a
      // payload-manager restart to clear.
      --live_connections_;
    }
    PublishStatsLocked();
  }
  cv_.notify_one();
}

} // namespace payload::db::postgres
