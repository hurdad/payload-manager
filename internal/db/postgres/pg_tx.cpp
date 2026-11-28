#include "pg_tx.hpp"

#include <stdexcept>

namespace payload::db::postgres {

PgTransaction::PgTransaction(const std::shared_ptr<PgPool>& pool) {
  // Starting the transaction is the first thing a pooled connection does, so
  // it is where a connection the server dropped while it sat idle shows up
  // dead. Nothing has run yet, so trying again is safe. The first failure
  // throws the rest of the idle list away too, since a restart kills them
  // all; the retry then opens a fresh connection.
  for (int attempt = 0;; ++attempt) {
    conn_ = pool->Acquire();
    try {
      tx_ = std::make_unique<pqxx::work>(*conn_);
      return;
    } catch (const pqxx::broken_connection&) {
      pool->ReportError("broken_connection");
      conn_.reset(); // closed, so Release drops it
      if (attempt >= 1) throw;
      pool->DiscardIdle();
    }
  }
}

PgTransaction::~PgTransaction() {
  if (!committed_ && tx_) {
    try {
      tx_->abort();
    } catch (...) {
      // best-effort: a destructor must not throw, and the connection is dropped either way
    }
  }
}

pqxx::work& PgTransaction::Work() {
  if (!tx_) {
    throw std::logic_error("postgres transaction used after commit or rollback");
  }
  return *tx_;
}

void PgTransaction::Commit() {
  Work().commit();
  committed_ = true;
  Finish();
}

void PgTransaction::Rollback() {
  Work().abort();
  committed_ = true;
  Finish();
}

void PgTransaction::Finish() {
  // Hand the connection back now, not when the object is destroyed. Callers
  // routinely commit one transaction and begin the next while the first is
  // still in scope (ExecuteSpill's two phases, ExpireStale's listing and the
  // deletes it drives), and holding both connections let N/2 of them
  // exhaust a pool of N and wait on each other forever.
  tx_.reset();
  conn_.reset();
}

} // namespace payload::db::postgres
