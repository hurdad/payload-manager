#include "pg_tx.hpp"

namespace payload::db::postgres {

PgTransaction::PgTransaction(const std::shared_ptr<PgPool>& pool) {
  conn_ = pool->Acquire();
  tx_   = std::make_unique<pqxx::work>(*conn_);
}

PgTransaction::~PgTransaction() {
  if (!committed_) {
    try {
      tx_->abort();
    } catch (...) {
      // best-effort: a destructor must not throw, and the connection is dropped either way
    }
  }
}

void PgTransaction::Commit() {
  tx_->commit();
  committed_ = true;
}

void PgTransaction::Rollback() {
  tx_->abort();
  committed_ = true;
}

} // namespace payload::db::postgres
