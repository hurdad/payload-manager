#pragma once

// Postgres schema bootstrap.
//
// One definition of the schema, shared by the service and by the tests that
// run against a real database. It lived inline in factory::Build, the
// repository-parity test carried its own hand-written copy, and a set of
// numbered .sql files sat under internal/db/migrations that nothing loaded —
// three descriptions of the same tables, free to drift. The .sql files are
// gone; this is the only one left.
//
// They did. The test's copy never gained min_residency_tier or
// require_durable, typed ids as TEXT where the service uses UUID, and left
// `offset` unquoted, which is a syntax error in Postgres. Because every
// statement shares one transaction, that error rolled the whole schema back
// and surfaced much later as `relation "payload" does not exist`. None of it
// was caught, because nothing ran the suite against Postgres until CI did.
//
// Idempotent: every statement is CREATE ... IF NOT EXISTS, ADD COLUMN IF NOT
// EXISTS, or a guarded DO block, so it is safe on a fresh database and on one
// created by an older build.
//
// Quiet on a database that is already current: a column or index that exists
// is found by a catalog query, and the ALTER TABLE / CREATE INDEX that would
// have locked its table is not issued at all. Against a current schema the
// bootstrap takes nothing stronger than ACCESS SHARE on any table, so it does
// not queue behind, or in front of, a live instance's transactions.

#include <chrono>
#include <string>

namespace payload::db::postgres {

// How long the bootstrap waits for a table lock before giving up.
inline constexpr std::chrono::milliseconds kBootstrapLockTimeout{5000};

// Create or upgrade the schema at `conninfo`, then verify the expected
// columns are readable. Tables are created in, and looked up in, the
// connection's current schema. Throws pqxx exceptions on failure, and a
// std::runtime_error saying so when a table lock a migration needs is not
// granted within `lock_timeout`.
void BootstrapSchema(const std::string& conninfo, std::chrono::milliseconds lock_timeout = kBootstrapLockTimeout);

} // namespace payload::db::postgres
