#include "internal/db/postgres/pg_schema.hpp"

#include <pqxx/pqxx>
#include <stdexcept>
#include <string>

namespace payload::db::postgres {

namespace {

// Everything below is looked up in the schema new tables are created in: the
// first existing schema on the search_path. The information_schema and
// pg_catalog lookups used to match by name alone, so a second copy of these
// tables in another schema of the same database (a staging copy, another
// tenant) answered for this one -- or made a scalar subquery return two rows
// and failed the start.

bool Exists(pqxx::work& tx, const char* sql, const pqxx::params& params) {
  return !tx.exec(sql, params).empty();
}

bool ColumnExists(pqxx::work& tx, const char* table, const char* column) {
  return Exists(tx, "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1 AND column_name=$2;",
                pqxx::params{table, column});
}

bool IndexExists(pqxx::work& tx, const char* index) {
  return Exists(tx, "SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname=$1;", pqxx::params{index});
}

// ALTER TABLE ... ADD COLUMN IF NOT EXISTS, without the lock when the column
// is there. IF NOT EXISTS is decided *after* ALTER TABLE has taken ACCESS
// EXCLUSIVE on the table, so replaying it on every start queued behind any
// open transaction on `payload` and, while it waited, blocked every other
// statement on the table -- a second instance starting could stall the live
// one for as long as its longest transaction.
void AddColumn(pqxx::work& tx, const char* table, const char* column, const char* definition) {
  if (ColumnExists(tx, table, column)) return;
  tx.exec(std::string("ALTER TABLE ") + table + " ADD COLUMN IF NOT EXISTS " + column + " " + definition + ";");
}

// CREATE INDEX IF NOT EXISTS likewise takes its SHARE lock on the table
// (which waits for, and then blocks, writers) before it looks for the index.
void CreateIndex(pqxx::work& tx, const char* index, const char* on) {
  if (IndexExists(tx, index)) return;
  tx.exec(std::string("CREATE INDEX IF NOT EXISTS ") + index + " ON " + on + ";");
}

void Bootstrap(pqxx::work& tx);

} // namespace

void BootstrapSchema(const std::string& conninfo, std::chrono::milliseconds lock_timeout) {
  pqxx::connection conn(conninfo);
  pqxx::work       tx(conn);

  // A migration that is needed still has to lock its table. It waits this
  // long for it and no longer: the start fails (and the caller retries or
  // exits) instead of sitting in the lock queue with every query on the
  // table stacked up behind it.
  tx.exec("SELECT set_config('lock_timeout', $1, true);", pqxx::params{std::to_string(lock_timeout.count()) + "ms"});
  try {
    Bootstrap(tx);
    tx.commit();
  } catch (const pqxx::sql_error& e) {
    if (e.sqlstate() == "55P03") { // lock_not_available
      throw std::runtime_error("schema bootstrap could not lock a table within " + std::to_string(lock_timeout.count()) +
                               " ms: another payload-manager instance or a long-running transaction is using the database (" + e.what() + ")");
    }
    throw;
  }
}

namespace {

void Bootstrap(pqxx::work& tx) {
  tx.exec(
      "CREATE TABLE IF NOT EXISTS payload (id UUID PRIMARY KEY, tier SMALLINT NOT NULL, state SMALLINT NOT NULL, size_bytes BIGINT NOT NULL, version "
      "BIGINT NOT NULL, expires_at_ms BIGINT, no_evict SMALLINT NOT NULL DEFAULT 0, eviction_priority SMALLINT NOT NULL DEFAULT 0, spill_target "
      "SMALLINT NOT NULL DEFAULT 0, created_at_ms BIGINT NOT NULL DEFAULT 0, "
      "min_residency_tier SMALLINT NOT NULL DEFAULT 0, require_durable SMALLINT NOT NULL DEFAULT 0);");
  // Rename persist → no_evict for databases created before the field was
  // renamed. Before no_evict is added below: in the other order the column
  // already existed by the time the rename ran, the rename failed, and a
  // database that old could not be started against at all. (Should both
  // exist, the rename is skipped and persist is left where it is.)
  if (ColumnExists(tx, "payload", "persist") && !ColumnExists(tx, "payload", "no_evict")) {
    tx.exec("ALTER TABLE payload RENAME COLUMN persist TO no_evict;");
  }
  // Migrate existing databases that predate the eviction policy columns.
  AddColumn(tx, "payload", "no_evict", "SMALLINT NOT NULL DEFAULT 0");
  AddColumn(tx, "payload", "eviction_priority", "SMALLINT NOT NULL DEFAULT 0");
  AddColumn(tx, "payload", "spill_target", "SMALLINT NOT NULL DEFAULT 0");
  AddColumn(tx, "payload", "created_at_ms", "BIGINT NOT NULL DEFAULT 0");
  // Eviction policy extension: min residency tier and durability requirement.
  AddColumn(tx, "payload", "min_residency_tier", "SMALLINT NOT NULL DEFAULT 0");
  AddColumn(tx, "payload", "require_durable", "SMALLINT NOT NULL DEFAULT 0");
  // Migrate id columns from TEXT to UUID if needed (no-op when already UUID).
  tx.exec(
      "DO $$ BEGIN "
      "  IF (SELECT data_type FROM information_schema.columns "
      "      WHERE table_schema=current_schema() AND table_name='payload' AND column_name='id') = 'text' THEN "
      "    ALTER TABLE payload ALTER COLUMN id TYPE UUID USING id::uuid; "
      "    ALTER TABLE payload_metadata ALTER COLUMN id TYPE UUID USING id::uuid; "
      "    ALTER TABLE payload_metadata_events ALTER COLUMN id TYPE UUID USING id::uuid; "
      "    ALTER TABLE payload_lineage ALTER COLUMN parent_id TYPE UUID USING parent_id::uuid; "
      "    ALTER TABLE payload_lineage ALTER COLUMN child_id  TYPE UUID USING child_id::uuid; "
      "  END IF; "
      "END $$;");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS payload_metadata (id UUID PRIMARY KEY REFERENCES payload(id) ON DELETE CASCADE, json JSONB NOT NULL, schema TEXT, "
      "updated_at_ms BIGINT NOT NULL);");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS payload_lineage (parent_id UUID NOT NULL REFERENCES payload(id) ON DELETE CASCADE, child_id UUID NOT NULL "
      "REFERENCES payload(id) ON DELETE CASCADE, operation TEXT, role TEXT, parameters TEXT, created_at_ms BIGINT NOT NULL);");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS payload_metadata_events (id UUID NOT NULL, data BYTEA, schema TEXT, source TEXT, version TEXT, ts_ms BIGINT NOT "
      "NULL);");
  tx.exec("CREATE TABLE IF NOT EXISTS payload_schema_migrations (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ DEFAULT NOW());");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS streams (stream_id BIGSERIAL PRIMARY KEY, namespace TEXT NOT NULL, name TEXT NOT NULL, created_at TIMESTAMPTZ NOT "
      "NULL DEFAULT now(), retention_max_entries BIGINT, retention_max_age_sec BIGINT, UNIQUE(namespace, name));");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS stream_entries (stream_id BIGINT NOT NULL REFERENCES streams(stream_id) ON DELETE CASCADE, \"offset\" BIGINT NOT "
      "NULL, payload_uuid "
      "UUID "
      "NOT NULL, event_time TIMESTAMPTZ, append_time TIMESTAMPTZ NOT NULL DEFAULT now(), duration_ns BIGINT, tags JSONB, PRIMARY KEY (stream_id, "
      "\"offset\"));");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS stream_consumer_offsets (stream_id BIGINT NOT NULL REFERENCES streams(stream_id) ON DELETE CASCADE, consumer_group "
      "TEXT NOT NULL, "
      "\"offset\" BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (stream_id, consumer_group));");

  // Migrate stream FK constraints to add ON DELETE CASCADE for existing databases.
  tx.exec(
      "DO $$ BEGIN "
      "  IF EXISTS (SELECT 1 FROM information_schema.table_constraints "
      "             WHERE constraint_schema=current_schema() AND constraint_name='stream_entries_stream_id_fkey' AND constraint_type='FOREIGN KEY') "
      "THEN "
      "    IF NOT EXISTS (SELECT 1 FROM information_schema.referential_constraints "
      "                   WHERE constraint_schema=current_schema() AND constraint_name='stream_entries_stream_id_fkey' AND delete_rule='CASCADE') "
      "THEN "
      "      ALTER TABLE stream_entries DROP CONSTRAINT stream_entries_stream_id_fkey; "
      "      ALTER TABLE stream_entries ADD CONSTRAINT stream_entries_stream_id_fkey "
      "        FOREIGN KEY (stream_id) REFERENCES streams(stream_id) ON DELETE CASCADE; "
      "    END IF; "
      "  END IF; "
      "END $$;");
  tx.exec(
      "DO $$ BEGIN "
      "  IF EXISTS (SELECT 1 FROM information_schema.table_constraints "
      "             WHERE constraint_schema=current_schema() AND constraint_name='stream_consumer_offsets_stream_id_fkey' AND "
      "constraint_type='FOREIGN KEY') THEN "
      "    IF NOT EXISTS (SELECT 1 FROM information_schema.referential_constraints "
      "                   WHERE constraint_schema=current_schema() AND constraint_name='stream_consumer_offsets_stream_id_fkey' AND "
      "delete_rule='CASCADE') THEN "
      "      ALTER TABLE stream_consumer_offsets DROP CONSTRAINT stream_consumer_offsets_stream_id_fkey; "
      "      ALTER TABLE stream_consumer_offsets ADD CONSTRAINT stream_consumer_offsets_stream_id_fkey "
      "        FOREIGN KEY (stream_id) REFERENCES streams(stream_id) ON DELETE CASCADE; "
      "    END IF; "
      "  END IF; "
      "END $$;");

  // The next offset each stream assigns. Offsets used to be MAX(offset)+1 over
  // the entries still stored, so once age retention removed every entry the
  // stream numbered from 0 again -- the reuse stream.proto rules out, and a
  // subscriber waiting past the old tail never saw the new entries. Existing
  // streams start after the highest offset they hold.
  tx.exec(
      "DO $$ BEGIN "
      "  IF NOT EXISTS (SELECT 1 FROM information_schema.columns "
      "                 WHERE table_schema=current_schema() AND table_name='streams' AND column_name='next_offset') THEN "
      "    ALTER TABLE streams ADD COLUMN next_offset BIGINT NOT NULL DEFAULT 0; "
      "    UPDATE streams s SET next_offset = m.n "
      "      FROM (SELECT stream_id, MAX(\"offset\") + 1 AS n FROM stream_entries GROUP BY stream_id) m "
      "      WHERE s.stream_id = m.stream_id; "
      "  END IF; "
      "END $$;");
  // Age retention deletes by append_time on every append; without this it
  // scanned the whole stream each time.
  CreateIndex(tx, "stream_entries_append_time_idx", "stream_entries (stream_id, append_time)");

  // Catalog labels: a flat JSON object of strings, matched by containment.
  AddColumn(tx, "payload", "labels", "JSONB NOT NULL DEFAULT '{}'::jsonb");
  CreateIndex(tx, "payload_labels_idx", "payload USING GIN (labels jsonb_path_ops)");

  // Secondary indexes. Before these only primary keys existed: the expiry
  // sweep scanned every payload row on each tiering tick, listing sorted the
  // whole table, and lineage lookups scanned in both directions.
  CreateIndex(tx, "payload_expires_at_idx", "payload (expires_at_ms) WHERE expires_at_ms > 0");
  CreateIndex(tx, "payload_created_idx", "payload (created_at_ms DESC, id DESC)");
  CreateIndex(tx, "payload_tier_created_idx", "payload (tier, created_at_ms DESC, id DESC)");
  CreateIndex(tx, "payload_lineage_child_idx", "payload_lineage (child_id)");
  // An edge is (parent, child). Older databases accepted duplicates: keep the
  // earliest of each before adding the key. (parent_id) is served by its prefix.
  tx.exec(
      "DO $$ BEGIN "
      "  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='payload_lineage_edge_key' AND connamespace=current_schema()::regnamespace) THEN "
      "    DELETE FROM payload_lineage a USING payload_lineage b "
      "      WHERE a.parent_id = b.parent_id AND a.child_id = b.child_id "
      "        AND (a.created_at_ms, a.ctid) > (b.created_at_ms, b.ctid); "
      "    ALTER TABLE payload_lineage ADD CONSTRAINT payload_lineage_edge_key PRIMARY KEY (parent_id, child_id); "
      "  END IF; "
      "END $$;");
  // Events had no foreign key, so a deleted payload's events were kept
  // forever. Drop the orphans, then cascade like metadata and lineage do.
  tx.exec(
      "DO $$ BEGIN "
      "  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='payload_metadata_events_id_fkey' AND connamespace=current_schema()::regnamespace) "
      "THEN "
      "    DELETE FROM payload_metadata_events e WHERE NOT EXISTS (SELECT 1 FROM payload p WHERE p.id = e.id); "
      "    ALTER TABLE payload_metadata_events ADD CONSTRAINT payload_metadata_events_id_fkey "
      "      FOREIGN KEY (id) REFERENCES payload(id) ON DELETE CASCADE; "
      "  END IF; "
      "END $$;");
  CreateIndex(tx, "payload_metadata_events_id_idx", "payload_metadata_events (id, ts_ms)");

  tx.exec("SELECT id,tier,state,size_bytes,version FROM payload LIMIT 1;");
  tx.exec("SELECT id,json,schema,updated_at_ms FROM payload_metadata LIMIT 1;");
  tx.exec("SELECT id,data,schema,source,version,ts_ms FROM payload_metadata_events LIMIT 1;");
  tx.exec("SELECT parent_id,child_id,operation,role,parameters,created_at_ms FROM payload_lineage LIMIT 1;");
  tx.exec("SELECT version FROM payload_schema_migrations LIMIT 1;");
}

} // namespace

} // namespace payload::db::postgres
