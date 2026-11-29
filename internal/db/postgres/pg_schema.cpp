#include "internal/db/postgres/pg_schema.hpp"

#include <pqxx/pqxx>

namespace payload::db::postgres {

void BootstrapSchema(const std::string& conninfo) {
  pqxx::connection conn(conninfo);
  pqxx::work       tx(conn);

  tx.exec(
      "CREATE TABLE IF NOT EXISTS payload (id UUID PRIMARY KEY, tier SMALLINT NOT NULL, state SMALLINT NOT NULL, size_bytes BIGINT NOT NULL, version "
      "BIGINT NOT NULL, expires_at_ms BIGINT, no_evict SMALLINT NOT NULL DEFAULT 0, eviction_priority SMALLINT NOT NULL DEFAULT 0, spill_target "
      "SMALLINT NOT NULL DEFAULT 0, created_at_ms BIGINT NOT NULL DEFAULT 0, "
      "min_residency_tier SMALLINT NOT NULL DEFAULT 0, require_durable SMALLINT NOT NULL DEFAULT 0);");
  // Migrate existing databases that predate the eviction policy columns.
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS no_evict SMALLINT NOT NULL DEFAULT 0;");
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS eviction_priority SMALLINT NOT NULL DEFAULT 0;");
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS spill_target SMALLINT NOT NULL DEFAULT 0;");
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS created_at_ms BIGINT NOT NULL DEFAULT 0;");
  // Eviction policy extension: min residency tier and durability requirement.
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS min_residency_tier SMALLINT NOT NULL DEFAULT 0;");
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS require_durable SMALLINT NOT NULL DEFAULT 0;");
  // Rename persist → no_evict for databases created before the field was renamed.
  tx.exec(
      "DO $$ BEGIN "
      "  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='payload' AND column_name='persist') THEN "
      "    ALTER TABLE payload RENAME COLUMN persist TO no_evict; "
      "  END IF; "
      "END $$;");
  // Migrate id columns from TEXT to UUID if needed (no-op when already UUID).
  tx.exec(
      "DO $$ BEGIN "
      "  IF (SELECT data_type FROM information_schema.columns WHERE table_name='payload' AND column_name='id') = 'text' THEN "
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
      "             WHERE constraint_name='stream_entries_stream_id_fkey' AND constraint_type='FOREIGN KEY') THEN "
      "    IF NOT EXISTS (SELECT 1 FROM information_schema.referential_constraints "
      "                   WHERE constraint_name='stream_entries_stream_id_fkey' AND delete_rule='CASCADE') THEN "
      "      ALTER TABLE stream_entries DROP CONSTRAINT stream_entries_stream_id_fkey; "
      "      ALTER TABLE stream_entries ADD CONSTRAINT stream_entries_stream_id_fkey "
      "        FOREIGN KEY (stream_id) REFERENCES streams(stream_id) ON DELETE CASCADE; "
      "    END IF; "
      "  END IF; "
      "END $$;");
  tx.exec(
      "DO $$ BEGIN "
      "  IF EXISTS (SELECT 1 FROM information_schema.table_constraints "
      "             WHERE constraint_name='stream_consumer_offsets_stream_id_fkey' AND constraint_type='FOREIGN KEY') THEN "
      "    IF NOT EXISTS (SELECT 1 FROM information_schema.referential_constraints "
      "                   WHERE constraint_name='stream_consumer_offsets_stream_id_fkey' AND delete_rule='CASCADE') THEN "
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
      "  IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='streams' AND column_name='next_offset') THEN "
      "    ALTER TABLE streams ADD COLUMN next_offset BIGINT NOT NULL DEFAULT 0; "
      "    UPDATE streams s SET next_offset = m.n "
      "      FROM (SELECT stream_id, MAX(\"offset\") + 1 AS n FROM stream_entries GROUP BY stream_id) m "
      "      WHERE s.stream_id = m.stream_id; "
      "  END IF; "
      "END $$;");
  // Age retention deletes by append_time on every append; without this it
  // scanned the whole stream each time.
  tx.exec("CREATE INDEX IF NOT EXISTS stream_entries_append_time_idx ON stream_entries (stream_id, append_time);");

  // Catalog labels: a flat JSON object of strings, matched by containment.
  tx.exec("ALTER TABLE payload ADD COLUMN IF NOT EXISTS labels JSONB NOT NULL DEFAULT '{}'::jsonb;");
  tx.exec("CREATE INDEX IF NOT EXISTS payload_labels_idx ON payload USING GIN (labels jsonb_path_ops);");

  // Secondary indexes. Before these only primary keys existed: the expiry
  // sweep scanned every payload row on each tiering tick, listing sorted the
  // whole table, and lineage lookups scanned in both directions.
  tx.exec("CREATE INDEX IF NOT EXISTS payload_expires_at_idx ON payload (expires_at_ms) WHERE expires_at_ms > 0;");
  tx.exec("CREATE INDEX IF NOT EXISTS payload_created_idx ON payload (created_at_ms DESC, id DESC);");
  tx.exec("CREATE INDEX IF NOT EXISTS payload_tier_created_idx ON payload (tier, created_at_ms DESC, id DESC);");
  tx.exec("CREATE INDEX IF NOT EXISTS payload_lineage_child_idx ON payload_lineage (child_id);");
  // An edge is (parent, child). Older databases accepted duplicates: keep the
  // earliest of each before adding the key. (parent_id) is served by its prefix.
  tx.exec(
      "DO $$ BEGIN "
      "  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='payload_lineage_edge_key') THEN "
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
      "  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='payload_metadata_events_id_fkey') THEN "
      "    DELETE FROM payload_metadata_events e WHERE NOT EXISTS (SELECT 1 FROM payload p WHERE p.id = e.id); "
      "    ALTER TABLE payload_metadata_events ADD CONSTRAINT payload_metadata_events_id_fkey "
      "      FOREIGN KEY (id) REFERENCES payload(id) ON DELETE CASCADE; "
      "  END IF; "
      "END $$;");
  tx.exec("CREATE INDEX IF NOT EXISTS payload_metadata_events_id_idx ON payload_metadata_events (id, ts_ms);");

  tx.exec("SELECT id,tier,state,size_bytes,version FROM payload LIMIT 1;");
  tx.exec("SELECT id,json,schema,updated_at_ms FROM payload_metadata LIMIT 1;");
  tx.exec("SELECT id,data,schema,source,version,ts_ms FROM payload_metadata_events LIMIT 1;");
  tx.exec("SELECT parent_id,child_id,operation,role,parameters,created_at_ms FROM payload_lineage LIMIT 1;");
  tx.exec("SELECT version FROM payload_schema_migrations LIMIT 1;");
  tx.commit();
}

} // namespace payload::db::postgres
