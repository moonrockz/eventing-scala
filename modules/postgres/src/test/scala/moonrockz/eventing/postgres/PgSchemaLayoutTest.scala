package moonrockz.eventing.postgres

import kyo.Result
import kyo.test.*
import moonrockz.eventing.EventClock
import moonrockz.eventing.Timestamp

class PgSchemaLayoutTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  "PgSchemaLayout" - {
    "generates deterministic 7-statement Marten-inspired DDL for default layout" in {
      val layout = PgSchemaLayout()
      assert(layout.streamsTable == "\"public\".\"eventing_streams\"")
      assert(layout.eventsTable == "\"public\".\"eventing_events\"")
      assert(layout.eventProgressionTable == "\"public\".\"eventing_event_progression\"")
      assert(layout.snapshotsTable == "\"public\".\"eventing_snapshots\"")
      assert(layout.appendEventsFunction == "\"public\".\"eventing_append_events\"")
      assert(layout.streamsTypeIndexName == "idx_eventing_streams_type")
      assert(layout.bootstrapStatements.length == 7)
      assert(layout.createSchemaSql == "CREATE SCHEMA IF NOT EXISTS \"public\"")
      assert(layout.createEventsTableSql.contains("seq_id          BIGSERIAL PRIMARY KEY"))
      assert(layout.createEventsTableSql.contains("UNIQUE (stream_id, stream_version)"))
      assert(layout.createEventsTableSql.contains("UNIQUE (event_id)"))
      assert(
        layout.createEventsTableSql.contains(
          "payload_kind    TEXT NOT NULL CHECK (payload_kind IN ('jsonb', 'json_raw', 'binary'))"
        )
      )
      assert(layout.createAppendEventsFunctionSql.contains("PERFORM pg_current_xact_id();"))
      assert(
        layout.createAppendEventsFunctionSql.contains(
          "p_expected_version <= 9223372036854775807 - v_batch_len"
        )
      )
      assert(
        layout.createAppendEventsFunctionSql.contains("v_start_version + (v_batch_len - 1)")
      )
      assert(
        !layout.createAppendEventsFunctionSql.contains("v_start_version + v_batch_len - 1")
      )
      assert(layout.createAppendEventsFunctionSql.contains("PERFORM pg_notify("))
      assert(
        layout.dropAppendEventsFunctionSql ==
          "DROP FUNCTION IF EXISTS \"public\".\"eventing_append_events\"(TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT[], TEXT[], INTEGER[], TEXT[], JSONB[], BYTEA[], TEXT[], TEXT[], TEXT[], JSONB[], BYTEA[], TEXT)"
      )
    }

    "emits exact SQL fixtures for mixed-case identifiers, empty prefix, and 45-byte maximum prefix" in {
      val mixedLayout = PgSchemaLayout(
        schema = unwrap(PgSchemaName.parse("Banking_Core")),
        tablePrefix = unwrap(TablePrefix.parse("Ledger_V1_"))
      )
      assert(mixedLayout.createSchemaSql == "CREATE SCHEMA IF NOT EXISTS \"Banking_Core\"")
      assert(
        mixedLayout.createStreamsTypeIndexSql ==
          "CREATE INDEX IF NOT EXISTS \"idx_Ledger_V1_streams_type\"\n  ON \"Banking_Core\".\"Ledger_V1_streams\" (stream_type, stream_id)\n  WHERE stream_type IS NOT NULL"
      )
      assert(
        mixedLayout.createEventProgressionTableSql ==
          "CREATE TABLE IF NOT EXISTS \"Banking_Core\".\"Ledger_V1_event_progression\" (\n  projection_name TEXT PRIMARY KEY,\n  last_seq_id     BIGINT NOT NULL CHECK (last_seq_id >= 1),\n  updated_at      TIMESTAMPTZ NOT NULL\n)"
      )

      val emptyPrefixLayout = PgSchemaLayout(
        schema = unwrap(PgSchemaName.parse("app")),
        tablePrefix = TablePrefix.none
      )
      assert(emptyPrefixLayout.streamsTable == "\"app\".\"streams\"")
      assert(emptyPrefixLayout.eventsTable == "\"app\".\"events\"")
      assert(emptyPrefixLayout.eventProgressionTable == "\"app\".\"event_progression\"")
      assert(emptyPrefixLayout.snapshotsTable == "\"app\".\"snapshots\"")
      assert(emptyPrefixLayout.appendEventsFunction == "\"app\".\"append_events\"")
      assert(emptyPrefixLayout.streamsTypeIndexName == "idx_streams_type")
      assert(
        emptyPrefixLayout.createStreamsTableSql ==
          "CREATE TABLE IF NOT EXISTS \"app\".\"streams\" (\n  stream_id     TEXT PRIMARY KEY,\n  stream_type   TEXT NULL,\n  version       BIGINT NOT NULL CHECK (version >= 0),\n  is_archived   BOOLEAN NOT NULL DEFAULT FALSE,\n  created_at    TIMESTAMPTZ NOT NULL,\n  updated_at    TIMESTAMPTZ NOT NULL\n)"
      )

      val maxPrefixStr = "p" + ("a" * 43) + "_"
      assert(maxPrefixStr.length == 45)
      val maxPrefixLayout = PgSchemaLayout(
        schema = unwrap(PgSchemaName.parse("s" + ("b" * 62))),
        tablePrefix = unwrap(TablePrefix.parse(maxPrefixStr))
      )
      // All generated table, index, and function names fit within 63 ASCII bytes.
      assert(maxPrefixLayout.streamsTableName.length <= 63)
      assert(maxPrefixLayout.eventsTableName.length <= 63)
      assert(maxPrefixLayout.eventProgressionTableName.length == 62)
      assert(maxPrefixLayout.snapshotsTableName.length <= 63)
      assert(maxPrefixLayout.appendEventsFunctionName.length <= 63)
      assert(maxPrefixLayout.streamsTypeIndexName.length == 61)
      assert(maxPrefixLayout.bootstrapStatements.length == 7)
    }

    "derives layout cleanly from PgStoreConfig" in {
      val clock = EventClock.fixed(unwrap(Timestamp.parse(1_700_000_000_000L)))
      val cfg = PgStoreConfig(
        clock = clock,
        schema = unwrap(PgSchemaName.parse("audit")),
        tablePrefix = unwrap(TablePrefix.parse("ev_"))
      )
      val layout = PgSchemaLayout.fromConfig(cfg)
      assert(layout.eventsTable == "\"audit\".\"ev_events\"")
      assert(
        layout.bootstrapLockKey == AdvisoryLockKey.forSchemaBootstrap(cfg.schema, cfg.tablePrefix)
      )
      assert(layout.schemaCreationLockKey == AdvisoryLockKey.forSchemaCreation(cfg.schema))
    }
  }
end PgSchemaLayoutTest
