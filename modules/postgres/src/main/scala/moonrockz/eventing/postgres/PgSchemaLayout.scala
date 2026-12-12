package moonrockz.eventing.postgres

import kyo.Chunk

/** Pure deterministic Marten-inspired PostgreSQL schema layout and idempotent DDL generator derived
  * from a validated `PgSchemaName` and `TablePrefix`.
  */
final case class PgSchemaLayout(
    schema: PgSchemaName = PgSchemaName.publicSchema,
    tablePrefix: TablePrefix = TablePrefix.defaultPrefix
) derives CanEqual:

  private def qualify(baseName: String): String =
    schema.quoted + ".\"" + tablePrefix.asString + baseName + "\""

  /** Returns the unquoted `streams` table name (`<prefix>streams`). */
  def streamsTableName: String = tablePrefix.asString + "streams"

  /** Returns the unquoted `events` table name (`<prefix>events`). */
  def eventsTableName: String = tablePrefix.asString + "events"

  /** Returns the unquoted `event_progression` table name (`<prefix>event_progression`). */
  def eventProgressionTableName: String = tablePrefix.asString + "event_progression"

  /** Returns the unquoted `snapshots` table name (`<prefix>snapshots`). */
  def snapshotsTableName: String = tablePrefix.asString + "snapshots"

  /** Returns the unquoted `append_events` routine name (`<prefix>append_events`). */
  def appendEventsFunctionName: String = tablePrefix.asString + "append_events"

  /** Returns the unquoted partial index name on `streams(stream_type, stream_id)`. */
  def streamsTypeIndexName: String = "idx_" + tablePrefix.asString + "streams_type"

  /** Returns the schema-qualified, double-quoted `streams` table identifier. */
  def streamsTable: String = qualify("streams")

  /** Returns the schema-qualified, double-quoted `events` table identifier. */
  def eventsTable: String = qualify("events")

  /** Returns the schema-qualified, double-quoted `event_progression` table identifier. */
  def eventProgressionTable: String = qualify("event_progression")

  /** Returns the schema-qualified, double-quoted `snapshots` table identifier. */
  def snapshotsTable: String = qualify("snapshots")

  /** Returns the schema-qualified, double-quoted `append_events` function identifier. */
  def appendEventsFunction: String = qualify("append_events")

  /** Returns the deterministic `AdvisoryLockKey` used to guard schema-level creation. */
  def schemaCreationLockKey: AdvisoryLockKey =
    AdvisoryLockKey.forSchemaCreation(schema)

  /** Returns the deterministic `AdvisoryLockKey` used to guard idempotent layout bootstrap. */
  def bootstrapLockKey: AdvisoryLockKey =
    AdvisoryLockKey.forSchemaBootstrap(schema, tablePrefix)

  /** Generates the idempotent `CREATE SCHEMA IF NOT EXISTS` DDL statement. */
  def createSchemaSql: String =
    "CREATE SCHEMA IF NOT EXISTS " + schema.quoted

  /** Generates the idempotent `CREATE TABLE IF NOT EXISTS` DDL statement for `streams`. */
  def createStreamsTableSql: String =
    val table = streamsTable
    "CREATE TABLE IF NOT EXISTS " + table + " (\n" +
      "  stream_id     TEXT PRIMARY KEY,\n" +
      "  stream_type   TEXT NULL,\n" +
      "  version       BIGINT NOT NULL CHECK (version >= 0),\n" +
      "  is_archived   BOOLEAN NOT NULL DEFAULT FALSE,\n" +
      "  created_at    TIMESTAMPTZ NOT NULL,\n" +
      "  updated_at    TIMESTAMPTZ NOT NULL\n" +
      ")"

  /** Generates the idempotent `CREATE TABLE IF NOT EXISTS` DDL statement for `events`, including
    * `BIGSERIAL` primary key, stream foreign key, uniqueness constraints, and the 3-way mutually
    * exclusive `payload_kind` (`'jsonb'`, `'json_raw'`, `'binary'`) CHECK constraint.
    */
  def createEventsTableSql: String =
    val eventsTbl = eventsTable
    val streamsTbl = streamsTable
    val p = tablePrefix.asString
    "CREATE TABLE IF NOT EXISTS " + eventsTbl + " (\n" +
      "  seq_id          BIGSERIAL PRIMARY KEY,\n" +
      "  event_id        TEXT NOT NULL,\n" +
      "  stream_id       TEXT NOT NULL REFERENCES " + streamsTbl + "(stream_id),\n" +
      "  stream_version  BIGINT NOT NULL CHECK (stream_version >= 1),\n" +
      "  event_type      TEXT NOT NULL,\n" +
      "  schema_version  INTEGER NOT NULL CHECK (schema_version >= 1),\n" +
      "  payload_kind    TEXT NOT NULL CHECK (payload_kind IN ('jsonb', 'json_raw', 'binary')),\n" +
      "  data            JSONB NULL,\n" +
      "  data_binary     BYTEA NULL,\n" +
      "  content_type    TEXT NULL,\n" +
      "  correlation_id  TEXT NULL,\n" +
      "  causation_id    TEXT NULL,\n" +
      "  metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,\n" +
      "  metadata_raw    BYTEA NULL,\n" +
      "  timestamp       TIMESTAMPTZ NOT NULL,\n" +
      "  CONSTRAINT \"uq_" + p + "events_stream_version\" UNIQUE (stream_id, stream_version),\n" +
      "  CONSTRAINT \"uq_" + p + "events_event_id\" UNIQUE (event_id),\n" +
      "  CONSTRAINT \"ck_" + p + "events_payload\" CHECK (\n" +
      "    (payload_kind = 'jsonb'    AND data IS NOT NULL AND data_binary IS NULL AND content_type IS NULL) OR\n" +
      "    (payload_kind = 'json_raw' AND data IS NULL AND data_binary IS NOT NULL AND content_type IS NULL) OR\n" +
      "    (payload_kind = 'binary'   AND data IS NULL AND data_binary IS NOT NULL AND content_type IS NOT NULL)\n" +
      "  )\n" +
      ")"

  /** Generates the idempotent partial index DDL statement on `streams (stream_type, stream_id)`. */
  def createStreamsTypeIndexSql: String =
    val indexName = "\"" + streamsTypeIndexName + "\""
    val streamsTbl = streamsTable
    "CREATE INDEX IF NOT EXISTS " + indexName + "\n" +
      "  ON " + streamsTbl + " (stream_type, stream_id)\n" +
      "  WHERE stream_type IS NOT NULL"

  /** Generates the idempotent `CREATE TABLE IF NOT EXISTS` DDL statement for `event_progression`.
    */
  def createEventProgressionTableSql: String =
    val table = eventProgressionTable
    "CREATE TABLE IF NOT EXISTS " + table + " (\n" +
      "  projection_name TEXT PRIMARY KEY,\n" +
      "  last_seq_id     BIGINT NOT NULL CHECK (last_seq_id >= 1),\n" +
      "  updated_at      TIMESTAMPTZ NOT NULL\n" +
      ")"

  /** Generates the idempotent `CREATE TABLE IF NOT EXISTS` DDL statement for `snapshots`, including
    * the 3-way mutually exclusive `payload_kind` (`'jsonb'`, `'json_raw'`, `'binary'`) CHECK
    * constraint.
    */
  def createSnapshotsTableSql: String =
    val table = snapshotsTable
    val p = tablePrefix.asString
    "CREATE TABLE IF NOT EXISTS " + table + " (\n" +
      "  stream_id       TEXT PRIMARY KEY,\n" +
      "  stream_version  BIGINT NOT NULL CHECK (stream_version >= 1),\n" +
      "  schema_version  INTEGER NOT NULL CHECK (schema_version >= 1),\n" +
      "  payload_kind    TEXT NOT NULL CHECK (payload_kind IN ('jsonb', 'json_raw', 'binary')),\n" +
      "  data            JSONB NULL,\n" +
      "  data_binary     BYTEA NULL,\n" +
      "  content_type    TEXT NULL,\n" +
      "  recorded_at     TIMESTAMPTZ NOT NULL,\n" +
      "  CONSTRAINT \"ck_" + p + "snapshots_payload\" CHECK (\n" +
      "    (payload_kind = 'jsonb'    AND data IS NOT NULL AND data_binary IS NULL AND content_type IS NULL) OR\n" +
      "    (payload_kind = 'json_raw' AND data IS NULL AND data_binary IS NOT NULL AND content_type IS NULL) OR\n" +
      "    (payload_kind = 'binary'   AND data IS NULL AND data_binary IS NOT NULL AND content_type IS NOT NULL)\n" +
      "  )\n" +
      ")"

  /** Generates the idempotent `CREATE OR REPLACE FUNCTION` PL/pgSQL routine for atomic event
    * appends, `ExpectedVersion` checks (with overflow-safe `BIGINT` bounds), idempotent retry
    * resolution, duplicate `EventId` detection, `pg_current_xact_id()` assignment before
    * `BIGSERIAL` allocation, `RETURNING seq_id, stream_version`, and optional transactional
    * `pg_notify`.
    */
  def createAppendEventsFunctionSql: String =
    val fnName = appendEventsFunction
    val streams = streamsTable
    val events = eventsTable
    "CREATE OR REPLACE FUNCTION " + fnName + "(\n" +
      "  p_stream_id TEXT,\n" +
      "  p_stream_type TEXT,\n" +
      "  p_expected_kind TEXT,\n" +
      "  p_expected_version BIGINT,\n" +
      "  p_recorded_at_ms BIGINT,\n" +
      "  p_event_ids TEXT[],\n" +
      "  p_event_types TEXT[],\n" +
      "  p_schema_versions INTEGER[],\n" +
      "  p_payload_kinds TEXT[],\n" +
      "  p_data_jsons JSONB[],\n" +
      "  p_data_binaries BYTEA[],\n" +
      "  p_content_types TEXT[],\n" +
      "  p_correlation_ids TEXT[],\n" +
      "  p_causation_ids TEXT[],\n" +
      "  p_metadatas JSONB[],\n" +
      "  p_metadata_raws BYTEA[],\n" +
      "  p_notify_channel TEXT\n" +
      ")\n" +
      "RETURNS TABLE (\n" +
      "  status TEXT,\n" +
      "  actual_version BIGINT,\n" +
      "  colliding_event_id TEXT,\n" +
      "  out_seq_id BIGINT,\n" +
      "  out_stream_version BIGINT,\n" +
      "  out_recorded_at_ms BIGINT,\n" +
      "  out_stream_type TEXT\n" +
      ")\n" +
      "LANGUAGE plpgsql\n" +
      "AS $eventing_append$\n" +
      "DECLARE\n" +
      "  v_batch_len INTEGER := COALESCE(array_length(p_event_ids, 1), 0);\n" +
      "  v_version BIGINT;\n" +
      "  v_is_archived BOOLEAN;\n" +
      "  v_stream_type TEXT;\n" +
      "  v_stream_exists BOOLEAN := FALSE;\n" +
      "  v_recorded_at TIMESTAMPTZ := to_timestamp((p_recorded_at_ms / 1000)::double precision) + ((p_recorded_at_ms % 1000) * INTERVAL '1 millisecond');\n" +
      "  v_attempts INTEGER := 0;\n" +
      "  v_expected_matches BOOLEAN := FALSE;\n" +
      "  v_start_version BIGINT;\n" +
      "  v_existing_ids TEXT[];\n" +
      "  v_colliding_id TEXT;\n" +
      "  v_last_seq_id BIGINT;\n" +
      "  v_effective_stream_type TEXT;\n" +
      "BEGIN\n" +
      "  SELECT s.version, s.is_archived, s.stream_type\n" +
      "    INTO v_version, v_is_archived, v_stream_type\n" +
      "    FROM " + streams + " s\n" +
      "   WHERE s.stream_id = p_stream_id\n" +
      "     FOR UPDATE;\n" +
      "\n" +
      "  IF FOUND THEN\n" +
      "    v_stream_exists := TRUE;\n" +
      "  ELSIF v_batch_len > 0 AND p_expected_kind IN ('any', 'no_stream') THEN\n" +
      "    LOOP\n" +
      "      v_attempts := v_attempts + 1;\n" +
      "      INSERT INTO " + streams + " (\n" +
      "        stream_id, stream_type, version, is_archived, created_at, updated_at\n" +
      "      )\n" +
      "      VALUES (\n" +
      "        p_stream_id, p_stream_type, 0, FALSE, v_recorded_at, v_recorded_at\n" +
      "      )\n" +
      "      ON CONFLICT (stream_id) DO NOTHING;\n" +
      "\n" +
      "      SELECT s.version, s.is_archived, s.stream_type\n" +
      "        INTO v_version, v_is_archived, v_stream_type\n" +
      "        FROM " + streams + " s\n" +
      "       WHERE s.stream_id = p_stream_id\n" +
      "         FOR UPDATE;\n" +
      "\n" +
      "      IF FOUND THEN\n" +
      "        v_stream_exists := (v_version > 0);\n" +
      "        EXIT;\n" +
      "      END IF;\n" +
      "\n" +
      "      IF v_attempts >= 8 THEN\n" +
      "        RAISE EXCEPTION 'eventing: failed to lock stream row %', p_stream_id;\n" +
      "      END IF;\n" +
      "    END LOOP;\n" +
      "  END IF;\n" +
      "\n" +
      "  IF v_stream_exists AND v_is_archived THEN\n" +
      "    RETURN QUERY SELECT 'archived'::TEXT, v_version, NULL::TEXT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, v_stream_type;\n" +
      "    RETURN;\n" +
      "  END IF;\n" +
      "\n" +
      "  IF p_expected_kind = 'any' THEN\n" +
      "    v_expected_matches := TRUE;\n" +
      "  ELSIF p_expected_kind = 'no_stream' THEN\n" +
      "    v_expected_matches := NOT v_stream_exists;\n" +
      "  ELSIF p_expected_kind = 'stream_exists' THEN\n" +
      "    v_expected_matches := v_stream_exists;\n" +
      "  ELSIF p_expected_kind = 'exact' THEN\n" +
      "    v_expected_matches := v_stream_exists AND v_version = p_expected_version;\n" +
      "  ELSE\n" +
      "    RAISE EXCEPTION 'eventing: unknown expected_kind %', p_expected_kind;\n" +
      "  END IF;\n" +
      "\n" +
      "  IF NOT v_expected_matches THEN\n" +
      "    IF v_stream_exists AND v_batch_len > 0 AND p_expected_kind IN ('no_stream', 'exact') THEN\n" +
      "      IF p_expected_kind = 'no_stream' OR p_expected_version <= 9223372036854775807 - v_batch_len THEN\n" +
      "        v_start_version := CASE\n" +
      "          WHEN p_expected_kind = 'no_stream' THEN 1\n" +
      "          ELSE p_expected_version + 1\n" +
      "        END;\n" +
      "\n" +
      "        SELECT array_agg(e.event_id ORDER BY e.stream_version)\n" +
      "          INTO v_existing_ids\n" +
      "          FROM " + events + " e\n" +
      "         WHERE e.stream_id = p_stream_id\n" +
      "           AND e.stream_version BETWEEN v_start_version AND v_start_version + (v_batch_len - 1);\n" +
      "\n" +
      "        IF v_existing_ids IS NOT NULL AND v_existing_ids = p_event_ids THEN\n" +
      "          IF p_stream_type IS NOT NULL AND (v_stream_type IS NULL OR v_stream_type <> p_stream_type) THEN\n" +
      "            RETURN QUERY SELECT 'invalid_stream_type'::TEXT, v_version, NULL::TEXT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, v_stream_type;\n" +
      "            RETURN;\n" +
      "          END IF;\n" +
      "          RETURN QUERY\n" +
      "          SELECT\n" +
      "            'idempotent'::TEXT,\n" +
      "            v_version,\n" +
      "            NULL::TEXT,\n" +
      "            e.seq_id,\n" +
      "            e.stream_version,\n" +
      "            CAST(ROUND(EXTRACT(EPOCH FROM e.timestamp) * 1000) AS BIGINT),\n" +
      "            v_stream_type\n" +
      "          FROM " + events + " e\n" +
      "          WHERE e.stream_id = p_stream_id\n" +
      "            AND e.stream_version BETWEEN v_start_version AND v_start_version + (v_batch_len - 1)\n" +
      "          ORDER BY e.stream_version;\n" +
      "          RETURN;\n" +
      "        END IF;\n" +
      "      END IF;\n" +
      "    END IF;\n" +
      "\n" +
      "    IF NOT v_stream_exists AND v_version = 0 THEN\n" +
      "      DELETE FROM " + streams + "\n" +
      "       WHERE stream_id = p_stream_id AND version = 0;\n" +
      "    END IF;\n" +
      "\n" +
      "    RETURN QUERY SELECT 'conflict'::TEXT, CASE WHEN v_stream_exists THEN v_version ELSE NULL::BIGINT END, NULL::TEXT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, CASE WHEN v_stream_exists THEN v_stream_type ELSE NULL::TEXT END;\n" +
      "    RETURN;\n" +
      "  END IF;\n" +
      "\n" +
      "  IF v_stream_exists AND p_stream_type IS NOT NULL AND (v_stream_type IS NULL OR v_stream_type <> p_stream_type) THEN\n" +
      "    RETURN QUERY SELECT 'invalid_stream_type'::TEXT, v_version, NULL::TEXT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, v_stream_type;\n" +
      "    RETURN;\n" +
      "  END IF;\n" +
      "\n" +
      "  IF v_batch_len = 0 THEN\n" +
      "    IF v_stream_exists THEN\n" +
      "      SELECT e.seq_id\n" +
      "        INTO v_last_seq_id\n" +
      "        FROM " + events + " e\n" +
      "       WHERE e.stream_id = p_stream_id\n" +
      "         AND e.stream_version = v_version;\n" +
      "    END IF;\n" +
      "    RETURN QUERY SELECT 'ok'::TEXT, CASE WHEN v_stream_exists THEN v_version ELSE NULL::BIGINT END, NULL::TEXT, v_last_seq_id, NULL::BIGINT, NULL::BIGINT, CASE WHEN v_stream_exists THEN v_stream_type ELSE NULL::TEXT END;\n" +
      "    RETURN;\n" +
      "  END IF;\n" +
      "\n" +
      "  SELECT e.event_id\n" +
      "    INTO v_colliding_id\n" +
      "    FROM " + events + " e\n" +
      "   WHERE e.event_id = ANY(p_event_ids)\n" +
      "   ORDER BY e.seq_id\n" +
      "   LIMIT 1;\n" +
      "\n" +
      "  IF FOUND THEN\n" +
      "    IF NOT v_stream_exists AND v_version = 0 THEN\n" +
      "      DELETE FROM " + streams + "\n" +
      "       WHERE stream_id = p_stream_id AND version = 0;\n" +
      "    END IF;\n" +
      "    RETURN QUERY SELECT 'duplicate_event_id'::TEXT, CASE WHEN v_stream_exists THEN v_version ELSE NULL::BIGINT END, v_colliding_id, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, CASE WHEN v_stream_exists THEN v_stream_type ELSE NULL::TEXT END;\n" +
      "    RETURN;\n" +
      "  END IF;\n" +
      "\n" +
      "  PERFORM pg_current_xact_id();\n" +
      "\n" +
      "  v_start_version := COALESCE(v_version, 0);\n" +
      "  v_effective_stream_type := CASE WHEN v_stream_exists THEN v_stream_type ELSE p_stream_type END;\n" +
      "\n" +
      "  UPDATE " + streams + "\n" +
      "     SET version = v_start_version + v_batch_len,\n" +
      "         stream_type = v_effective_stream_type,\n" +
      "         updated_at = v_recorded_at\n" +
      "   WHERE stream_id = p_stream_id;\n" +
      "\n" +
      "  RETURN QUERY\n" +
      "  WITH inserted AS (\n" +
      "    INSERT INTO " + events + " (\n" +
      "      event_id,\n" +
      "      stream_id,\n" +
      "      stream_version,\n" +
      "      event_type,\n" +
      "      schema_version,\n" +
      "      payload_kind,\n" +
      "      data,\n" +
      "      data_binary,\n" +
      "      content_type,\n" +
      "      correlation_id,\n" +
      "      causation_id,\n" +
      "      metadata,\n" +
      "      metadata_raw,\n" +
      "      timestamp\n" +
      "    )\n" +
      "    SELECT\n" +
      "      u.event_id,\n" +
      "      p_stream_id,\n" +
      "      v_start_version + u.ord,\n" +
      "      u.event_type,\n" +
      "      u.schema_version,\n" +
      "      u.payload_kind,\n" +
      "      u.data_json,\n" +
      "      u.data_binary,\n" +
      "      u.content_type,\n" +
      "      u.correlation_id,\n" +
      "      u.causation_id,\n" +
      "      COALESCE(u.metadata, '{}'::jsonb),\n" +
      "      u.metadata_raw,\n" +
      "      v_recorded_at\n" +
      "    FROM unnest(\n" +
      "      p_event_ids,\n" +
      "      p_event_types,\n" +
      "      p_schema_versions,\n" +
      "      p_payload_kinds,\n" +
      "      p_data_jsons,\n" +
      "      p_data_binaries,\n" +
      "      p_content_types,\n" +
      "      p_correlation_ids,\n" +
      "      p_causation_ids,\n" +
      "      p_metadatas,\n" +
      "      p_metadata_raws\n" +
      "    ) WITH ORDINALITY AS u(\n" +
      "      event_id,\n" +
      "      event_type,\n" +
      "      schema_version,\n" +
      "      payload_kind,\n" +
      "      data_json,\n" +
      "      data_binary,\n" +
      "      content_type,\n" +
      "      correlation_id,\n" +
      "      causation_id,\n" +
      "      metadata,\n" +
      "      metadata_raw,\n" +
      "      ord\n" +
      "    )\n" +
      "    ORDER BY u.ord\n" +
      "    RETURNING seq_id, stream_version\n" +
      "  )\n" +
      "  SELECT\n" +
      "    'ok'::TEXT,\n" +
      "    v_start_version + v_batch_len,\n" +
      "    NULL::TEXT,\n" +
      "    i.seq_id,\n" +
      "    i.stream_version,\n" +
      "    p_recorded_at_ms,\n" +
      "    v_effective_stream_type\n" +
      "  FROM inserted i\n" +
      "  ORDER BY i.stream_version;\n" +
      "\n" +
      "  IF p_notify_channel IS NOT NULL THEN\n" +
      "    SELECT MAX(e.seq_id)\n" +
      "      INTO v_last_seq_id\n" +
      "      FROM " + events + " e\n" +
      "     WHERE e.stream_id = p_stream_id\n" +
      "       AND e.stream_version = v_start_version + v_batch_len;\n" +
      "\n" +
      "    PERFORM pg_notify(\n" +
      "      p_notify_channel,\n" +
      "      jsonb_build_object(\n" +
      "        'stream_id', p_stream_id,\n" +
      "        'stream_type', v_effective_stream_type,\n" +
      "        'last_seq_id', v_last_seq_id,\n" +
      "        'event_count', v_batch_len\n" +
      "      )::text\n" +
      "    );\n" +
      "  END IF;\n" +
      "END;\n" +
      "$eventing_append$"

  /** Generates the idempotent `DROP FUNCTION IF EXISTS` DDL statement for migrating from a legacy
    * `append_events` `RETURNS TABLE` row type.
    */
  def dropAppendEventsFunctionSql: String =
    "DROP FUNCTION IF EXISTS " +
      appendEventsFunction +
      "(TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT[], TEXT[], INTEGER[], TEXT[], JSONB[], BYTEA[], TEXT[], TEXT[], TEXT[], JSONB[], BYTEA[], TEXT)"

  /** Returns all 7 idempotent DDL bootstrap statements in dependency order. */
  def bootstrapStatements: Chunk[String] =
    Chunk(
      createSchemaSql,
      createStreamsTableSql,
      createEventsTableSql,
      createStreamsTypeIndexSql,
      createEventProgressionTableSql,
      createSnapshotsTableSql,
      createAppendEventsFunctionSql
    )
end PgSchemaLayout

object PgSchemaLayout:
  /** Derives a `PgSchemaLayout` from an existing `PgStoreConfig`. */
  def fromConfig(config: PgStoreConfig): PgSchemaLayout =
    PgSchemaLayout(schema = config.schema, tablePrefix = config.tablePrefix)
end PgSchemaLayout
