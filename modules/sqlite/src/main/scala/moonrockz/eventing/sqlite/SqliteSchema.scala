package moonrockz.eventing.sqlite

/** Canonical `STRICT` SQLite schema DDL matching `moonrockz/eventing` `v0.5.0` (`PRAGMA
  * user_version = 1`).
  */
private[sqlite] object SqliteSchema:
  /** Highest SQLite `PRAGMA user_version` schema revision supported by this adapter. */
  val currentSchemaVersion: Int = 1

  /** DDL for the `STRICT` SQLite event log table with monotonic `GlobalPosition` and composite
    * `(stream_id, stream_version)` optimistic concurrency enforcement.
    */
  val createEventsTableSql: String =
    """CREATE TABLE IF NOT EXISTS eventing_events (
      |  global_position INTEGER PRIMARY KEY AUTOINCREMENT,
      |  event_id        TEXT    NOT NULL UNIQUE,
      |  stream_id       TEXT    NOT NULL,
      |  stream_type     TEXT,
      |  stream_version  INTEGER NOT NULL CHECK (stream_version >= 1),
      |  event_type      TEXT    NOT NULL,
      |  schema_version  INTEGER NOT NULL CHECK (schema_version >= 1),
      |  recorded_at     INTEGER NOT NULL CHECK (recorded_at >= 0),
      |  correlation_id  TEXT,
      |  causation_id    TEXT,
      |  metadata_json   TEXT    NOT NULL,
      |  payload_kind    TEXT    NOT NULL CHECK (payload_kind IN ('json', 'binary')),
      |  content_type    TEXT,
      |  payload_json    TEXT,
      |  payload_blob    BLOB,
      |  UNIQUE (stream_id, stream_version),
      |  CHECK (
      |    (payload_kind = 'json' AND payload_json IS NOT NULL AND payload_blob IS NULL AND content_type IS NULL) OR
      |    (payload_kind = 'binary' AND payload_json IS NULL AND payload_blob IS NOT NULL AND content_type IS NOT NULL)
      |  )
      |) STRICT""".stripMargin

  /** Partial category index accelerating `readAll` queries filtered by `StreamType`. */
  val createEventsStreamTypeIndexSql: String =
    """CREATE INDEX IF NOT EXISTS idx_eventing_events_stream_type_global_pos
      |  ON eventing_events (stream_type, global_position)
      |  WHERE stream_type IS NOT NULL""".stripMargin

  /** DDL for the `STRICT` SQLite projection checkpoints table. */
  val createCheckpointsTableSql: String =
    """CREATE TABLE IF NOT EXISTS eventing_checkpoints (
      |  projection_name TEXT    PRIMARY KEY,
      |  global_position INTEGER NOT NULL CHECK (global_position >= 1),
      |  updated_at      INTEGER NOT NULL CHECK (updated_at >= 0)
      |) STRICT""".stripMargin

  /** DDL for the `STRICT` SQLite stream snapshots table. */
  val createSnapshotsTableSql: String =
    """CREATE TABLE IF NOT EXISTS eventing_snapshots (
      |  stream_id       TEXT    PRIMARY KEY,
      |  stream_version  INTEGER NOT NULL CHECK (stream_version >= 1),
      |  schema_version  INTEGER NOT NULL CHECK (schema_version >= 1),
      |  payload_kind    TEXT    NOT NULL CHECK (payload_kind IN ('json', 'binary')),
      |  content_type    TEXT,
      |  payload_json    TEXT,
      |  payload_blob    BLOB,
      |  recorded_at     INTEGER NOT NULL CHECK (recorded_at >= 0),
      |  CHECK (
      |    (payload_kind = 'json' AND payload_json IS NOT NULL AND payload_blob IS NULL AND content_type IS NULL) OR
      |    (payload_kind = 'binary' AND payload_json IS NULL AND payload_blob IS NOT NULL AND content_type IS NOT NULL)
      |  )
      |) STRICT""".stripMargin
end SqliteSchema
