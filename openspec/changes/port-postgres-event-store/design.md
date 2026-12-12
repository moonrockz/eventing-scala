# Design: `port-postgres-event-store`

## Architecture

### 1. Payload & Metadata Codec (`PgCodec.scala`)
- `PgPayloadKind` (`Jsonb`, `JsonRaw`, `Binary` with `asString` / `parse`).
- `stringContainsNul(s: String): Boolean` and `jsonContainsNul(v: Structure.Value): Boolean`:
  PostgreSQL `JSONB` rejects `\u0000` (NUL codepoint) in JSON strings/keys (`SQLSTATE 22P05`).
  - When a `Payload.Json(value)` has no NUL anywhere, encode as `PgPayloadKind.Jsonb` (`dataJson = Some(canonicalJson)`, `dataBinary = None`, `contentType = None`).
  - When a `Payload.Json(value)` contains `\u0000` in any string or object key, encode as
    `PgPayloadKind.JsonRaw` (`dataJson = None`, `dataBinary = Some(utf8Bytes)`, `contentType = None`).
  - When `Payload.Binary(contentType, bytes)`: encode as `PgPayloadKind.Binary` (`dataJson = None`,
    `dataBinary = Some(bytes)`, `contentType = Some(contentType.value)`).
  - Similarly for `EventMetadata.custom`: if any key or value contains `\u0000`, persist UTF-8 JSON
    bytes into `metadata_raw BYTEA` and `metadata = '{}'::jsonb`; otherwise persist directly into
    `metadata JSONB` with `metadata_raw = NULL`.
- Rejects non-persistable `Structure.Value` leaves, non-finite numbers, lone UTF-16 surrogates,
  extreme exponents, excessive JSON depth (`> 512`) or collection entries (`> 1_000_000`), and
  `\u0000` in PostgreSQL `TEXT` columns (`StreamId`, `StreamType`, `EventId`, `EventType`,
  `ContentType`, `CorrelationId`, `CausationId`, `ProjectionName`) with `EventStoreError.CodecError`
  BEFORE touching PostgreSQL.
- `decodePgPayload` and `decodePgMetadata` decode `'jsonb'`, `'json_raw'`, and `'binary'` rows back
  into exact `Payload` and `EventMetadata` values (returning `EventStoreError.StorageError` on
  corrupt stored rows).
- Canonical JSON round-trip: reuses the exact `Structure.Value` canonicalization rules established in
  `eventing-sqlite` so `AppendResult.recordedEvents`, `readStream`, `readAll`, and idempotent retries
  agree identically.

### 2. Structured Error Classification (`PgErrors.scala`)
- `SqlState` (validated 5-char `[0-9A-Z]{5}` with named constants `uniqueViolation = "23505"`,
  `inFailedSqlTransaction = "25P02"`, `serializationFailure = "40001"`,
  `deadlockDetected = "40P01"`).
- `PgErrorKind`, `PgServerErrorInfo(kind, sqlState, vendorCode)`, `PgErrorClass` (`UniqueViolation`,
  `AbortedTransaction`, `TransientConcurrency`, `Other`), `PgAppendStatus` (`Ok`, `Idempotent`,
  `Conflict`, `Archived`, `InvalidStreamType`, `DuplicateEventId`), `PgTxContext` (`Autocommit`,
  `StoreOwnedTx`, `CallerOwnedTxSavepoint`), `StreamConflictSnapshot`, `UniqueViolationResolution`.
- `classifySqlException(err: SqlException): Option[PgErrorClass]`: inspects `kyo.SqlServerException`
  directly using `err.sqlState` (mapping `"23505"` -> `PgErrorKind.Integrity` -> `UniqueViolation`,
  `"25P02"` -> `AbortedTransaction`, `"40001"` / `"40P01"` -> `TransientConcurrency`, zero message
  parsing!).
- Note verified against `kyo-sql-postgres` `1.0.0-RC7` `ServerErrors.scala`: `kyo-sql-postgres`
  constructs `kyo.SqlServerException(sqlState, severity, message, detail, hint, position, extra, ...)`
  directly from PostgreSQL `ErrorResponse` wire fields `'C'`, `'V'`, `'M'`, `'D'`, `'n'`.

### 3. `PgEventStore`, `PgCheckpointStore`, `PgSnapshotStore`
- **`PgEventStore`**:
  - `open(pool, config, inlineProjections)` runs `PgSchemaBootstrap.ensureSchema(pool, config)` and
    constructs `PgEventStore`.
  - Non-conflicting `append` without inline projections calls
    `SELECT * FROM "<schema>"."<prefix>append_events"($1, $2, $3, $4, $5, $6::text[], $7::text[], $8::integer[], $9::text[], $10::jsonb[], $11::bytea[], $12::text[], $13::text[], $14::text[], $15::jsonb[], $16::bytea[], $17)`
    in **one single database roundtrip** (`Autocommit` mode — PostgreSQL runs the PL/pgSQL function
    atomically in its own implicit transaction!).
  - Handles all 6 `PgAppendStatus` rows (`ok`, `idempotent`, `conflict`, `archived`,
    `invalid_stream_type`, `duplicate_event_id`) AND catches `SQLSTATE 23505` / `40001` / `40P01`
    using `resolveUniqueViolation` + bounded retry loop (up to 8 attempts for `ExpectedVersion.Any`
    races and transient concurrency failures).
  - Note on idempotent retry reconstruction: when `append_events` returns `'idempotent'`,
    `PgEventStore` reconstructs the exact original `StoredEvent` values from the committed database
    rows (preserving stored payload, metadata, `recorded_at`, `stream_version`, `seq_id`, and
    `stream_type` even if the retry supplied different payload/timestamp!).
  - `archiveStream(streamId)`: marks `is_archived = true` on `streams` (verifying stream exists,
    otherwise `EventStoreError.InvalidStream`).
  - `isStreamArchived(streamId)`: returns `true` iff stream exists with `is_archived = true`.
  - `readStream`: joins `events` with `streams` (for `stream_type`), filters by `stream_id`,
    optional `fromVersion` (`>=` for `Forward`, `<=` for `Backward`), `ORDER BY stream_version ASC/DESC`,
    optional `LIMIT`.
  - `readAll`: joins `events` with `streams`, filters by optional `seq_id > afterPosition` and
    optional `s.stream_type = $n`, `ORDER BY e.seq_id ASC`, optional `LIMIT`.
  - `streamVersion`: returns `Maybe.Present(StreamVersion)` if `streams.version > 0`, else
    `Maybe.Absent`.
- **`PgCheckpointStore`**:
  - `load(projection)`: `SELECT last_seq_id FROM event_progression WHERE projection_name = $1`.
  - `save(projection, position)`: `INSERT INTO event_progression (projection_name, last_seq_id, updated_at) VALUES ($1, $2, to_timestamp(...)) ON CONFLICT (projection_name) DO UPDATE SET last_seq_id = EXCLUDED.last_seq_id, updated_at = EXCLUDED.updated_at`.
- **`PgSnapshotStore`**:
  - `load(streamId)`: decodes `'jsonb'` / `'json_raw'` / `'binary'` snapshot row cleanly.
  - `save(snapshot)`: encodes payload via `PgEncodedPayload.fromPayload`, upserts into `snapshots` on
    `ON CONFLICT (stream_id) DO UPDATE`.

## Decisions

- **Single-roundtrip `append_events` with `::type[]` casts (`Call`)**: Preserves the exact `v0.5.0`
  PL/pgSQL function signature and single-roundtrip behavior while binding nullable `BYTEA[]`,
  `JSONB[]`, and `TEXT[]` arrays via `PgArrayLiteral` over `kyo-sql-postgres`.
- **Structured `SqlServerException.sqlState` classification (`Call`)**: Matches directly on
  `kyo.SqlServerException.sqlState` (`"23505"`, `"25P02"`, `"40001"`, `"40P01"`) without inspecting
  localized message text.
- **Stored-row idempotent retry reconstruction (`Call`)**: On `'idempotent'`, reads the committed
  event rows (`data`, `data_binary`, `metadata`, `metadata_raw`, `timestamp`, etc.) so retries with
  replacement payload/timestamp still return the exact originally committed `StoredEvent` values
  (fixing the Wave B conformance invariant we also enforced in `eventing-memory`, `eventing-jsonl`,
  and `eventing-sqlite`).

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Driver error shape | `moondb.DbError::Server(kind=Integrity, sqlstate=Some("23505"), code=None)` | `kyo.SqlServerException` with `sqlState == "23505"` (bridged into `PgServerErrorInfo` for pure classification laws) | `Call` — matches `kyo-sql-postgres` `1.0.0-RC7` `ServerErrors.mkServerError` |
| Method naming | `read_stream`, `read_all`, `stream_version`, `archive_stream`, `is_stream_archived` | `readStream`, `readAll`, `streamVersion`, `archiveStream`, `isStreamArchived` | `Call` — Scala camelCase & Wave B `EventStore` trait |
| Payload JSON AST | MoonBit `@json.Json` | `kyo.Structure.Value` (`Payload.Json`) | `Owner` (PR #6) — repository-wide Kyo Schema payload convention |
| NUL in TEXT identifiers | Rejected by PostgreSQL server error | Rejected up front with `EventStoreError.CodecError` alongside lone UTF-16 surrogates | `Call` — fail-fast domain boundary consistency with `eventing-sqlite` |
