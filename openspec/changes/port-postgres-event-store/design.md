# Design: `port-postgres-event-store`

## Architecture

### 1. Payload, Timestamp, and Metadata Codec (`PgCodec.scala`)
- `enum PgPayloadKind` (`Jsonb`, `JsonRaw`, `Binary`) with `asString` and `parse` returning
  `Either`.
- `stringContainsNul(s: String): Boolean` and `jsonContainsNul(v: Structure.Value): Boolean`:
  PostgreSQL `JSONB` rejects `\u0000` (NUL codepoint) in JSON strings and keys (`SQLSTATE 22P05`).
  - When a `Payload.Json(value)` has no NUL anywhere, canonicalize `value` (deterministic sorted
    object keys and canonical numeric representation) and encode as `PgPayloadKind.Jsonb`
    (`dataJson = Maybe.Present(canonicalJson)`, `dataBinary = Maybe.empty`, `contentType = Maybe.empty`).
  - When a `Payload.Json(value)` contains `\u0000` in any string or object key, canonicalize `value`
    and encode as `PgPayloadKind.JsonRaw` (`dataJson = Maybe.empty`,
    `dataBinary = Maybe.Present(utf8Bytes)`, `contentType = Maybe.empty`).
  - When `Payload.Binary(contentType, bytes)`: encode as `PgPayloadKind.Binary`
    (`dataJson = Maybe.empty`, `dataBinary = Maybe.Present(bytes)`,
    `contentType = Maybe.Present(contentType.value)`).
  - Similarly for `EventMetadata.custom`: if any key or value contains `\u0000`, persist canonical
    UTF-8 JSON bytes into `metadata_raw BYTEA` and `metadata = '{}'::jsonb`; otherwise persist
    directly into `metadata JSONB` with `metadata_raw = NULL`.
- **Canonical JSON normalization**: PostgreSQL `JSONB` reorders object keys (for example,
  `{"zz":1,"a":2}` reads back as `{"a": 2, "zz": 1}`), which breaks Kyo `Structure.Value` structural
  equality if unnormalized. Canonicalizing `Structure.Value` on encode (including inside fresh
  `AppendResult.recordedEvents`), on read, and on idempotent retry guarantees identical equality
  across all paths regardless of input key ordering.
- **Checked PostgreSQL `TIMESTAMPTZ` conversion**: Kyo RC7's typed `TIMESTAMPTZ` decoder wraps
  year-294276 timestamps to negative epoch values and decodes `±infinity` as finite instants. Writes
  validate timestamps against PostgreSQL's finite millisecond range (rejecting out-of-range instants
  with `EventStoreError.CodecError`) and pass explicit UTC epoch milliseconds (`to_timestamp($n::double precision / 1000.0)`
  or `make_timestamptz` / `to_timestamp` checked conversion). Reads extract epoch milliseconds via
  SQL `CASE WHEN isfinite(e.timestamp) THEN FLOOR(EXTRACT(EPOCH FROM e.timestamp) * 1000)::bigint ELSE NULL END`
  so non-finite `±infinity` stored rows surface deterministically as `EventStoreError.StorageError`
  instead of silent wraparound.
- Rejects non-persistable `Structure.Value` leaves, non-finite numbers, lone UTF-16 surrogates,
  extreme exponents, excessive JSON depth (`> 512`) or collection entries (`> 1_000_000`), and
  `\u0000` in PostgreSQL `TEXT` columns (`StreamId`, `StreamType`, `EventId`, `EventType`,
  `ContentType`, `CorrelationId`, `CausationId`, `ProjectionName`) with `EventStoreError.CodecError`
  before sending SQL to PostgreSQL.
- `decodePgPayload` and `decodePgMetadata` use `Maybe` at optional Scala boundaries and decode
  `'jsonb'`, `'json_raw'`, and `'binary'` rows back into canonical `Payload` and `EventMetadata`
  values (returning `EventStoreError.StorageError` on corrupt stored rows).

### 2. Structured Error Classification (`PgErrors.scala`)
- `SqlState` (validated 5-char `[0-9A-Z]{5}` with named constants `uniqueViolation = "23505"`,
  `inFailedSqlTransaction = "25P02"`, `serializationFailure = "40001"`,
  `deadlockDetected = "40P01"`, `lockNotAvailable = "55P03"`, `queryCanceled = "57014"`,
  `adminShutdown = "57P01"`).
- `PgErrorKind`, `PgServerErrorInfo(kind, sqlState, constraintName, vendorCode)`, `PgErrorClass`
  (`UniqueViolation`, `AbortedTransaction`, `TransientConcurrency`, `Other`), `PgAppendStatus`
  (`Ok`, `Idempotent`, `Conflict`, `Archived`, `InvalidStreamType`, `DuplicateEventId`),
  `PgTxContext` (`Autocommit`, `StoreOwnedTx`, `CallerOwnedTxSavepoint`), `StreamConflictSnapshot`,
  `UniqueViolationResolution`.
- `PgErrorBridge.classifySqlException(err: SqlException)` matches the empirically verified
  `kyo-sql-postgres` `1.0.0-RC7` exception hierarchy directly without inspecting localized message
  text:
  - `SqlServerConstraintViolationException` (`sqlState == "23505"`) -> `UniqueViolation` (also
    reading `err.extra.get("constraint")` when present to distinguish event/stream constraints from
    unrelated integrity failures)
  - `SqlServerDeadlockException` (`sqlState == "40001" | "40P01"`) -> `TransientConcurrency`
  - `SqlServerErrorException` (`sqlState == "25P02"`) -> `AbortedTransaction`
  - `SqlServerErrorException` (`55P03`, `57014`, `53xxx`, `57P01`, `P0001`) and
    `SqlServerConnectionException` (`08xxx`) -> typed `StorageError`
  - Pool and transport leaves (`SqlConnectionPoolClosedException`,
    `SqlConnectionAcquireTimeoutException`, `SqlConnectionEstablishTimeoutException`,
    `SqlConnectionQueryTimeoutException`, `SqlConnectionConnectFailedException`,
    `SqlConnectionAuthenticationFailedException`, `SqlConnectionClosedException`) -> typed
    `StorageError` with structured diagnostic context.
- Automatic Kyo transport retries remain disabled for appends because a dropped connection after
  sending `Execute` leaves the commit outcome unknown.

### 3. `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore`
- **`PgEventStore`**:
  - `open(pool, config, inlineProjections)` runs `PgSchemaBootstrap.ensureSchema(pool, config)` and
    constructs `PgEventStore`.
  - Non-conflicting `append` without inline projections executes on an independent connection:
    ensures `array_nulls = on` (via `SET LOCAL array_nulls = on` or session startup parameter) and
    invokes `SELECT * FROM "<schema>"."<prefix>append_events"($1, ..., $17)` as one atomic SQL
    invocation (executing in a single network roundtrip on a prepared-statement cache hit; a cold
    prepared-cache miss executes `Parse`/`Describe`/`Sync` followed by `Bind`/`Execute`/`Sync` in
    `kyo-sql-postgres` RC7).
  - Handles all 6 `PgAppendStatus` rows (`ok`, `idempotent`, `conflict`, `archived`,
    `invalid_stream_type`, `duplicate_event_id`) and catches `SQLSTATE 23505`, `40001`, and `40P01`
    using `resolveUniqueViolation` and a bounded retry loop (up to 8 attempts for
    `ExpectedVersion.Any` stream-creation races and store-owned `40001`/`40P01` retries from a fresh
    transaction).
  - Overflow guard in `append_events`: guards positional retry window bounds before adding
    `v_expected + v_batch_size` (using `NUMERIC` or `v_expected <= 9223372036854775807 - v_batch_size`)
    so mismatched `ExpectedVersion.Exact(Long.MaxValue)` returns `'conflict'` instead of `22003`.
  - Stored-row idempotent retry reconstruction: when `append_events` returns `'idempotent'`,
    reconstructs the exact original `StoredEvent` values from committed database rows (preserving
    stored payload, metadata, `recorded_at`, `stream_version`, `seq_id`, and `stream_type` even if
    the retry supplied changed payload, metadata, or timestamp after later appends).
  - `archiveStream(streamId)`: marks `is_archived = true` on `streams` (verifying stream exists,
    otherwise `EventStoreError.InvalidStream`). Archiving is the sole PostgreSQL stream lifecycle
    operation.
  - `isStreamArchived(streamId)`: returns `true` iff stream exists with `is_archived = true`.
  - `readStream`: joins `events` with `streams`, inclusive bounds in `Forward` (`>=`) and
    `Backward` (`<=`) directions, `ORDER BY stream_version ASC/DESC`, optional `LIMIT`.
  - `readAll`: joins `events` with `streams`, exclusive global cursor (`seq_id > afterPosition`),
    optional `s.stream_type = $n`, `ORDER BY e.seq_id ASC`, optional `LIMIT`. Raw `readAll`
    paginates committed-visible rows in the current MVCC snapshot; resumable consumers under
    concurrent out-of-order writers MUST use `GapAwareCatchUp` (`postgres-async-coordination`).
  - `streamVersion`: returns `Maybe.Present(StreamVersion)` if `streams.version > 0`, else
    `Maybe.empty`.
- **`PgCheckpointStore`**:
  - `load(projection)`: `SELECT last_seq_id FROM event_progression WHERE projection_name = $1`.
  - `save(projection, position)`: atomic `INSERT ... ON CONFLICT (projection_name) DO UPDATE`
    (overwriting by key, including lower positions as permitted by `CheckpointStore`).
- **`PgSnapshotStore`**:
  - `load(streamId)`: decodes `'jsonb'` / `'json_raw'` / `'binary'` snapshot rows with checked
    `TIMESTAMPTZ` extraction.
  - `save(snapshot)`: encodes payload via `PgEncodedPayload.fromPayload`, upserts into `snapshots`
    via `ON CONFLICT (stream_id) DO UPDATE` (overwriting by key, including lower versions as
    permitted by `SnapshotStore`).

## Decisions

- **One atomic SQL invocation with warm single-roundtrip path (`Call`)**: Preserves the `v0.5.0`
  PL/pgSQL `append_events` signature and executes in one network roundtrip on prepared-statement
  cache hits, while accurately reflecting `kyo-sql-postgres` RC7's `Parse`/`Describe` cold-cache
  handshake.
- **Canonical JSON normalization across fresh append, read, and retry (`Call`)**: Because
  PostgreSQL `JSONB` reorders object keys, canonicalizing `Structure.Value` consistently guarantees
  structural equality without requiring exact source key ordering in PostgreSQL `JSONB`.
- **Checked SQL epoch-millisecond timestamp extraction (`Call`)**: Avoids `kyo-sql-postgres` RC7's
  `TIMESTAMPTZ` wraparound at year 294276 and silent decoding of `±infinity`.
- **Raw `readAll` vs `GapAwareCatchUp` cursor boundary (`Call`)**: Documents that raw `readAll`
  reflects committed rows visible in the current PostgreSQL MVCC snapshot, while resumable global
  consumption across concurrent writers routes through `GapAwareCatchUp`.
- **Disabled automatic transport retries on append (`Call`)**: Prevents ambiguous duplicate or
  divergent writes when a TCP connection drops mid-commit.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Driver error shape | `moondb.DbError::Server(kind=Integrity, sqlstate=Some("23505"), code=None)` | `kyo.SqlServerException` hierarchy (`SqlServerConstraintViolationException`, `SqlServerDeadlockException`, `SqlServerConnectionException`, `SqlServerErrorException`) bridged into `PgServerErrorInfo` | `Call` — matches `kyo-sql-postgres` `1.0.0-RC7` |
| Cold append wire roundtrip | `moonpostgres` unnamed inline query in one roundtrip | One atomic `append_events` SQL invocation; single wire roundtrip on prepared-cache hit (`Parse`/`Describe` precedes `Bind`/`Execute` on cold miss) | `Call` — `kyo-sql-postgres` RC7 `ExtendedQueryExchange` protocol flow |
| Method naming | `read_stream`, `read_all`, `stream_version`, `archive_stream`, `is_stream_archived` | `readStream`, `readAll`, `streamVersion`, `archiveStream`, `isStreamArchived` | `Call` — Scala camelCase and Wave B `EventStore` trait |
| Payload JSON AST | MoonBit `@json.Json` | Canonicalized `kyo.Structure.Value` (`Payload.Json`) | `Owner` (PR #6) — repository-wide Kyo Schema payload convention |
| `Exact(Long.MaxValue)` arithmetic | Unchecked `v_expected + v_batch_size` raised `22003` | Overflow-checked comparison returns `'conflict'` | `Call` — fixes integer overflow bug discovered in review |
| NUL in TEXT identifiers | Rejected by PostgreSQL server error | Rejected up front with `EventStoreError.CodecError` alongside lone UTF-16 surrogates | `Call` — fail-fast domain boundary consistency with `eventing-sqlite` |
