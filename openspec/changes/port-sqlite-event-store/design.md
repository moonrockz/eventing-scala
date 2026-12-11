# Design: port-sqlite-event-store

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements the SQLite
stores in `pkgs/eventing-sqlite/row_codec.mbt`, `event_store.mbt`, `checkpoint_store.mbt`, and
`snapshot_store.mbt`.

In `eventing-scala`, `SqliteDatabase` (from `port-sqlite-connection-schema`) manages a single
persistent `kyo-sql-sqlite` connection behind an unscoped FIFO `Meter` mutex and exposes internal
`withConnection` and `withImmediateTransaction` helpers. This change implements `SqliteRowCodec`,
`SqliteEventStore`, `SqliteCheckpointStore`, and `SqliteSnapshotStore` on top of `SqliteDatabase`,
verified against the Wave B `EventStoreConformanceSuite` (`modules/conformance`).

## Goals / Non-Goals

### Goals

- Port all 6 requirements of `sqlite-event-store` with full parity to MoonBit `v0.5.0` and
  `eventing-core`'s `event-store-contract`.
- Classify SQLite unique-constraint violations strictly from `kyo-sql-sqlite`'s structured
  `kyo.SqlServerConstraintViolationException` (`sqlState == "23505"`) and committed stream state,
  never by parsing error message text.
- Enforce strict RFC 8259 persistability on `Payload.Json` (`kyo.Structure.Value`) and
  `EventMetadata` before mutating rows, aborting with `EventStoreError.CodecError` on
  unrepresentable values (non-JSON `Structure.Value` leaves, non-finite decimals, lone UTF-16
  surrogates).
- Run the full shared 7-check `EventStoreConformanceSuite` on JVM, Scala.js (Node.js), AND Scala
  Native in BOTH in-memory and file-backed WAL modes.

### Non-Goals

- Transactional inline projection hooks (`SqliteTransaction`, `SqliteInlineProjection`) — covered
  by `port-sqlite-inline-projections`.
- Changing the `eventing_events`, `eventing_checkpoints`, or `eventing_snapshots` schema DDL
  (owned by `port-sqlite-connection-schema` for 100% MoonBit v0.5.0 compatibility).

## Decisions

### D1 (`Call`): Structured unique-constraint classification via `kyo.SqlServerConstraintViolationException`

- **Parity difference from MoonBit `v0.5.0`**: MoonBit's `@moondb.DbError::Server` carried SQLite
  extended numeric code `Some(2067)` with `sqlstate == None`. In `kyo-sql-sqlite` `1.0.0-RC7`,
  `kyo.internal.sqlite.SqliteErrors` translates `SQLITE_CONSTRAINT_UNIQUE` (2067) and
  `SQLITE_CONSTRAINT_PRIMARYKEY` (1555) into `kyo.SqlServerConstraintViolationException`
  (implementing `kyo.SqlIntegrityViolation`) with `sqlState == "23505"`.
- On an `INSERT INTO eventing_events ...` failure:
  - Pattern match on `err: kyo.SqlServerConstraintViolationException if err.sqlState == "23505"`.
  - Never inspect `err.serverMessage` or `err.message`.
  - Query `SELECT 1 FROM eventing_events WHERE event_id = ? LIMIT 1`:
    - If a row exists -> `EventStoreError.DuplicateEventId(streamId, eventId)`.
    - Otherwise -> query current stream head and return
      `EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)`.
  - Any other `kyo.SqlException` -> `EventStoreError.StorageError(err.message)`.
- Note: Because `BEGIN IMMEDIATE` serializes writers and `SqliteEventStore.append` checks
  `ExpectedVersion` before inserting, `UNIQUE (stream_id, stream_version)` violations are also
  covered defensively by the same `sqlState == "23505"` path (for example, when external writers
  or defensive direct-helper tests exercise unique-constraint classification).

### D2 (`Call`): Pre-write validation ordering matching `event-store-contract`

`SqliteEventStore.append` checks preconditions in the exact `event-store-contract` order:
1. Check intra-batch `EventId` uniqueness in pure Scala BEFORE opening a transaction ->
   `EventStoreError.DuplicateEventId`.
2. Encode and validate every `ProposedEvent` payload/metadata into boundary DTOs (`ProposedEventRow`)
   BEFORE opening a transaction? Wait: check `event-store-contract` ordering!
   - If a caller passes a stale `ExpectedVersion` with a valid event, it gets `ConcurrencyConflict`.
   - If a caller passes a non-persistable `Payload.Json` (e.g. `Structure.Value.Bytes`), validating
     during row encoding inside the `BEGIN IMMEDIATE` transaction (after `ExpectedVersion`,
     idempotent retry, `StreamType`, and empty-batch checks) ensures:
     - Stale `ExpectedVersion` still reports `ConcurrencyConflict` first.
     - Incompatible `StreamType` still reports `InvalidStream` first.
     - Non-persistable `Payload.Json` rolls back the `BEGIN IMMEDIATE` transaction with zero rows
       written and aborts with `EventStoreError.CodecError`!
3. Inside `db.withImmediateTransaction`:
   - Query stream head `(actualVersion, lastStreamPosition, existingStreamType)` via
     `SELECT stream_version, global_position, stream_type FROM eventing_events WHERE stream_id = ? ORDER BY stream_version DESC LIMIT 1`.
   - If `!expectedVersion.matches(actualVersion)`:
     - Attempt `tryMatchIdempotentRetry` for positional expectations (`NoStream` -> start `1`,
       `Exact(v)` -> start `v + 1`, non-empty `events`, `actualVersion` present):
       - Fetch `SELECT <15 cols> FROM eventing_events WHERE stream_id = ? AND stream_version >= ? ORDER BY stream_version ASC LIMIT ?`.
       - Verify exact length match, contiguous `stream_version == start + i`, exact `event_id`
         equality at every index, and `resolveStreamType` consistency (`InvalidStream` on mismatch).
       - If matched, decode rows and return `ImmediateTxOutcome.Rollback(reconstructedAppendResult)`
         (read-only fast path, zero writes).
     - Otherwise abort with `EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)`.
   - Resolve `effectiveStreamType = resolveStreamType(streamId, actualVersion, existingStreamType, streamType)` -> `InvalidStream` on mismatch.
   - If `events.isEmpty`: return `ImmediateTxOutcome.Rollback(AppendResult(streamId, actualVersion, lastStreamPosition, Chunk.empty))`.
   - Read `recordedAt <- db.clock.now`.
   - For each proposed event (sequentially via recursive Kyo loop, zero `var`/`while`):
     - Compute `nextVersion` (`StreamVersion.first` or `prev.next`, aborting with `StorageError` on
       `Long.MaxValue` overflow).
     - Encode `ProposedEventRow` via `SqliteRowCodec.encodeProposedRow` (validating persistable
       `Payload.Json` and metadata strings; aborting with `CodecError` on violation).
     - Execute `INSERT INTO eventing_events (...) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING global_position`
       via `conn.extendedQuery(...)`, normalizing `SqlServerConstraintViolationException` (`23505`)
       via `normalizeInsertError`.
     - Parse returned `global_position` (`GlobalPosition.parse`) and accumulate `StoredEvent[Payload]`.
   - Return `ImmediateTxOutcome.Commit(AppendResult(...))`.

### D3 (`Call`): Strict RFC 8259 `Payload.Json` and `EventMetadata` codec (`SqliteRowCodec`)

- `Payload.Json(value: Structure.Value)`:
  - Before writing to `payload_json`, validate recursively (bounded depth `<= 64`, bounded
    collection entries, matching Wave C `JsonlCodec`) that `value` contains only RFC 8259 JSON
    nodes (`Null`, `Bool`, `Number` with finite decimal, `Text` with no lone UTF-16 surrogates,
    `Array`, `Record` with no lone UTF-16 surrogates or duplicate keys), rejecting non-JSON
    `Structure.Value` cases (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`) with
    `EventStoreError.CodecError`.
  - Encode via `kyo.Json.encode(value)` (compact RFC 8259 JSON string).
  - Decode via `kyo.Json.decode[Structure.Value](text)` after validating JSON syntax; map decode
    failures to `EventStoreError.StorageError` (corrupt stored row).
- `Payload.Binary(bytes: Chunk[Byte], contentType: ContentType)`:
  - Store `payload_kind = "binary"`, `content_type = Some(contentType.value)`, `payload_json = None`,
    `payload_blob = Some(bytes)`.
  - Decode `payload_blob` via `row.decode[Array[Byte]](14)` (wrapped immediately into immutable
    `Chunk.from(bytes)` so no mutable array ever escapes).
  - Note on empty binary payload (`Chunk.empty`): Verify in tests across JVM, Scala.js, and Scala
    Native that zero-byte BLOBs (`Array.emptyByteArray`) bind and read back as non-null
    `Chunk.empty` rather than SQL `NULL`!
- `EventMetadata`:
  - `correlation_id` and `causation_id` stored in dedicated nullable `TEXT` columns.
  - `custom: Map[String, String]` stored in `metadata_json` as a JSON object string `{"k":"v",...}`
    (rejecting lone UTF-16 surrogates on encode with `EventStoreError.CodecError`, and validating
    JSON object with string values on decode).
- `SqliteSnapshotStore.save`:
  - Validate `snapshot.payload` through `SqliteRowCodec.encodeSnapshotRow` BEFORE writing (rejecting
    non-persistable `Payload.Json` with `EventStoreError.CodecError`), then execute atomic upsert in
    `BEGIN IMMEDIATE`.

### D4 (`Call`): Full 3-target conformance coverage (in-memory + file-backed WAL)

- **Parity improvement over MoonBit `v0.5.0`**: MoonBit ran conformance on `native` (in-memory +
  WAL) and `js` (in-memory only). Because `eventing-scala` runs `kyo-sql-sqlite` with full file
  support on JVM, Scala.js (Node.js), and Scala Native, `SqliteConformanceTest` runs the full
  7-check `EventStoreConformanceSuite` in **both in-memory AND file-backed WAL modes** on ALL
  THREE targets (`sqliteJVM`, `sqliteJS`, `sqliteNative`), using a cross-platform temporary
  directory helper that cleans up each test's SQLite files (`db`, `-wal`, `-shm`) in fixture
  `cleanup`.

## Architecture & Domain Model

### Public API Additions

- On `SqliteDatabase`:
  - `def eventStore: SqliteEventStore`
  - `def checkpointStore: SqliteCheckpointStore`
  - `def snapshotStore: SqliteSnapshotStore`
- `final class SqliteEventStore private[sqlite] (db: SqliteDatabase) extends EventStore`
- `final class SqliteCheckpointStore private[sqlite] (db: SqliteDatabase) extends CheckpointStore`
- `final class SqliteSnapshotStore private[sqlite] (db: SqliteDatabase) extends SnapshotStore`
- Internal `private[sqlite] object SqliteRowCodec`:
  - `ProposedEventRow`, `EventRow`, `SnapshotRow` boundary DTOs
  - `encodeProposedRow`, `extractEventRow`, `decodeEventRow`, `encodeSnapshotRow`,
    `extractSnapshotRow`, `decodeSnapshotRow`, `encodeMetadataJson`, `decodeMetadata`,
    `encodePayload`, `decodePayload`

## Risks / Trade-offs

- **Empty `Array[Byte]` BLOB handling across `kyo-sql-sqlite` targets**: Some C/FFI SQLite
  bindings treat a zero-length pointer as `NULL` instead of an empty non-null BLOB (`X''`).
  `SqliteRowCodecTest` and `SqliteConformanceTest` will explicitly test `Payload.Binary(Chunk.empty, ...)`
  on JVM, Scala.js, and Scala Native; if `kyo-sql-sqlite` has any quirk with empty blobs, we will
  catch and handle it immediately.
- **`INSERT ... RETURNING global_position` with `conn.extendedQuery`**: SQLite 3.35+ supports
  `RETURNING`, and `kyo-sql-sqlite` bundles SQLite 3.49+; we will verify `extendedQuery` returns
  the single `global_position` row and commits inside `BEGIN IMMEDIATE` across all 3 targets.
- **64-bit integer fidelity on Scala.js**: `Long` values above `2^53 - 1` (e.g., `Long.MaxValue`
  or large `Timestamp` / `StreamVersion` / `GlobalPosition`) must round-trip losslessly across
  `koffi` / JS FFI without IEEE-754 double truncation; tested explicitly on `sqliteJS`.

## Testing Strategy

All tests use `kyo-test` (`Test`) and execute on JVM, Scala.js (Node.js), and Scala Native:
1. `SqliteRowCodecTest`: JSON & binary payload round-trip (including empty binary `Chunk.empty`),
   custom metadata round-trip, non-persistable `Payload.Json` rejection (`Bytes`, `MapEntries`,
   `VariantCase`, `Instant`, `Duration`, non-finite `Decimal`, lone UTF-16 surrogates ->
   `CodecError`), corrupt row decoding -> `StorageError`, 64-bit integer fidelity (`> 2^53 - 1`).
2. `SqliteEventStoreTest`:
   - `BEGIN IMMEDIATE` rollback on `ConcurrencyConflict` (zero rows inserted, monotonic
     `GlobalPosition` never reused after rollback).
   - Structured `sqlState == "23505"` normalization: intra-batch duplicate `EventId`, cross-stream
     duplicate `EventId`, same-stream duplicate `EventId` at different version, stale `NoStream`
     with different `EventId` -> `ConcurrencyConflict`.
   - Idempotent retry by `EventId` sequence (`NoStream` and `Exact(v)`) + `StreamType` consistency
     check on retry + non-positional (`Any`, `StreamExists`) rejecting duplicate `EventId`.
   - `readStream` Forward/Backward with `fromVersion` and `batchSize`; `readAll` with
     `afterPosition`, `streamType`, and `batchSize`.
   - File-backed WAL reopen durability across events, metadata, binary payloads, checkpoints
     (upsert & unknown -> `Absent`), and snapshots (JSON & binary upsert & reopen).
   - Post-close `EventStore`, `CheckpointStore`, and `SnapshotStore` calls all abort with
     `EventStoreError.StorageError`.
3. `SqliteConformanceTest`: extends `EventStoreConformanceSuite` and runs all 7 shared conformance
   checks plus aggregate 7-fixture isolation check for BOTH in-memory AND file-backed WAL modes on
   JVM, Scala.js (Node.js), and Scala Native.
