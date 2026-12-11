# Design: port-sqlite-event-store

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements the SQLite
stores in `pkgs/eventing-sqlite/row_codec.mbt`, `event_store.mbt`, `checkpoint_store.mbt`, and
`snapshot_store.mbt`.

In `eventing-scala`, `SqliteDatabase` (from `port-sqlite-connection-schema`) owns a single
persistent `kyo-sql-sqlite` session behind a strict non-reentrant `FifoGate`, preserves the
`:memory:` session across ordinary errors by carrying `Result` values inside
`useIndependentConnection`, and exposes `withConnection` and `withImmediateTransaction`.

Empirically verified `kyo-sql-sqlite` `1.0.0-RC7` behaviors across JVM, Node.js (`koffi 2.16.4`),
and Scala Native:
- `SQLITE_CONSTRAINT_UNIQUE` (2067) and `SQLITE_CONSTRAINT_PRIMARYKEY` (1555) both map to
  `kyo.SqlServerConstraintViolationException` with `sqlState == "23505"`. (`CHECK` 275 -> `23514`,
  `NOTNULL` 1299 -> `23502`, `BUSY` 5 -> `SqlServerErrorException` `55P03`.)
- `Connection.extendedQuery` executes `INSERT INTO eventing_events (...) VALUES (...) RETURNING global_position`
  inside `BEGIN IMMEDIATE` and returns the single inserted row cleanly on all three targets.
- `SqlSchema.spanByte` (`Span[Byte]` / `Option[Span[Byte]]`) binds zero-length BLOBs as SQL
  `typeof=blob, length=0` (never `NULL`) and decodes them back cleanly on all three targets.
  (`SqlSchema[Array[Byte]]` does not exist in RC7.)
- SQLite `INTEGER` (`Long`) and `kyo.Json` `Structure.Value.Integer` preserve 64-bit integers above
  `2^53 - 1` (`9007199254740993L` and `Long.MaxValue`) losslessly on all three targets.
- SQLite `AUTOINCREMENT` rolls back `sqlite_sequence` if a transaction rolls back, so strict
  monotonicity applies to **committed** `GlobalPosition` values (committed positions are strictly
  increasing and never reused).

## Goals / Non-Goals

### Goals

- Port all 6 requirements of `sqlite-event-store` with full parity to MoonBit `v0.5.0` and
  `eventing-core`'s `event-store-contract`.
- Enforce exact, unambiguous `append` error precedence and checked 64-bit `StreamVersion`
  arithmetic (including `Long.MaxValue` overflow handling).
- Enforce strict RFC 8259 JSON validation (aligned with Wave C's `JsonlCodec` limits) and canonical
  `Structure.Value` round-tripping so `append` results, retries, and reads always agree.
- Classify SQLite `23505` unique-constraint failures strictly from structured
  `SqlServerConstraintViolationException` metadata and committed database state—never message text.
- Run the full shared 7-check `EventStoreConformanceSuite` on JVM, Scala.js (Node.js), and Scala
  Native in both in-memory and file-backed WAL modes.

### Non-Goals

- Transactional inline projection hooks (`SqliteTransaction`, `SqliteInlineProjection`) — covered
  by `port-sqlite-inline-projections`.
- Changing the MoonBit `v0.5.0`-compatible `STRICT` SQLite schema DDL (owned by
  `port-sqlite-connection-schema`).

## Decisions

### D1 (`Call`): Normative `append` check ordering and checked overflow handling

`SqliteEventStore.append` enforces checks in exact `event-store-contract` order:
1. **Pre-transaction intra-batch `EventId` uniqueness**: scan `events` in pure Scala; on duplicate
   `EventId`, abort immediately with `EventStoreError.DuplicateEventId(streamId, eventId)` without
   opening a transaction.
2. **Inside `db.withImmediateTransaction`** (`BEGIN IMMEDIATE`):
   - Query stream head `(actualVersion, lastStreamPosition, existingStreamType)` via
     `SELECT stream_version, global_position, stream_type FROM eventing_events WHERE stream_id = ? ORDER BY stream_version DESC LIMIT 1`.
   - **`ExpectedVersion` & eligible positional `EventId`-slice retry**:
     - If `!expectedVersion.matches(actualVersion)`:
       - For positional `ExpectedVersion.NoStream` (start = `StreamVersion.first`) or
         `ExpectedVersion.Exact(v)` (start = `v.next`, treating `Long.MaxValue` overflow as a retry
         miss -> `ConcurrencyConflict`), when `events.nonEmpty` and `actualVersion.isDefined`:
         - Fetch `SELECT <15 cols> FROM eventing_events WHERE stream_id = ? AND stream_version >= ? ORDER BY stream_version ASC LIMIT ?`.
         - Verify exact row count match, contiguous `stream_version` via checked `StreamVersion.next`
           iteration (no unchecked subtraction), exact `event_id` match at every index, and
           `resolveStreamType` consistency (`InvalidStream` on mismatch).
         - If matched, decode the stored rows and return
           `ImmediateTxOutcome.Rollback(reconstructedAppendResult)` (returning the stored slice's
           canonical payloads and coordinates even if the caller's retry payload differs).
       - Otherwise abort with `EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)`.
   - **`StreamType` consistency**: `resolveStreamType(streamId, actualVersion, existingStreamType, streamType)` ->
     `EventStoreError.InvalidStream` on mismatch.
   - **Empty batch no-op**: if `events.isEmpty`, return
     `ImmediateTxOutcome.Rollback(AppendResult(streamId, actualVersion, lastStreamPosition, Chunk.empty))`.
   - **Existing `EventId` check before encoding**: query existing `EventId`s in `events` inside the
     active `BEGIN IMMEDIATE` transaction (`SELECT 1 FROM eventing_events WHERE event_id = ? LIMIT 1`
     for each event in order); if any already exists (same stream or another stream), abort with
     `EventStoreError.DuplicateEventId(streamId, eventId)` so duplicate IDs take precedence over
     `CodecError` anywhere in the batch.
   - **Checked `StreamVersion` allocation & full-batch `SqliteRowCodec` encoding**:
     - Read `recordedAt <- db.clock.now`.
     - Compute every event's `StreamVersion` via checked `StreamVersion.next` (aborting with
       `EventStoreError.StorageError("stream version overflow")` if any event overflows
       `Long.MaxValue`).
     - Validate and encode every event into `(ProposedEventRow, canonicalPayload)` via
       `SqliteRowCodec.encodeProposedRow` (aborting with `EventStoreError.CodecError` on
       non-persistable `Payload.Json` or lone UTF-16 surrogates in any text column).
   - **Row inserts**:
     - Execute `INSERT INTO eventing_events (...) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING global_position`
       via `conn.extendedQuery(...)`.
     - Require `insertRows.length == 1` (aborting with `StorageError` if `0` or `> 1` rows).
     - On `SqlServerConstraintViolationException` with `sqlState == "23505"`:
       1. Check `SELECT 1 FROM eventing_events WHERE event_id = ? LIMIT 1` -> if present,
          `EventStoreError.DuplicateEventId(streamId, eventId)`.
       2. Check `SELECT 1 FROM eventing_events WHERE stream_id = ? AND stream_version = ? LIMIT 1`
          -> if present, query committed stream head and return
          `EventStoreError.ConcurrencyConflict(streamId, expectedVersion, currentActual)`.
       3. Otherwise -> `EventStoreError.StorageError(err.message)`.
     - Never inspect `err.serverMessage` or `err.message` to classify `23505`.
     - Construct each `StoredEvent[Payload]` using the canonical round-tripped `Payload` so
       `AppendResult.recordedEvents`, `readStream`, `readAll`, and retries are byte-for-byte
       identical.
   - Return `ImmediateTxOutcome.Commit(AppendResult(...))`.

### D2 (`Call`): Strict RFC 8259 JSON, numeric canonicalization, and surrogate policy (`SqliteRowCodec`)

- Align JSON validation limits identically with Wave C (`JsonlCodec`):
  - `maxJsonDepth = 512`
  - `maxJsonCollectionEntries = 1_000_000`
  - `maxJsonExponentAbs = 308`
- **Strict RFC 8259 syntax & recursive duplicate-key rejection on decode**:
  - Run a pure RFC 8259 lexical/depth/exponent/collection/duplicate-key validator before
    `kyo.Json.decode[Structure.Value]` (rejecting leading zeros `01`, trailing dot `1.`, invalid
    escapes, unescaped controls, and duplicate decoded object keys such as `"x"` and `"\u0078"` at
    any depth with `EventStoreError.StorageError` on corrupt stored rows).
- **Persistable `Payload.Json` validation & canonicalization on encode**:
  - Reject non-JSON `Structure.Value` cases (`Bytes`, `MapEntries`, `VariantCase`, `Instant`,
    `Duration`), non-finite `Decimal`, `BigNum` outside `maxJsonExponentAbs`, excessive depth or
    collection entries, duplicate record keys, and lone UTF-16 surrogates in strings or keys with
    `EventStoreError.CodecError`.
  - Encode via `kyo.Json.encode(value)` and canonicalize the returned `Payload.Json` through the
    same strict JSON decoder (so e.g. `BigNum(1)` canonicalizes to `Integer(1)` and `BigNum(1.25)`
    to `Decimal(1.25)` consistently across `AppendResult`, `readStream`, `readAll`, and retries).
- **Scalar text column surrogate guard**:
  - Validate `streamId`, `streamType`, `eventId`, `eventType`, `correlationId`, `causationId`, and
    all custom metadata keys/values for lone UTF-16 surrogates on encode, aborting with
    `EventStoreError.CodecError` so UTF-8 binding never silently substitutes U+FFFD.
- **BLOB decoding**:
  - Decode nullable `payload_blob` with `row.decode[Option[kyo.Span[Byte]]](14)` (using
    `SqlSchema.option(SqlSchema.spanByte)`) and copy immediately into an immutable `Chunk[Byte]`
    via `Chunk.from(span.toArray)` (preserving empty `Chunk.empty` as `Some(Chunk.empty)`).

### D3 (`Call`): Pre-transaction `SqliteSnapshotStore.save` validation & `SqliteCheckpointStore` clock

- `SqliteSnapshotStore.save(snapshot)` validates and encodes `SnapshotRow` via
  `SqliteRowCodec.encodeSnapshotRow` BEFORE acquiring a write transaction, so invalid JSON
  payloads or lone surrogates abort with `EventStoreError.CodecError` without modifying or opening
  a write transaction against any prior snapshot. On valid input, executes the atomic `BEGIN IMMEDIATE`
  upsert preserving the caller's `snapshot.recordedAt`.
- `SqliteCheckpointStore.save(projection, position)` reads `updatedAt <- db.clock.now` inside
  `BEGIN IMMEDIATE` and executes the atomic `ON CONFLICT(projection_name) DO UPDATE` upsert.

### D4 (`Call`): Three-target dual-mode `EventStoreConformanceSuite`

- `SqliteConformanceTest` extends `EventStoreConformanceSuite` and runs all 7 shared checks plus
  an aggregate 7-fixture / 7-cleanup isolation check for **both**:
  1. In-memory (`SqliteConfig.inMemory(clock.clock)`)
  2. File-backed WAL (`SqliteConfig.file(tempPath, clock.clock, FileJournalMode.Wal)`)
  on JVM, Scala.js (Node.js), and Scala Native.
- Each file-backed WAL fixture registers temp-directory cleanup before opening, closes
  `SqliteDatabase` in `cleanup` BEFORE recursively deleting the temp directory (ensuring no
  residual `.sqlite`, `-wal`, or `-shm` files remain after success or induced failure).

## Differences from the source

| Area | MoonBit `v0.5.0` source | Scala (`eventing-scala`) | Reason | Kind |
| --- | --- | --- | --- | --- |
| Unique-constraint metadata | `@moondb.DbError::Server` with SQLite numeric `code == Some(2067)` and `sqlstate == None` | `kyo.SqlServerConstraintViolationException` with `sqlState == "23505"` (verified for both SQLite 2067 and 1555) | `kyo-sql-sqlite` `1.0.0-RC7` normalizes SQLite extended codes to SQLSTATE `"23505"` | `Call` |
| `Payload.Json` persistability & canonicalization | `@json.Json` is JSON-only by construction | `kyo.Structure.Value` includes non-JSON leaves (`Bytes`, `Instant`, etc.) and `BigNum`; non-JSON values/surrogates abort with `CodecError`, and `Payload.Json` is canonicalized on write so `AppendResult` matches reads/retries | Wave A/Kyo Schema `Structure.Value` representation + RFC 8259 strictness matching Wave C | `Call` |
| Scalar text lone surrogates | MoonBit strings are UTF-16 with `@json.Json` serialization | Rejected on write with `EventStoreError.CodecError` across all text columns (`stream_id`, `event_id`, metadata, etc.) | Prevents silent U+FFFD replacement during UTF-8 SQLite binding | `Call` |
| JSON decode limits | Unbounded `@json.parse` | Enforces `maxJsonDepth = 512`, `maxJsonCollectionEntries = 1_000_000`, `maxJsonExponentAbs = 308`, and recursive duplicate-key rejection | Stack safety across JVM/V8/Native and parity with Wave C `JsonlCodec` | `Call` |
| Conformance targets & modes | `native` (in-memory + WAL) and `js` (in-memory only) | JVM, Scala.js (Node.js), and Scala Native all run BOTH in-memory and file-backed WAL conformance suites (6 target/mode legs) | `kyo-sql-sqlite` + `koffi 2.16.4` supports real file-backed WAL on Node.js too | `Owner` |
| Database factory accessors | `db.event_store(...)`, `db.checkpoint_store()`, `db.snapshot_store()` | Parameterless `db.eventStore`, `db.checkpointStore`, `db.snapshotStore` (plus `db.eventStore(inlineProjections = ...)` overload in `port-sqlite-inline-projections`) | Idiomatic Scala 3 property-style accessors | `Call` |

## Architecture & Domain Model

- On `SqliteDatabase`:
  - `def eventStore: SqliteEventStore`
  - `def checkpointStore: SqliteCheckpointStore`
  - `def snapshotStore: SqliteSnapshotStore`
- `final class SqliteEventStore private[sqlite] (db: SqliteDatabase) extends EventStore`
- `final class SqliteCheckpointStore private[sqlite] (db: SqliteDatabase) extends CheckpointStore`
- `final class SqliteSnapshotStore private[sqlite] (db: SqliteDatabase) extends SnapshotStore`
- `private[sqlite] object SqliteRowCodec`

## Risks / Trade-offs

- **Pre-insert existing `EventId` query overhead**: Running `SELECT 1 FROM eventing_events WHERE event_id = ? LIMIT 1`
  per proposed event inside `BEGIN IMMEDIATE` adds an indexed primary/unique lookup per event (O(1)
  B-tree lookup on `event_id UNIQUE`), guaranteeing exact `event-store-contract` precedence where
  existing `EventId` wins over `CodecError` anywhere in the batch.
- **WAL `synchronous = NORMAL` durability**: Preserves exact MoonBit `v0.5.0` parity (atomic across
  close/reopen and application crashes; OS power-loss durability of uncheckpointed WAL frames would
  require `synchronous = FULL`).

## Testing Strategy

All tests use `kyo-test` (`Test`) and execute on JVM, Scala.js (Node.js), and Scala Native:
1. `SqliteRowCodecTest`: JSON & binary round-trip (including `Payload.Binary(Chunk.empty, ...)`),
   canonical JSON equality (`BigNum(1)` -> `Integer(1)`, `BigNum(1.25)` -> `Decimal(1.25)` across
   `append`, `readStream`, `readAll`, retry), 64-bit integer fidelity (`9007199254740993L`,
   `Long.MaxValue`), metadata round-trip, non-persistable JSON + lone-surrogate `CodecError`
   (including text identifier columns), strict RFC 8259 corrupt-row `StorageError` (`01`, `1.`,
   duplicate decoded keys `"x"` / `"\u0078"`).
2. `SqliteEventStoreTest`:
   - Normative error precedence (intra-batch duplicate > stale `ExpectedVersion` > `StreamType` >
     empty no-op > existing `EventId` > `CodecError`).
   - Forced rollback after partial insert (second event in batch triggers `CodecError` or
     `DuplicateEventId`) verifying zero rows persisted and committed `GlobalPosition` monotonicity.
   - Structured `sqlState == "23505"` normalization (intra-batch, cross-stream, same-stream,
     verified `(stream_id, stream_version)` collision -> `ConcurrencyConflict`).
   - Checked `StreamVersion` overflow (`Exact(Long.MaxValue)` stale conflict, matching empty
     success, matching non-empty `StorageError`, batch overflowing mid-batch rolls back fully).
   - Idempotent retry (`NoStream`, `Exact(v)`, prefix/cross-commit slice, retry with different
     payload returning stored canonical data, `StreamType` mismatch on retry).
   - Forward/Backward `readStream`, `readAll` `StreamType` filtering + pagination.
   - File-backed WAL reopen durability for events, checkpoints (verifying `updated_at` updates from
     injected `EventClock`), and JSON/binary snapshots (verifying caller `recordedAt` preserved and
     invalid snapshot `CodecError` leaves previous snapshot intact).
   - `:memory:` session survival after `ConcurrencyConflict`, `DuplicateEventId`, `InvalidStream`,
     and `CodecError`.
   - Post-close `StorageError` across all three stores.
3. `SqliteConformanceTest`: extends `EventStoreConformanceSuite` running all 7 shared checks +
   7-fixture/7-cleanup isolation for BOTH in-memory and file-backed WAL modes on JVM, Scala.js
   (Node.js), and Scala Native, verifying zero residual temp directories or `-wal`/`-shm` files.
