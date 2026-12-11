# Tasks

Bead: `eventing-scala-9gj.4.2`

## 1. Boundary row DTOs and strict `SqliteRowCodec`

- [ ] 1.1 Implement `SqliteRowCodec.scala` with internal `ProposedEventRow`, `EventRow`, and
  `SnapshotRow` DTOs, Wave C-aligned strict RFC 8259 JSON validation (`maxJsonDepth = 512`,
  `maxJsonCollectionEntries = 1_000_000`, `maxJsonExponentAbs = 308`, recursive duplicate-key
  rejection), persistable `Payload.Json` canonicalization, scalar text lone-surrogate validation
  (`CodecError`), `Option[Span[Byte]]` -> `Chunk[Byte]` BLOB decoding (preserving empty
  `Chunk.empty`), and `EventMetadata` JSON object encoding/decoding.
- [ ] 1.2 Add `SqliteRowCodecTest.scala` verifying JSON and binary round-trips (including empty
  binary payload and `> 2^53 - 1` / `Long.MaxValue` integers), numeric canonicalization agreement
  across write/read/retry, metadata round-trips, non-persistable JSON and lone-surrogate
  `CodecError` cases (including identifier columns), and strict RFC 8259 corrupt-row `StorageError`
  (`01`, `1.`, duplicate decoded keys) across JVM, Scala.js, and Scala Native.

## 2. `SqliteEventStore`, `SqliteCheckpointStore`, and `SqliteSnapshotStore`

- [ ] 2.1 Implement `SqliteEventStore.scala` with normative check precedence (intra-batch
  `EventId` -> `ExpectedVersion` + checked positional `EventId`-slice retry -> `StreamType` ->
  empty no-op -> existing `EventId` -> checked `StreamVersion` overflow & row encoding ->
  `INSERT ... RETURNING global_position` requiring 1 row), structured
  `SqlServerConstraintViolationException` `sqlState == "23505"` normalization verifying both
  `event_id` and `(stream_id, stream_version)` without message parsing, and `readStream`,
  `readAll`, `streamVersion`.
- [ ] 2.2 Implement `SqliteCheckpointStore.scala` (atomic `BEGIN IMMEDIATE` upsert updating
  `updated_at` from injected `EventClock`) and `SqliteSnapshotStore.scala` (pre-transaction
  `CodecError` validation + atomic `BEGIN IMMEDIATE` upsert preserving caller `recordedAt`), and
  expose parameterless `eventStore`, `checkpointStore`, and `snapshotStore` on `SqliteDatabase`.
- [ ] 2.3 Add `SqliteEventStoreTest.scala` covering normative precedence, mid-batch rollback +
  committed `GlobalPosition` monotonicity, `sqlState == "23505"` normalization, `Long.MaxValue`
  version overflow edge cases, idempotent retries (including prefix/cross-commit and replacement
  payloads), Forward/Backward pagination, `readAll` `StreamType` filtering, `:memory:` survival
  across domain errors, WAL file reopen durability (events, checkpoint `updated_at`, snapshot
  `recordedAt` + pre-tx invalid snapshot preserving prior row), and post-close `StorageError`
  across JVM, Scala.js, and Scala Native.

## 3. Shared `EventStoreConformanceSuite` verification

- [ ] 3.1 Add `SqliteConformanceTest.scala` (with cross-platform temp-directory cleanup registered
  before open and closing DB before recursive deletion) executing all 7 shared conformance checks +
  aggregate 7-fixture / 7-cleanup isolation check (verifying zero residual WAL/temp directories)
  against BOTH in-memory AND file-backed WAL modes.
- [ ] 3.2 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`.
- [ ] 3.3 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-sqlite-event-store`,
  and fix all confirmed findings before merging into `campaign/wave-d-sqlite`.
