# Tasks

Bead: `eventing-scala-9gj.4.2`

## 1. Boundary row DTOs and strict `SqliteRowCodec`

- [ ] 1.1 Implement `SqliteRowCodec.scala` with internal `ProposedEventRow`, `EventRow`, and
  `SnapshotRow` DTOs, strict RFC 8259 persistable `Payload.Json` validation (rejecting non-JSON
  `Structure.Value` leaves, non-finite decimals, lone UTF-16 surrogates, and excessive depth/size
  with `EventStoreError.CodecError`), lossless `Payload.Binary` BLOB encoding/decoding (including
  empty `Chunk.empty`), and `EventMetadata` JSON object encoding/decoding.
- [ ] 1.2 Add `SqliteRowCodecTest.scala` verifying JSON and binary round-trips (including empty
  binary payload and `> 2^53 - 1` 64-bit integers), metadata round-trips, non-persistable JSON
  `CodecError` cases, and corrupt-row `StorageError` decoding across JVM, Scala.js, and Scala
  Native.

## 2. `SqliteEventStore`, `SqliteCheckpointStore`, and `SqliteSnapshotStore`

- [ ] 2.1 Implement `SqliteEventStore.scala` (`append` in `BEGIN IMMEDIATE` with pre-tx intra-batch
  `EventId` check, `ExpectedVersion`, positional idempotent `EventId`-slice retry, `StreamType`
  consistency, empty-batch fast path, `INSERT ... RETURNING global_position`, structured
  `SqlServerConstraintViolationException` `sqlState == "23505"` normalization without message
  parsing; `readStream`, `readAll`, `streamVersion`).
- [ ] 2.2 Implement `SqliteCheckpointStore.scala` and `SqliteSnapshotStore.scala` with atomic
  `BEGIN IMMEDIATE` upserts and expose `eventStore`, `checkpointStore`, and `snapshotStore` on
  `SqliteDatabase`.
- [ ] 2.3 Add `SqliteEventStoreTest.scala` covering atomic rollback, monotonic `GlobalPosition`
  across rollbacks, structured unique-constraint normalization (intra-batch, cross-stream,
  same-stream, stale conflict), idempotent retry and `StreamType` mismatch, Forward/Backward
  pagination, `readAll` `StreamType` filtering, file-backed WAL reopen durability for events,
  checkpoints, and JSON/binary snapshots, and post-close `StorageError` across all three stores.

## 3. Shared `EventStoreConformanceSuite` verification

- [ ] 3.1 Add `SqliteConformanceTest.scala` (with cross-platform temp-directory fixture cleanup
  for JVM, Scala.js, and Scala Native) executing all 7 shared conformance checks + aggregate
  7-fixture isolation check against BOTH in-memory AND file-backed WAL SQLite databases.
- [ ] 3.2 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`.
- [ ] 3.3 Run read-only `code-review` against `CODING_STANDARDS.md` and `port-sqlite-event-store`,
  and fix all confirmed findings before merging into `campaign/wave-d-sqlite`.
