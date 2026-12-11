# Tasks

Bead: `eventing-scala-9gj.4.3`

## 1. `SqliteTransaction` and `SqliteInlineProjection`

- [ ] 1.1 Implement `SqliteTransaction` (`execute`, `query`, `queryOne`, `AtomicBoolean` liveness
  guard invalidated unconditionally on return/abort/interruption, zero transaction-control methods)
  and `SqliteInlineProjection` open trait + functional factory `SqliteInlineProjection.apply` in
  `modules/sqlite/src/main/scala/moonrockz/eventing/sqlite/SqliteInlineProjection.scala`.
- [ ] 1.2 Wire `inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty` into
  `SqliteDatabase.eventStore` and immutable `SqliteEventStore.withInlineProjection`, executing
  hooks in registration order inside `SqliteEventStore.append`'s `BEGIN IMMEDIATE` transaction
  only for newly inserted non-empty batches (skipping conflicts, empty batches, and idempotent
  retries) with atomic rollback on any hook failure or interruption.

## 2. Ported SQLite acceptance suites

- [ ] 2.1 Add `SqliteInlineProjectionAcceptanceTest.scala` covering all 5 scenarios from
  `sqlite_inline_projections.feature` plus WAL file reopen persistence of inline read models and
  `withInlineProjection` immutability across JVM, Scala.js, and Scala Native.
- [ ] 2.2 Add `SqliteConcurrencyAcceptanceTest.scala` covering both FIFO serialization and
  rollback-isolation scenarios from `sqlite_concurrency_serialization.feature` using Kyo `Latch`
  and fibers across JVM, Scala.js, and Scala Native.
- [ ] 2.3 Add `SqliteConnectionAndErrorsAcceptanceTest.scala` and
  `SqliteFileDurabilityAcceptanceTest.scala` covering all scenarios from
  `sqlite_connection_and_errors.feature` and `sqlite_native_wal_durability.feature` across JVM,
  Scala.js (Node.js), and Scala Native.

## 3. Verification and review

- [ ] 3.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`.
- [ ] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-sqlite-inline-projections`, and fix all confirmed findings before merging into
  `campaign/wave-d-sqlite`.
