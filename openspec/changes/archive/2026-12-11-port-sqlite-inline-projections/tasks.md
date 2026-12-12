# Tasks

Bead: `eventing-scala-9gj.4.3`

## 1. `SqliteSqlGuard`, `SqliteTransaction`, and `SqliteInlineProjection`

- [x] 1.1 Implement pure `@tailrec` `SqliteSqlGuard` (SQLite lexer rejecting multi-statement `;`,
  leading `BEGIN`/`COMMIT`/`END`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`/`ATTACH`/`DETACH`/`VACUUM`/
  `PRAGMA`, and `OR ROLLBACK` / `ON CONFLICT ROLLBACK` clauses before SQLite execution) in
  `modules/sqlite/src/main/scala/moonrockz/eventing/sqlite/SqliteSqlGuard.scala`.
- [x] 1.2 Implement `SqliteTransaction` (per-hook atomic admission/drain `TxState`, per-handle
  `FifoGate`, `execute`/`query`/`queryOne`, uninterruptible `revokeAndDrain`) and
  `SqliteInlineProjection` open trait + `SqliteInlineProjection.apply` companion factory in
  `modules/sqlite/src/main/scala/moonrockz/eventing/sqlite/SqliteInlineProjection.scala`.
- [x] 1.3 Add `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty): SqliteEventStore`
  alongside parameterless `def eventStore: SqliteEventStore` on `SqliteDatabase`, add immutable
  `SqliteEventStore.withInlineProjection`, and execute hooks in registration order inside
  `SqliteEventStore.append`'s `BEGIN IMMEDIATE` transaction after all inserts with supervised
  uninterruptible `revokeAndDrain` + rollback on abort, panic, or caller interruption (preserving
  the `:memory:` session and original error/panic).

## 2. Ported SQLite acceptance suites (14/14 source scenarios + adversarial edge cases)

- [x] 2.1 Add `SqliteInlineProjectionAcceptanceTest.scala` covering all 5 scenarios from
  `sqlite_inline_projections.feature`, WAL reopen persistence, `withInlineProjection` immutability,
  `SqliteSqlGuard` forbidden SQL tests (`COMMIT`/`END`/`ROLLBACK`/`OR ROLLBACK`/multi-statement),
  latch-driven background-fiber escape & drain tests, two-hook panic rollback preserving `:memory:`
  session & original panic, interrupted yielding hook rollback before gate release, and counted-hook
  skip verification across every skip path (empty batches, conflicts, intra/cross/same-stream
  duplicates, `InvalidStream`, `CodecError`, and `NoStream`/`Exact` retries).
- [x] 2.2 Add `SqliteConcurrencyAcceptanceTest.scala` covering both FIFO serialization and
  rollback-isolation scenarios from `sqlite_concurrency_serialization.feature` using Kyo `Latch`
  barriers verifying gate/database acquisition order across JVM, Scala.js, and Scala Native.
- [x] 2.3 Add `SqliteConnectionAndErrorsAcceptanceTest.scala` and
  `SqliteFileDurabilityAcceptanceTest.scala` covering all 6 scenarios from
  `sqlite_connection_and_errors.feature` and `sqlite_native_wal_durability.feature` across JVM,
  Scala.js (Node.js), and Scala Native.

## 3. Verification and review

- [x] 3.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`.
- [x] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-sqlite-inline-projections`, and fix all confirmed findings before merging into
  `campaign/wave-d-sqlite`.
