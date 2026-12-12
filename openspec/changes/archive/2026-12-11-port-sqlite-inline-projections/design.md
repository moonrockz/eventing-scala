# Design: port-sqlite-inline-projections

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements
`SqliteTransaction`, `SqliteInlineProjection`, `SqliteInlineProjectionFn`, and `inline_projection`
in `pkgs/eventing-sqlite/inline_projection.mbt`, runs hooks in `SqliteEventStore::append_impl`,
and verifies end-to-end SQLite guarantees via 5 Gherkin `.feature` files (14 total scenarios) under
`tests/sqlite-acceptance/features/`.

Empirically verified `kyo-sql-sqlite` `1.0.0-RC7` constraints addressed by this design:
- Raw hook SQL like `"COMMIT"`, `"END TRANSACTION"`, or `"ROLLBACK"` breaks the active SQLite
  transaction and leaves subsequent hook writes autocommitted if not blocked before SQLite runs
  them.
- A bare `AtomicBoolean` check without an admission/drain gate allows a child fiber spawned by hook
  A to pass the check, suspend, and execute SQL during hook B or after commit.
- Propagating a hook panic *through* `useIndependentConnection` discards the sole `:memory:`
  connection; capturing the outcome as `Result` *inside* the lease after rolling back preserves the
  session and re-raises the original panic cleanly.
- In Scala 3.9, `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty)`
  alone does NOT allow bare `db.eventStore`; both `def eventStore: SqliteEventStore` AND
  `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty): SqliteEventStore`
  are required so bare `db.eventStore`, `db.eventStore()`, and `db.eventStore(Chunk(...))` all
  compile.

## Goals / Non-Goals

### Goals

- Port all 4 requirements of `sqlite-inline-projections` into `eventing-sqlite` across JVM,
  Scala.js (Node.js), and Scala Native.
- Block transaction-control and multi-statement SQL inside `SqliteTransaction` via a pure SQL lexer
  (`SqliteSqlGuard`) before SQLite executes it.
- Enforce deterministic per-hook handle revocation AND in-flight statement draining via an atomic
  `TxGate` before starting the next hook, committing, or rolling back.
- Guarantee uninterruptible rollback and handle cleanup before releasing `FifoGate` on abort,
  panic, or caller interruption, preserving `:memory:` sessions and pragmas.
- Map all 14 source scenarios from `tests/sqlite-acceptance/features/*.feature` to named `kyo-test`
  tests across JVM, Scala.js (Node.js), and Scala Native.

### Non-Goals

- Exposing standalone transaction-control methods (`begin`, `commit`, `rollback`, `savepoint`) on
  `SqliteTransaction`.
- Supporting re-entrant calls to outer `SqliteDatabase` / store methods from inside
  `SqliteInlineProjection.apply` (hooks MUST use the provided `SqliteTransaction`; calling outer
  methods while holding the non-reentrant `FifoGate` deadlocks, documented clearly in Scaladoc).

## Decisions

### D1 (`Call`): SQL transaction-control guard (`SqliteSqlGuard`) before SQLite execution

- Before executing any statement via `SqliteTransaction.execute`, `query`, or `queryOne`, run pure
  `@tailrec` `SqliteSqlGuard.validate(sql: String): Either[EventStoreError, Unit]`:
  - Lexes SQLite tokens accurately across `--` line comments, `/* ... */` block comments, `'...'`
    single-quoted strings (with `''` escapes), `"..."` double-quoted identifiers, `[...]` bracketed
    identifiers, and `` `...` `` backtick identifiers.
  - Rejects empty / comment-only SQL and multi-statement SQL (any token following a `;`) with
    `EventStoreError.StorageError`.
  - Rejects leading transaction/session-lifecycle keywords: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`,
    `SAVEPOINT`, `RELEASE`, `ATTACH`, `DETACH`, `VACUUM`, `PRAGMA` with
    `EventStoreError.StorageError`.
  - Rejects `OR ROLLBACK` and `ON CONFLICT ROLLBACK` clauses anywhere in the token stream (preventing
    implicit statement-level rollback from terminating the enclosing `BEGIN IMMEDIATE` transaction)
    with `EventStoreError.StorageError`.
- Because validation runs BEFORE SQLite receives the SQL string, forbidden statements never alter
  the active transaction; if a hook catches the `StorageError`, the enclosing transaction remains
  100% intact, and if the hook propagates it, the enclosing transaction rolls back cleanly.

### D2 (`Call`): Per-hook atomic admission, serialization, and drain gate (`SqliteTransaction`)

- Each hook invocation receives a fresh `SqliteTransaction` backed by:
  - `txState: AtomicRef[TxState]` where `enum TxState`:
    - `case Open(inFlight: Int)`
    - `case Draining(inFlight: Int, drained: Promise[Nothing, Unit])`
    - `case Closed`
  - `txGate: FifoGate` serializing any concurrent child fibers operating on the same `tx` handle.
- On `tx.execute` / `tx.query` / `tx.queryOne`:
  1. Run `SqliteSqlGuard.validate(sql)` (pure).
  2. Atomically attempt admission on `txState`: if `Open(n)` and `!dbClosed.get`, transition to
     `Open(n + 1)`; otherwise immediately abort with
     `EventStoreError.StorageError("SQLite transaction is no longer active")`.
  3. Inside `Async.uninterruptible` exit tracking (guaranteed `releaseSlot` decrementing `inFlight`
     and completing `drained` when `Draining(1, p) -> Closed`), acquire `txGate`, re-verify
     `!dbClosed.get` (since `TxState.Closed` is unreachable while an admitted slot is held) before
     driver access, and execute on `conn` via `conn.extendedExecute` / `conn.extendedQuery`
     (catching `SqlException` into `EventStoreError.StorageError` without escaping the outer
     `useIndependentConnection` lease!).
- When `projection.apply(tx, recordedEvents)` exits (on success, typed `Abort[EventStoreError]`,
  panic, or fiber interruption):
  - `SqliteEventStore` executes `tx.revokeAndDrain` inside `Async.uninterruptible`:
    - Atomically transitions `Open(0) -> Closed`, or `Open(n) -> Draining(n, p)` (for `n > 0`) and
      awaits `p.get` until every already-admitted statement finishes!
    - Only AFTER `revokeAndDrain` completes does execution proceed to hook B, `COMMIT`, or
      `ROLLBACK`!

### D3 (`Call`): Transaction supervision for aborts, panics, and caller interruption

- Inside `SqliteDatabase.withImmediateTransaction`:
  - `FifoGate` ownership and `useIndependentConnection` span the entire transaction.
  - The hook loop runs inside a supervised outcome capture:
    - Normal `Commit(value)` -> execute `conn.commitTransaction` inside `Async.uninterruptible`.
      (Documented irreversibility boundary: once `commitTransaction` succeeds, caller interruption
      cannot undo committed rows; callers recover via positional idempotent retry.)
    - Typed `Abort[EventStoreError]`, unexpected `Result.Panic(throwable)`, or caller fiber
      interruption -> inside `Async.uninterruptible`:
      1. `tx.revokeAndDrain` finishes.
      2. `conn.rollbackTransaction` runs and clears the open transaction cleanly (if rollback itself
         fails on `:memory:`, mark the database closed/terminal so a broken session is never reused).
      3. Return the captured `Result` (`Result.fail(err)` or `Result.panic(throwable)`) cleanly OUT
         of `useIndependentConnection` so `SqlConnectionPool` keeps the healthy `:memory:`
         connection alive!
      4. Release `FifoGate` ONLY AFTER rollback completes.
      5. Re-propagate the captured `EventStoreError` or original panic (`Result.Panic`) to the
         caller!

### D4 (`Call`): Public API overloads & `SqliteInlineProjection` factory

- Open trait and functional factory:
  ```scala
  trait SqliteInlineProjection:
    def apply(
        tx: SqliteTransaction,
        events: Chunk[StoredEvent[Payload]]
    ): Unit < (Async & Abort[EventStoreError])

  object SqliteInlineProjection:
    def apply(
        fn: (SqliteTransaction, Chunk[StoredEvent[Payload]]) => Unit < (Async & Abort[EventStoreError])
    ): SqliteInlineProjection = ...
  ```
- On `SqliteDatabase` (supporting bare `db.eventStore`, `db.eventStore()`, and
  `db.eventStore(Chunk(...))` in Scala 3.9):
  - `def eventStore: SqliteEventStore`
  - `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty): SqliteEventStore`
- On `SqliteEventStore`:
  - `def withInlineProjection(projection: SqliteInlineProjection): SqliteEventStore` (immutable,
    appends `projection` without mutating `this`).

### D5 (`Call`): Complete 14-scenario acceptance mapping from MoonBit `v0.5.0`

| Source `.feature` file | Scenarios | Scala `kyo-test` suite (JVM, JS, Native) |
| --- | --- | --- |
| `sqlite_inline_projections.feature` | 5 (ordered A+B commit, failing B rollback, conflict & empty batch skip, idempotent retry skips hook, escaped `SqliteTransaction` handle fails) | `SqliteInlineProjectionAcceptanceTest` |
| `sqlite_concurrency_serialization.feature` | 2 (yielding inline hook serializes concurrent read, query, append B, checkpoint, snapshot in FIFO order; failing yielding hook rolls back without exposing uncommitted rows) | `SqliteConcurrencyAcceptanceTest` |
| `sqlite_connection_and_errors.feature` | 3 (in-memory pragmas, unique-constraint normalization across intra-batch/cross-stream/same-stream/stale conflict, idempotent close + post-close `StorageError`) | `SqliteConnectionAndErrorsAcceptanceTest` |
| `sqlite_native_wal_durability.feature` | 3 (WAL + DELETE pragmas, WAL file reopen durability across events/checkpoints/JSON+binary snapshots/inline balance, legacy `user_version = 2` non-modifying rejection) | `SqliteFileDurabilityAcceptanceTest` (all 3 targets!) |
| `sqlite_js_storage_guard.feature` | 1 (JS file-backed WAL & DELETE rejected when target lacks filesystem/FFI) | Substituted + covered in `SqliteDatabaseTest` (public `SqliteDatabase.open` with injected unsupported backend rejects both WAL and DELETE with `UnsupportedTargetStorage("js", _)`, while real Node.js runs WAL & DELETE in `SqliteFileDurabilityAcceptanceTest`) |

## Differences from the source

| Area | MoonBit `v0.5.0` source | Scala (`eventing-scala`) | Reason | Kind |
| --- | --- | --- | --- | --- |
| `SqliteTransaction` methods | Synchronous `execute`/`query`/`query_one` taking `ReadOnlyArray[@moondb.Value]` returning `Int64`/`ReadOnlyArray[@moondb.Row]`/`@moondb.Row?` | Effectful `execute`/`query`/`queryOne` returning `< (Async & Abort[EventStoreError])`, taking `Chunk[SqliteValue]` and returning `Long`/`Chunk[SqlRow]`/`Maybe[SqlRow]` | `kyo-sql-sqlite` executes queries under `Async` and returns immutable `kyo.SqlRow` | `Call` |
| `SqliteTransaction` SQL guard & drain | Plain `active: Bool` flag; passes arbitrary SQL directly to SQLite | Pure SQL lexer (`SqliteSqlGuard`) blocking transaction-control (`BEGIN`/`COMMIT`/`END`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`/`OR ROLLBACK`/multi-statement/`PRAGMA`/`ATTACH`/`DETACH`/`VACUUM`) + atomic `TxGate` draining in-flight calls on exit | Prevents hooks or spawned child fibers from breaking transaction atomicity or leaking into hook B / post-commit | `Call` |
| Functional projection constructor | Public `struct SqliteInlineProjectionFn` + free function `inline_projection(fn)` | `SqliteInlineProjection.apply(fn)` companion factory (hiding private anonymous/final wrapper) | Idiomatic Scala 3 companion factory; avoids exposing redundant wrapper type | `Call` |
| `SqliteDatabase.eventStore` registration | Single `event_store(inline_projections? = [])` with optional labeled argument | Overloaded `def eventStore: SqliteEventStore` + `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty): SqliteEventStore` | Scala 3.9 requires a parameterless overload for bare `db.eventStore` | `Call` |
| JS file-storage acceptance scenario | `sqlite_js_storage_guard.feature` rejects file WAL/DELETE on `js` | Node.js Scala.js runs full file-backed WAL & DELETE acceptance (`SqliteFileDurabilityAcceptanceTest`), while public `open` with an unsupported backend tests WAL/DELETE `UnsupportedTargetStorage("js", _)` rejection | Owner decision to support JVM, Node.js Scala.js (`koffi 2.16.4`), and Scala Native with `kyo-sql-sqlite` | `Owner` |

## Risks / Trade-offs

- **SQL lexer strictness in `SqliteSqlGuard`**: Blocking `PRAGMA`, `ATTACH`, `DETACH`, `VACUUM`,
  multi-statement `;`, transaction keywords, and `OR ROLLBACK` keeps read-model DML (`INSERT`,
  `UPDATE`, `DELETE`, `SELECT`, `WITH ...`, `CREATE TABLE IF NOT EXISTS ...`) working cleanly
  while preventing transaction escapes without requiring a custom SQLite authorizer fork of Kyo.
- **External side effects in hooks**: Exactly-once guarantees apply to SQLite state within the
  committed batch and its recognized idempotent retries; external non-SQLite side effects inside a
  hook that later rolls back cannot be rolled back by SQLite.

## Testing Strategy

All tests use `kyo-test` (`Test`) and execute on JVM, Scala.js (Node.js), and Scala Native:
1. `SqliteInlineProjectionAcceptanceTest`:
   - All 5 scenarios from `sqlite_inline_projections.feature`, plus WAL file reopen durability of
     inline read models and `withInlineProjection` immutability.
   - Forbidden transaction-control SQL tests (`COMMIT`, `END TRANSACTION`, `ROLLBACK`, `BEGIN`,
     `SAVEPOINT`, `OR ROLLBACK`, multi-statement `;`) proving zero events or read-model writes
     persist (including when the hook catches the error and returns normally or re-raises).
   - Escaped & background-fiber `SqliteTransaction` drain tests using `Latch` (child queued before
     revocation, statement in flight during exit, calls after success/abort/panic/interruption).
   - Two-hook panic test: hook A writes a read-model row, hook B throws an unexpected panic ->
     asserts original panic propagates, events & hook A's write roll back, and pre-existing
     `:memory:` data + pragmas survive!
   - Interrupted yielding hook test: pauses hook A, interrupts caller fiber, verifies waiting read
     and `close` remain queued until rollback finishes, pre-existing data survives, failed batch is
     absent, handle is revoked, and next append succeeds.
   - Exhaustive skip-path test with a counted hook across: matching & stale empty batch,
     `ConcurrencyConflict`, intra-batch duplicate, cross-stream & same-stream duplicate (with a
     valid event before the bad event), `InvalidStream`, `CodecError` (with a valid event before
     the bad event), and `NoStream`/`Exact` idempotent retries after advancing the clock.
2. `SqliteConcurrencyAcceptanceTest`: both scenarios from `sqlite_concurrency_serialization.feature`
   using Kyo `Latch` barriers verifying observable database/gate acquisition order (FIFO) and zero
   uncommitted visibility on rollback.
3. `SqliteConnectionAndErrorsAcceptanceTest` & `SqliteFileDurabilityAcceptanceTest`: all 6
   scenarios from `sqlite_connection_and_errors.feature` and `sqlite_native_wal_durability.feature`
   across JVM, Scala.js (Node.js), and Scala Native.
