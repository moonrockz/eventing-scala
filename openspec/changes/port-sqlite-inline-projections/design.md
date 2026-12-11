# Design: port-sqlite-inline-projections

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements
`SqliteTransaction`, `SqliteInlineProjection`, `SqliteInlineProjectionFn`, and `inline_projection`
in `pkgs/eventing-sqlite/inline_projection.mbt`, and executes them in `SqliteEventStore::append_impl`
(`pkgs/eventing-sqlite/event_store.mbt:377-381`) while holding the exclusive FIFO connection gate
and active `BEGIN IMMEDIATE` transaction.

It also verifies end-to-end SQLite guarantees via 5 Gherkin acceptance feature files under
`tests/sqlite-acceptance/features/`.

## Goals / Non-Goals

### Goals

- Port all 4 requirements of `sqlite-inline-projections` into `eventing-sqlite` across JVM,
  Scala.js (Node.js), and Scala Native.
- Guarantee single-transaction ACID atomicity across event inserts and all registered inline
  projection hooks, including async yielding hooks and concurrent callers sharing the same
  `SqliteDatabase`.
- Invalidate every `SqliteTransaction` handle unconditionally when its `apply` invocation returns,
  aborts, or is interrupted, so escaped handles always abort with `EventStoreError.StorageError`.
- Port all acceptance scenarios from MoonBit `v0.5.0`'s `tests/sqlite-acceptance/features/` into
  `kyo-test` acceptance suites running on JVM, Scala.js (Node.js), and Scala Native.

### Non-Goals

- Standalone SQLite transaction-control methods (`begin`, `commit`, `rollback`, `savepoint`) on
  `SqliteTransaction` (deliberately omitted by design).
- Re-entrant calls to outer `SqliteDatabase`, `SqliteEventStore`, `SqliteCheckpointStore`, or
  `SqliteSnapshotStore` from inside `SqliteInlineProjection.apply` (hooks MUST use the provided
  `SqliteTransaction` handle; calling outer database methods while holding the non-reentrant FIFO
  gate would deadlock, documented clearly in Scaladoc just like MoonBit).

## Decisions

### D1 (`Call`): Scoped `SqliteTransaction` backed by `AtomicBoolean` liveness guard

- `final class SqliteTransaction private[sqlite] (conn: kyo.db.Connection, dbClosed: AtomicBoolean, active: AtomicBoolean)`:
  - Exposes ONLY:
    - `def execute(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Long < (Async & Abort[EventStoreError])`
    - `def query(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Chunk[SqlRow] < (Async & Abort[EventStoreError])`
    - `def queryOne(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Maybe[SqlRow] < (Async & Abort[EventStoreError])`
  - Every method checks `active.get` AND `!dbClosed.get` first; if inactive or closed, aborts
    immediately with `EventStoreError.StorageError("SQLite transaction is no longer active")`.
  - Executes directly on `conn` (`conn.extendedExecute` / `conn.extendedQuery`) using the same
    `SqliteValue.toBoundValues` helper as `SqliteDatabase` (never re-acquiring `SqliteDatabase`'s
    outer `gate`!).
  - Notice that unlike MoonBit (where `SqliteTransaction::execute`/`query` are synchronous), Kyo's
    `kyo.db.Connection` methods run under `Async`, so `SqliteTransaction`'s methods return
    `< (Async & Abort[EventStoreError])` cleanly composing inside `SqliteInlineProjection.apply`.
- In `SqliteEventStore.append`, each hook in `inlineProjections` runs sequentially via a recursive
  Kyo helper:
  1. Allocate a fresh `active <- AtomicBoolean.init(true)` and `tx = new SqliteTransaction(conn, db.closedFlag, active)`.
  2. Run `projection.apply(tx, recordedEvents)` inside `Scope.run` / `Scope.ensure(active.set(false))`
     (or `Abort.run` + `Async.mask` finalizer) so `active.set(false)` runs unconditionally on normal
     return, typed `Abort[EventStoreError]`, panic, OR fiber interruption!
  3. On any failure from any hook, `withImmediateTransaction` rolls back the enclosing
     `BEGIN IMMEDIATE` transaction before releasing `gate` and propagates the hook's typed
     `EventStoreError`.

### D2 (`Call`): `SqliteInlineProjection` open trait and functional factory

- Match MoonBit's ergonomics cleanly in Scala 3:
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
- On `SqliteDatabase`:
  - `def eventStore(inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty): SqliteEventStore`
  - Keep a zero-arg overload or default parameter (`inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty`)
    so existing `db.eventStore` / `db.eventStore()` call sites stay clean and idiomatic.
- On `SqliteEventStore`:
  - `def withInlineProjection(projection: SqliteInlineProjection): SqliteEventStore` returns a new
    immutable `SqliteEventStore` with `projection` appended to `inlineProjections` (leaving `this`
    unchanged).

### D3 (`Call`): Complete acceptance feature mapping from MoonBit `v0.5.0`

Every scenario across all 5 MoonBit `tests/sqlite-acceptance/features/*.feature` files maps 1-to-1
into `kyo-test` acceptance suites under `modules/sqlite/src/test/scala/moonrockz/eventing/sqlite/`:

| Source `.feature` file | Scenarios | Scala acceptance suite |
| --- | --- | --- |
| `sqlite_inline_projections.feature` | 5 scenarios (ordered A+B commit, failing B rollback, conflict & empty batch skip, idempotent retry skips hook, escaped `SqliteTransaction` handle fails) | `SqliteInlineProjectionAcceptanceTest` (JVM, JS, Native) |
| `sqlite_concurrency_serialization.feature` | 2 scenarios (yielding inline hook serializes concurrent read, query, append B, checkpoint, snapshot in FIFO order; failing yielding hook rolls back without exposing uncommitted rows) | `SqliteConcurrencyAcceptanceTest` (JVM, JS, Native) |
| `sqlite_connection_and_errors.feature` | 3 scenarios (in-memory pragmas, unique-constraint normalization across intra-batch/cross-stream/same-stream/stale conflict, idempotent close + post-close `StorageError`) | `SqliteConnectionAndErrorsAcceptanceTest` (JVM, JS, Native) |
| `sqlite_native_wal_durability.feature` | 3 scenarios (WAL + DELETE pragmas, WAL file reopen durability across events/checkpoints/JSON+binary snapshots/inline balance, legacy `user_version = 2` non-modifying rejection) | `SqliteFileDurabilityAcceptanceTest` (runs on ALL 3 targets: JVM, JS/Node, Native!) |
| `sqlite_js_storage_guard.feature` | 1 scenario (MoonBit JS rejected file paths without VFS) | Documented parity difference in `port-sqlite-connection-schema` D1: Node.js Scala.js supports file-backed WAL & DELETE natively via `kyo-sql-sqlite` + `koffi`, while `FfiLoadError.Unsupported` (browser/no-Node) maps to `SqliteOpenError.UnsupportedTargetStorage("js", _)`, tested in `SqliteDatabaseTest` |

## Risks / Trade-offs

- **Hook executing raw transaction SQL (`COMMIT` / `ROLLBACK`) through `SqliteTransaction.execute`**:
  `SqliteTransaction` does not expose `commit`/`rollback` methods, matching MoonBit's scoped handle
  design. If a caller intentionally passes raw SQL `"ROLLBACK"` through `execute`, SQLite terminates
  the transaction and the enclosing `commitTransaction` fails cleanly with
  `EventStoreError.StorageError` without leaking the outer FIFO gate.
- **Async yielding inside `SqliteInlineProjection.apply` + fiber interruption**:
  Using `Scope.ensure(active.set(false))` plus `withImmediateTransaction`'s uninterruptible rollback
  finalizer guarantees that even if the calling fiber is interrupted mid-hook, `tx` is invalidated,
  the SQLite transaction is rolled back, and `gate` is released cleanly without deadlocking waiters.

## Testing Strategy

All tests use `kyo-test` (`Test`) and execute on JVM, Scala.js (Node.js), and Scala Native:
1. `SqliteInlineProjectionAcceptanceTest`: all 5 scenarios from `sqlite_inline_projections.feature`,
   plus file-backed WAL reopen verification confirming inline read-model rows persist atomically
   with events, plus `withInlineProjection` immutability (original store unaffected).
2. `SqliteConcurrencyAcceptanceTest`: both FIFO concurrency scenarios from
   `sqlite_concurrency_serialization.feature` using `kyo.Latch` / `kyo.Async.sleep` / `Fiber.init`
   to deterministically pause append A inside its inline projection hook while concurrent read,
   `db.query`, append B, checkpoint save, and snapshot save queue up, verifying exact FIFO
   completion and zero uncommitted visibility on rollback.
3. `SqliteConnectionAndErrorsAcceptanceTest` & `SqliteFileDurabilityAcceptanceTest`: all 6
   remaining scenarios from `sqlite_connection_and_errors.feature` and
   `sqlite_native_wal_durability.feature` across JVM, Scala.js (Node.js), and Scala Native.
