# Design: `port-postgres-inline-projections`

## Architecture

### 1. `PgSqlGuard` (`PgSqlGuard.scala`)
- Pure `@tailrec` PostgreSQL lexer (reusing the PostgreSQL lexing rules of `escapeJsonbOperators` —
  UTF-8 BOM `\uFEFF`, `'...'` (`''`), `E'...'` (`\'`/`\\`), `"..."` (`""`), `$$...$$` / `$tag$...$tag$`,
  `-- ...`, nested `/* ... */`) rejecting:
  - Empty / comment-only SQL
  - Leading `;` and multi-statement `;`
  - Leading transaction/session-control statements (`BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`,
    `ABORT`, `SAVEPOINT`, `RELEASE`, `PREPARE`, `DISCARD`, `RESET`, `SET TRANSACTION`,
    `SET SESSION`) before sending SQL to PostgreSQL, ensuring hooks cannot escape or terminate the
    enclosing transaction.

### 2. `PgTx` & `PgInlineProjection` (`PgTx.scala`, `PgInlineProjection.scala`)
- `PgTx` carries:
  - `conn: kyo.db.Connection` (the active transaction connection checked out from `PgPool`)
  - `layout: PgSchemaLayout`
  - `clock: EventClock`
  - `store: PgEventStore` (for `appendInTx`)
  - `allowAppendInTx: Boolean` (`true` inside `withTransaction`, `false` inside inline projection
    `apply` — calling `appendInTx` inside an inline projection immediately aborts with
    `EventStoreError.StorageError`!)
  - Atomic `TxState` (`Open(inFlight: Int)`, `Draining(inFlight: Int, drained: Promise[Unit, Any])`,
    `Closed`) + per-handle `FifoGate` (serializing any concurrent child fibers operating on the
    same `PgTx` handle, and draining uninterruptibly via `revokeAndDrain` on exit, abort, panic, or
    interruption!).
- Operations on `PgTx`:
  - `execute(query: PgQuery): Long`, `executePrepared(sql: PgSql, params: Chunk[PgParam]): Long`,
    `executeSql(sql: RawSql, params: Chunk[PgParam]): Long`
  - `query(query: PgQuery): Chunk[SqlRow]`, `queryPrepared(...)`, `querySql(...)`
  - `queryOne(query: PgQuery): Maybe[SqlRow]`, `queryOnePrepared(...)`, `queryOneSql(...)`
  - `loadCheckpoint(projection: ProjectionName): Maybe[GlobalPosition]`
  - `saveCheckpoint(projection: ProjectionName, position: GlobalPosition): Unit`
  - `appendInTx(streamId, expectedVersion, events, streamType = Maybe.empty): AppendResult`
- `PgInlineProjection`:
  - Open trait: `def name: ProjectionName` and
    `def apply(tx: PgTx, events: Chunk[StoredEvent[Payload]]): Unit < (Async & Abort[EventStoreError])`.
  - Companion factory `PgInlineProjection(name)(fn)`.

### 3. Transaction Ownership & Savepoint Recovery (`PgEventStore.scala`)
- **Store-owned transaction (`append` when `inlineProjections.nonEmpty`)**:
  - Acquires a connection from `PgPool` and runs `BEGIN` (`StoreOwnedTx`).
  - Calls `append_events` with `p_notify_channel = NULL` (suppressing immediate notify!).
  - On `SQLSTATE 23505` / `40001` / `40P01`: runs `ROLLBACK` before post-conflict inspection or
    `ExpectedVersion.Any` retry (preventing `SQLSTATE 25P02`!).
  - On `'ok'` with non-empty `recordedEvents`: runs each `PgInlineProjection` sequentially, each
    with its own fresh `PgTx(allowAppendInTx = false)` wrapped in `Scope.ensure(tx.revokeAndDrain)`.
  - After all hooks succeed: if `config.notifyChannel` is present, emits deferred transactional
    `SELECT pg_notify($1, $2)` with `EventNotification(...).toJsonString` inside the same
    transaction BEFORE `COMMIT`!
  - On any hook abort, panic, or caller interruption: revokes & drains `PgTx`, executes uninterruptible
    `ROLLBACK` (discarding events, hook writes, AND deferred `pg_notify`), and returns the healthy
    connection to `PgPool`!
- **Caller-owned transaction (`withTransaction`)**:
  - Opens a PostgreSQL transaction (`BEGIN`), creates `PgTx(allowAppendInTx = true)` with
    `Scope.ensure(tx.revokeAndDrain)`, executes callback, commits on success, or rolls back
    uninterruptibly on abort/panic/interruption (leaking zero pooled connections!).
  - Inside `appendInTx`: wraps the `append_events` call in `SAVEPOINT eventing_append_sp` /
    `RELEASE SAVEPOINT eventing_append_sp`, and on `SQLSTATE 23505` / `40001` / `40P01` executes
    `ROLLBACK TO SAVEPOINT eventing_append_sp` before inspecting conflict state or retrying
    `ExpectedVersion.Any`, so the caller's outer transaction NEVER enters `SQLSTATE 25P02`!
  - If `PgEventStore` has inline projections registered and `appendInTx` inserts new events, runs the
    inline projections on a child `PgTx(allowAppendInTx = false)` inside the same outer transaction
    and emits deferred `pg_notify` before returning!

## Decisions

- **Per-hook `PgTx` with atomic `TxState` + `revokeAndDrain` (`Call`)**: Reuses the exact proven
  revocation/draining discipline from Wave D.1 `SqliteTransaction` so escaped handles and background
  child fibers fail deterministically with `EventStoreError.StorageError` and never leak into
  subsequent hooks or post-commit connections.
- **PostgreSQL `SAVEPOINT eventing_append_sp` inside `appendInTx` (`Call`)**: Mirrors `PgTxContext.CallerOwnedTxSavepoint`
  from `moonrockz/eventing` `v0.5.0`, guaranteeing caught conflicts or duplicate `EventId` errors
  never poison the caller's outer transaction with `SQLSTATE 25P02`.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| SQL guard inside `PgTx` | Validates `PgTx` lifecycle flag only | Also runs pure `PgSqlGuard` blocking transaction-control and multi-statement SQL inside `PgTx` | `Call` — defense-in-depth parity with Wave D.1 `SqliteTransaction` |
| Child-fiber drain | Single-threaded cooperative task check | Atomic `TxState` (`Open`/`Draining`/`Closed`) + per-handle `FifoGate` + uninterruptible `revokeAndDrain` | `Call` — multi-threaded JVM & concurrent fiber safety |
| `PgTx.execute` return type | `@moondb.ExecResult` | `Long` (affected row count from `kyo-sql` `extendedExecute`) | `Call` — matches `kyo-sql` and `SqliteTransaction.execute` |
