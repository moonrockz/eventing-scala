# Design: `port-postgres-inline-projections`

## Architecture

### 1. `PgSqlGuard` (`PgSqlGuard.scala`)
- Pure `@tailrec` PostgreSQL lexer applied uniformly to every SQL overload on `PgTx` (`PgQuery`,
  `PgSql`, `RawSql`) on the exact native SQL text sent on the wire:
  - Rejects leading UTF-8 BOM (`\uFEFF`) deterministically (PostgreSQL rejects a literal leading
    BOM on the wire).
  - Scans `-- ...` line comments terminating at CR (`\r`) OR LF (`\n`).
  - Scans nested `/* /* ... */ */` block comments.
  - Scans full unquoted identifiers (including `$` inside identifiers like `foo$tag$` so they are
    NOT misread as dollar quotes).
  - Scans `$$...$$` and case-sensitive Unicode `$tag$...$tag$` dollar-quoted literals per
    PostgreSQL lexical rules.
  - Scans ordinary `'...'` (`''`), `E'...'`/`e'...'` (`\'`, `\\`, `''`), and double-quoted
    identifiers `"..."` (`""`); transactions enforce `SET LOCAL standard_conforming_strings = on`
    on the connection so ordinary string parsing matches PostgreSQL unconditionally.
  - Rejects empty or comment-only SQL, leading `;`, and multi-statement `;` (single optional
    trailing `;` stripped or rejected consistently).
  - Rejects transaction, prepared-statement, anonymous-block, and session-control leading
    statements: `BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`,
    `PREPARE` (including `PREPARE TRANSACTION`), `EXECUTE`, `DEALLOCATE`, `DO`, `COMMIT PREPARED`,
    `ROLLBACK PREPARED`, `DISCARD`, `RESET`, and `SET` (`SET TRANSACTION`, `SET SESSION`,
    `SET LOCAL`, and session GUC changes, preventing hooks from altering
    `standard_conforming_strings`, `array_nulls`, or transaction state).

### 2. Transaction Owner (`useIndependentConnection` Lease, NOT `client.transaction`)
- Empirical probes on `kyo-sql-postgres` `1.0.0-RC7` proved three blockers in `SqlClient.transaction`:
  1. `client.transaction` takes a fiber-local body `A < S` with no `SqlTransaction` handle.
  2. `SqlClient.transaction` sets a sticky failure flag on statement error that blocks routed
     manual `ROLLBACK TO SAVEPOINT` after `23505`.
  3. Interrupting a nested `client.transaction` can leave writes in the parent transaction or
     desynchronize wire framing (`SqlConnectionUnexpectedMessageException`).
- Therefore, `PgEventStore` owns transactions explicitly using `pool.withIndependentConnection`
  (`client.useIndependentConnection { (conn: kyo.db.Connection) => ... }`):
  1. Calls `conn.beginTransaction`, followed by
     `SET LOCAL standard_conforming_strings = on` and `SET LOCAL array_nulls = on`.
  2. Tracks `rollbackOnly: AtomicBoolean` on the transaction session. Any unrecovered statement
     failure, serialization/deadlock error (`40001`/`40P01`), or interrupted operation marks
     `rollbackOnly = true`.
  3. On normal completion when `rollbackOnly == false`, calls `conn.commitTransaction`. When
     `rollbackOnly == true` (or on any `Abort`, `Panic`, or interruption), NEVER calls
     `conn.commitTransaction` (since raw PostgreSQL `COMMIT` on an aborted transaction returns
     success with a `ROLLBACK` command tag) and instead executes uninterruptible
     `conn.rollbackTransaction`.
  4. If interruption leaves a wire exchange in flight, stops admission immediately and lets the
     `useIndependentConnection` lease cancel, drain, and roll back or discard the connection.
  5. If rollback or cleanup fails after an earlier failure, preserves and re-raises the original
     failure.

### 3. Connection-Wide Admission, `PgTx`, and `PgInlineProjection` (`PgTx.scala`, `PgInlineProjection.scala`)
- Every transaction session owns one connection-wide admission controller (`TxSession`) plus one
  per-handle `PgTx` view (`Open(inFlight)` -> `Draining(inFlight, drained)` -> `Closed`):
  - A `PgTx` handle can serve multiple sequential operations while open, then closes permanently on
    exit (`revokeAndDrain`).
  - When `appendInTx` runs on a parent `PgTx`, `TxSession` transfers exclusive connection ownership
    to `appendInTx` across its savepoint, inline hook execution, hook drain, and cleanup. Any call
    attempted through a captured parent `PgTx` while `appendInTx` or a child hook owns the
    connection fails promptly with `EventStoreError.StorageError` instead of interleaving SQL.
  - Inside an inline projection hook, the child `PgTx` has `allowAppendInTx = false` so recursive
    `appendInTx` aborts immediately with `EventStoreError.StorageError`.
- Operations on `PgTx` (all checked by `PgSqlGuard` and executed via `conn.extendedQuery` /
  `conn.extendedExecute` with native `$n` and JSONB `?`/`?|`/`?&`):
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

### 4. Full Savepoint Boundary and Deferred `pg_notify` (`PgEventStore.scala`)
- **No-hook `append` path**: invokes `append_events` passing the configured `notifyChannel` so
  PostgreSQL queues `pg_notify` inside `append_events` and delivers it only on commit.
- **Store-owned transactional `append` (`inlineProjections.nonEmpty`)**:
  - Opens an owned `useIndependentConnection` transaction (`StoreOwnedTx`).
  - Calls `append_events` with `p_notify_channel = NULL` (suppressing immediate notify).
  - On `SQLSTATE 23505` / `40001` / `40P01`: rolls back cleanly before post-conflict inspection or
    retry (up to 8 attempts for `ExpectedVersion.Any` or fresh-transaction `40001`/`40P01`).
  - On `'ok'` with non-empty `recordedEvents`: runs each `PgInlineProjection` sequentially, each
    with its own child `PgTx(allowAppendInTx = false)` bracketed by `revokeAndDrain`.
  - After all hooks succeed and drain: if `config.notifyChannel` is present, emits deferred
    transactional `SELECT pg_notify($1, $2)` with `EventNotification(...).toJsonString` on the same
    connection before `commitTransaction`.
  - On idempotent retry, empty batch, conflict, or failure: hooks are NOT invoked and no `pg_notify`
    is emitted.
- **Caller-owned transaction (`withTransaction` and `appendInTx`)**:
  - Acquires an owned `useIndependentConnection` transaction, exposes parent `PgTx(allowAppendInTx = true)`,
    revokes and drains on exit, and commits only if `rollbackOnly == false`.
  - `appendInTx` acquires exclusive connection ownership and opens a savepoint (`eventing_append_sp`)
    covering the **entire** append pipeline: `append_events` execution, result decoding, all
    registered inline hooks and their drain, and deferred `pg_notify` (using `append_events`
    notification directly when no hooks are registered, or deferred `pg_notify` after hooks succeed
    when hooks are registered).
  - On recoverable failure (`SQLSTATE 23505` or a typed `EventStoreError` from an inline hook),
    confirms `conn.rollbackToSavepoint("eventing_append_sp")` AND
    `conn.releaseSavepoint("eventing_append_sp")` before conflict inspection, `ExpectedVersion.Any`
    retry, or returning the typed error to the caller — so a caller that catches a hook failure and
    commits an unrelated write NEVER persists the failed append, earlier hook writes, or `pg_notify`.
  - On `SQLSTATE 40001` or `40P01` inside `appendInTx`, marks the enclosing transaction
    `rollbackOnly = true` (per PostgreSQL MVCC serialization-failure semantics) and returns the
    typed error so the outer caller can replay the whole transaction cleanly.

## Decisions

- **Explicit `useIndependentConnection` transaction owner (`Call`)**: Avoids Kyo RC7's sticky
  `SqlClient.transaction` failure flag and nested-transaction interruption hazards while preserving
  typed `Abort[EventStoreError]` rollback, deterministic `rollbackOnly` gating, and clean lease
  cancellation/drain on interruption.
- **Full `appendInTx` savepoint through `pg_notify` (`Call`)**: Matches MoonBit `v0.5.0`
  `event_store.mbt:1184` so catching a failed inline hook inside `withTransaction` rolls back the
  append, all prior hook writes, and any queued notification cleanly without poisoning the outer
  transaction.
- **Connection-wide admission control + per-handle revocation (`Call`)**: Prevents captured parent
  `PgTx` handles from interleaving queries while `appendInTx` or a child inline hook owns the
  connection, while draining background child fibers uninterruptibly on handle exit.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Transaction management | Raw SQL `BEGIN`/`COMMIT`/`ROLLBACK` on `@moonpostgres.PgConn` | `useIndependentConnection` + `kyo.db.Connection` transaction and savepoint methods with explicit `rollbackOnly` | `Call` — avoids Kyo RC7 `SqlClient.transaction` sticky failure flag and nested interruption bugs |
| SQL guard inside `PgTx` | Validates `PgTx` active flag only | Pure `PgSqlGuard` enforcing PostgreSQL lexical rules, BOM rejection, and transaction/session control denylist on every SQL overload | `Call` — defense-in-depth parity with Wave D.1 `SqliteTransaction` |
| Connection admission | Single-threaded cooperative task check | Connection-wide exclusive ownership for `appendInTx` + per-handle `Open`/`Draining`/`Closed` state and uninterruptible `revokeAndDrain` | `Call` — multi-threaded JVM and concurrent Kyo fiber safety |
| `PgTx.execute` return type | `@moondb.ExecResult` | `Long` (affected row count from `kyo.db.Connection.extendedExecute`) | `Call` — matches `kyo-sql` and `SqliteTransaction.execute` |
