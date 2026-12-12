# Proposal: Port `postgres-inline-projections` to `eventing-postgres`

## Why

Synchronous read-model consistency on PostgreSQL requires executing inline projection SQL updates
and transactional catch-up checkpoint updates inside the exact same PostgreSQL transaction as
`PgEventStore.append` or `PgEventStore.withTransaction`, with atomic rollback on error, panic, or
cancellation, savepoint recovery on `SQLSTATE 23505` races (preventing `SQLSTATE 25P02` aborted
transactions), deferred transactional `pg_notify` after all inline projections succeed, and strict
revocation/drain of escaped `PgTx` handles.

## What Changes

- Implement `PgTx.scala` and `PgInlineProjection.scala`:
  - `PgTx`: scoped PostgreSQL transaction handle with atomic `Open`/`Draining`/`Closed` admission
    state and per-handle `FifoGate` (matching our proven Wave D.1 `SqliteTransaction` discipline),
    supporting `execute`, `query`, `queryOne` (for `PgQuery`, `PgSql`, and `RawSql`),
    `loadCheckpoint`, `saveCheckpoint`, and `appendInTx` (explicitly forbidden inside inline
    projection hooks to prevent recursive re-entry!).
  - `PgSqlGuard`: pure `@tailrec` PostgreSQL lexer rejecting transaction-control statements
    (`BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`,
    `PREPARE TRANSACTION`, `DISCARD`, `RESET ALL`) and multi-statement `;` inside `PgTx` so hooks
    cannot escape or corrupt the enclosing transaction.
  - `PgInlineProjection` open trait (`name: ProjectionName`, `apply(tx: PgTx, events: Chunk[StoredEvent[Payload]])`)
    and companion factory `PgInlineProjection(name)(apply)`.
- Wire `withInlineProjection`, `inlineProjectionNames`, transactional `append` (with deferred
  `pg_notify` emitted inside the same transaction AFTER all inline projections succeed), and
  `withTransaction` (using savepoint `eventing_append_sp` around `appendInTx` so caught conflicts
  or duplicate `EventId` errors recover cleanly without `SQLSTATE 25P02`!).

## Capabilities

### New Capabilities

- `postgres-inline-projections`: Transactional inline projection hooks (`PgInlineProjection`) and
  typed PostgreSQL transaction handle (`PgTx`) with atomic commit/rollback, savepoint conflict
  recovery, and escaped-handle invalidation.

## Impact

- Pure `PgSqlGuardTest` runs on all 3 targets without Docker; all 8 live PostgreSQL inline
  projection & `PgTx` Gherkin acceptance scenarios are verified in Change 5
  (`port-postgres-conformance-testing`).
