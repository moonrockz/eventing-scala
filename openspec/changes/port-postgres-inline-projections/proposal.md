# Proposal: Port `postgres-inline-projections` to `eventing-postgres`

## Why

Porting `postgres-inline-projections` from `moonrockz/eventing` `v0.5.0`
(`1b9a565a75929469951b1a0e41ad7e5273023b37`) adds synchronous read-model consistency on PostgreSQL
by executing inline projection SQL updates and transactional catch-up checkpoint updates inside the
same PostgreSQL transaction as `PgEventStore.append` or `PgEventStore.withTransaction`, with atomic
rollback on error, panic, or cancellation, full savepoint recovery across `appendInTx` (covering
insertion, decoding, inline hooks, hook drain, and `pg_notify`), deferred transactional `pg_notify`
after all inline projections succeed, PostgreSQL SQL guard validation, and strict revocation and
drain of escaped `PgTx` handles.

## What Changes

- Implement `PgSqlGuard.scala`: pure `@tailrec` PostgreSQL lexer handling UTF-8 BOM rejection, CR
  and LF `--` comments, nested `/* /* */ */` block comments, full unquoted identifiers (including
  `$` inside identifiers), case-sensitive Unicode `$tag$...$tag$` dollar quotes, `'...'` / `E'...'`
  strings (with `SET LOCAL standard_conforming_strings = on` enforced on the connection), doubled
  `""` identifiers, rejecting empty/multi-statement SQL and transaction/session-control statements
  (`BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`, `PREPARE`,
  `DISCARD`, `RESET`, `SET TRANSACTION`, `SET SESSION`, `SET LOCAL`) across every `PgTx` overload.
- Implement `PgTx.scala` and `PgInlineProjection.scala`:
  - `PgTx`: scoped PostgreSQL transaction handle backed by an owned `useIndependentConnection`
    lease (`kyo.db.Connection`) with explicit `rollbackOnly` tracking, connection-wide admission
    control (giving `appendInTx` exclusive connection ownership while hooks execute so captured
    parent handles fail promptly), and per-handle `Open`/`Draining`/`Closed` revocation and drain.
  - Supports `execute`, `query`, `queryOne` (for `PgQuery`, `PgSql`, and `RawSql`),
    `loadCheckpoint`, `saveCheckpoint`, and `appendInTx` (forbidden inside inline projection hooks).
  - `PgInlineProjection` open trait (`name: ProjectionName`,
    `apply(tx: PgTx, events: Chunk[StoredEvent[Payload]])`) and companion factory.
- Wire `withInlineProjection`, `inlineProjectionNames`, transactional `append` (with deferred
  `pg_notify` emitted inside the same transaction after all inline projections succeed), and
  `withTransaction` (using a full savepoint covering `append_events`, decoding, inline hooks, hook
  drain, and `pg_notify`, with whole-transaction `rollbackOnly` on `40001`/`40P01`) on
  `PgEventStore`, leaving `eventing-core` untouched.

## Out of Scope

- Schema DDL, pool lifecycle, and configuration types (covered in `port-postgres-schema-and-config`).
- Non-transactional store codecs, reads, and archiving (covered in `port-postgres-event-store`).
- Async `LISTEN`/`NOTIFY`, gap tracking, and leader coordination (covered in
  `port-postgres-async-coordination`).
- Docker-backed real-PostgreSQL acceptance suites (covered in `port-postgres-conformance-testing`).

## Capabilities

### New Capabilities

- `postgres-inline-projections`: Transactional inline projection hooks (`PgInlineProjection`) and
  typed PostgreSQL transaction handle (`PgTx`) with explicit connection-lease ownership, full
  savepoint recovery, PostgreSQL SQL guard validation, and escaped-handle invalidation.

## Impact

- Pure `PgSqlGuardTest` runs on JVM, Scala.js, and Scala Native without Docker; all 8 live
  PostgreSQL inline projection and `PgTx` Gherkin acceptance scenarios plus caught-hook rollback
  and interruption probes are verified in Change 5 (`port-postgres-conformance-testing`).
- Zero changes to `eventing-core`.
