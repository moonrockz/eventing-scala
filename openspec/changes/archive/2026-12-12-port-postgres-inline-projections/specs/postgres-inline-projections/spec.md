# postgres-inline-projections Specification

## Purpose

Defines the transactional inline projection hook contract (`PgInlineProjection`) and typed
PostgreSQL transaction handle (`PgTx`) that execute read-model updates atomically inside the same
database transaction as event appends. Ported from `postgres-inline-projections` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Transactional inline projection execution inside append
When inline projections (`PgInlineProjection`) are registered on a `PgEventStore` and a non-empty batch of new events is appended, the store SHALL execute each inline projection in registration order inside the exact same PostgreSQL transaction as the event insert, emitting any configured transactional `pg_notify` only after all hooks succeed so events, read-model updates, and notifications commit atomically.

#### Scenario: Inline projection updates read model in the same commit
- **WHEN** an inline balance projection is registered and a deposit event batch is appended to stream `"account-42"`
- **THEN** once `append` returns `AppendResult`, both the recorded events and the updated balance row are visible in PostgreSQL in the same committed transaction and the deferred notification is delivered

#### Scenario: Multiple inline projections run in deterministic registration order
- **WHEN** two inline projections `A` and `B` are registered in order `[A, B]` and an append commits two events
- **THEN** `A` completes (and its scoped handle drains) before `B` runs inside the same transaction, `B` observes `A`'s writes, and both receive the exact `Chunk[StoredEvent[Payload]]` with finalized `StreamVersion`, `GlobalPosition`, and `Timestamp` values

### Requirement: Atomic rollback on inline projection failure
When any registered inline projection aborts with an `EventStoreError`, panics, or is interrupted before commit during `append`, the store SHALL revoke and drain the active `PgTx` handle, SHALL roll back the entire PostgreSQL transaction so neither the appended events, earlier inline projection writes, nor any `pg_notify` persist, and SHALL propagate the failure to the caller.

#### Scenario: Failed inline projection leaves event log and read models unchanged
- **WHEN** inline projection `A` updates a table and inline projection `B` aborts with an `EventStoreError` during `append`
- **THEN** PostgreSQL rolls back the transaction, the stream version remains unchanged, `A`'s write is not persisted, no `NOTIFY` event is emitted, and the caller receives the typed error

#### Scenario: Caught inline hook failure inside withTransaction rolls back append and notification cleanly
- **WHEN** a caller catches a failed inline projection error from `appendInTx` inside `withTransaction` and then commits an unrelated SQL write on the outer `PgTx`
- **THEN** the `appendInTx` savepoint rolls back and releases cleanly, the unrelated outer write commits, and neither the failed append, earlier hook writes, nor any `pg_notify` persist

### Requirement: No duplicate inline execution on idempotent retry or empty batch
When `append` resolves as an idempotent retry of already-committed `EventId` values, encounters a conflict/duplicate/archived/codec failure, or receives an empty `ProposedEvent` batch, the store SHALL NOT invoke registered inline projections and SHALL NOT emit notifications.

#### Scenario: Idempotent append retry skips inline projections
- **WHEN** an append of `[e1]` succeeds and invokes an inline projection once, and the identical append is retried with the same `ExpectedVersion` and `EventId`
- **THEN** the retry returns the original `AppendResult` without invoking the inline projection a second time and without emitting a duplicate notification

### Requirement: Typed PostgreSQL transaction handle for atomic projection writes
The store SHALL expose a typed `PgTx` transaction handle backed by an owned connection lease for inline projections and `withTransaction` handlers supporting guarded PostgreSQL `$1`/`$2` SQL with JSONB operators (`?`, `?|`, `?&`), atomic `CheckpointStore` updates, full savepoint recovery on `appendInTx` without `SQLSTATE 25P02`, whole-transaction rollback-only on `40001`/`40P01`, and connection-wide admission with escaped-handle invalidation.

#### Scenario: Durable catch-up handler commits read model and checkpoint atomically
- **WHEN** a catch-up projection handler executes read-model SQL and updates `event_progression` through the same `PgTx` inside `withTransaction`
- **THEN** both updates commit together or roll back together if an error or cancellation occurs before commit

#### Scenario: Inline projection executes mixed positional parameters and JSONB operators
- **WHEN** an inline projection runs `UPDATE account_balances SET balance = $1 WHERE metadata ? $2` through `PgTx`
- **THEN** `PgSqlGuard` accepts the statement, PostgreSQL binds `$1` and `$2` as parameters, and evaluates `?` as the JSONB key-existence operator without placeholder corruption

#### Scenario: Concurrent first-append race with inline projections avoids aborted-transaction errors
- **WHEN** two concurrent callers append to an absent stream while inline projections are registered or inside `withTransaction`
- **THEN** unique-violation recovery rolls back or restores and releases its savepoint before post-conflict inspection or `ExpectedVersion.Any` retry so callers receive clean `AppendResult` or `EventStoreError.ConcurrencyConflict` without `SQLSTATE 25P02` errors and without preserving aborted writes
