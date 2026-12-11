# sqlite-inline-projections Specification

## Purpose

Defines transactional inline projection hooks that execute read-model SQL updates inside the exact
same `BEGIN IMMEDIATE` SQLite transaction as `SqliteEventStore.append`, guaranteeing atomic
consistency between committed events and inline read models across JVM, Scala.js (Node.js), and
Scala Native. Ported from `sqlite-inline-projections` of `moonrockz/eventing` at the commit pinned
in `PORTING.md`.

## ADDED Requirements

### Requirement: Transactional inline projection execution during append
When one or more `SqliteInlineProjection` hooks are registered on a `SqliteEventStore` and `append` inserts a non-empty batch of new events, the system SHALL execute every registered hook in registration order inside the same `BEGIN IMMEDIATE` transaction after all event rows are encoded and inserted and before committing, passing the newly recorded `Chunk[StoredEvent[Payload]]` with finalized `StreamVersion`, `GlobalPosition`, and `Timestamp` values.

#### Scenario: Inline read-model writes commit atomically with appended events
- **WHEN** an inline balance projection hook updates an `account_balances` table during `append` on stream `"account-42"`
- **THEN** both the appended rows in `eventing_events` and the updated balance row in `account_balances` become visible together upon commit and persist across database reopens

#### Scenario: Multiple inline projection hooks execute in registration order
- **WHEN** hook A and hook B are registered in that order on `SqliteEventStore` and a batch is appended
- **THEN** hook A completes (including draining its scoped transaction handle) before hook B runs inside the same transaction, and hook B can observe writes made by hook A

### Requirement: Atomic rollback on inline projection failure
When any registered inline projection hook aborts with an error, panics, or is interrupted before commit during `append`, the system SHALL revoke and drain the active transaction handle, SHALL roll back the enclosing `BEGIN IMMEDIATE` transaction before releasing the database gate so neither the appended events nor any writes from earlier inline projection hooks persist, SHALL preserve the healthy database session, and SHALL propagate the failure to the caller.

#### Scenario: Failing or panicking second hook rolls back events and first hook writes
- **WHEN** hook A writes a read-model row and hook B aborts with `EventStoreError.StorageError` (or raises an unexpected panic) during `append`
- **THEN** the transaction rolls back completely before releasing the database gate, `eventing_events` contains zero new rows from the batch, hook A's read-model write is undone, pre-existing data survives, and `append` propagates the failure from hook B

#### Scenario: Interrupted yielding hook rolls back cleanly before releasing the gate
- **WHEN** a calling fiber is interrupted while an inline projection hook is suspended asynchronously
- **THEN** the handle is revoked and drained, the `BEGIN IMMEDIATE` transaction rolls back completely before any waiting reader or `close` acquires the database gate, pre-existing data and pragmas survive, and subsequent appends succeed

#### Scenario: Concurrency conflict skips inline projection hooks
- **WHEN** `append` fails its `ExpectedVersion` precondition check with `EventStoreError.ConcurrencyConflict`
- **THEN** zero inline projection hooks are invoked and no read-model tables are modified

### Requirement: Exactly-once invocation across retries and empty batches
When `append` handles an idempotent retry of an already-committed `EventId` batch, an empty `events` batch, or any pre-hook failure (`ConcurrencyConflict`, `DuplicateEventId`, `InvalidStream`, `CodecError`), the system SHALL NOT invoke registered inline projection hooks (scoping exactly-once delivery to a committed batch and its recognized retries).

#### Scenario: Idempotent append retry does not re-apply inline projections
- **WHEN** a batch `[e1, e2]` commits once (incrementing an inline projection balance by `500`) and the identical `append` call is retried with the same `EventId` sequence and pre-append `ExpectedVersion`
- **THEN** the retry returns the original `AppendResult` without invoking inline projection hooks a second time, leaving the balance at `500`

#### Scenario: Empty batch and pre-hook failures do not invoke inline projections
- **WHEN** `append` receives an empty batch (matching or stale) or fails with `ConcurrencyConflict`, intra-batch or cross-stream `DuplicateEventId`, `InvalidStream`, or `CodecError`
- **THEN** zero inline projection hooks are invoked and zero rows are written

### Requirement: Scoped transaction handle for inline projections
The system SHALL pass inline projection hooks a scoped `SqliteTransaction` handle supporting parameterized `execute`, `query`, and `queryOne` within the active transaction, SHALL reject transaction-control and multi-statement SQL before SQLite executes it, and SHALL atomically revoke and drain the handle on exit so escaped calls abort with `EventStoreError.StorageError`.

#### Scenario: Hook executes parameterized SQL through the scoped transaction handle
- **WHEN** an inline projection hook runs parameterized `INSERT`, `UPDATE`, or `SELECT` statements via the provided `SqliteTransaction` handle
- **THEN** the statements execute on the active `BEGIN IMMEDIATE` connection without re-acquiring the outer database gate and participate in the store's commit or rollback boundary

#### Scenario: Forbidden transaction-control SQL is rejected before reaching SQLite
- **WHEN** an inline projection hook passes `COMMIT`, `END TRANSACTION`, `ROLLBACK`, `BEGIN`, `SAVEPOINT`, `RELEASE`, `OR ROLLBACK`, or multi-statement SQL to `SqliteTransaction`
- **THEN** the handle aborts with `EventStoreError.StorageError` without executing the statement on SQLite, leaving the enclosing transaction intact or rolling back atomically if the hook propagates the error

#### Scenario: Escaped or background-fiber transaction handle fails deterministically after apply returns
- **WHEN** an inline projection hook captures the `SqliteTransaction` handle (or spawns a child fiber using it) and invokes `execute`, `query`, or `queryOne` after `apply` exits
- **THEN** any call admitted before exit drains before hook completion, and any call after revocation aborts with `EventStoreError.StorageError` without touching the database connection
