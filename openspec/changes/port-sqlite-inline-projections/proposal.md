# Proposal

## Why

Embedded SQLite deployments often require synchronous, read-your-own-writes consistency between
committed events and read-model tables inside the same ACID transaction. `eventing-sqlite` needs
the transactional inline projection hooks (`SqliteTransaction`, `SqliteInlineProjection`) wired
directly into `SqliteEventStore.append`'s `BEGIN IMMEDIATE` transaction, plus the full ported
SQLite acceptance suite covering inline projections, concurrent async serialization, error
normalization, close lifecycle, and file-backed WAL durability across JVM, Scala.js (Node.js),
and Scala Native.

## What Changes

- Port `sqlite-inline-projections` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into package
  `moonrockz.eventing.sqlite`:
  - `SqliteTransaction`: scoped SQLite transaction handle passed to inline projection hooks,
    supporting parameterized `execute`, `query`, and `queryOne` directly on the already-owned
    `BEGIN IMMEDIATE` connection (never re-acquiring the outer `SqliteDatabase` gate and never
    exposing `begin`, `commit`, or `rollback`). Invalidated immediately via `AtomicBoolean` when
    each hook returns (or aborts/cancels), so any call on an escaped handle aborts deterministically
    with `EventStoreError.StorageError`.
  - `SqliteInlineProjection` open trait (`def apply(tx: SqliteTransaction, events: Chunk[StoredEvent[Payload]]): Unit < (Async & Abort[EventStoreError])`)
    and functional constructor `SqliteInlineProjection.apply(fn)`.
  - Wire `inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty` into
    `SqliteDatabase.eventStore(...)` and add immutable `SqliteEventStore.withInlineProjection(projection)`
    so registered hooks execute in registration order inside `append`'s `BEGIN IMMEDIATE`
    transaction exclusively for newly committed non-empty batches (skipped on conflicts, empty
    batches, and idempotent retries), rolling back both events and prior hook writes atomically on
    any failure or interruption.
- Add the complete SQLite acceptance test suites porting all scenarios from MoonBit `v0.5.0`'s
  `tests/sqlite-acceptance/features/` (`sqlite_inline_projections.feature`,
  `sqlite_concurrency_serialization.feature`, `sqlite_connection_and_errors.feature`, and
  `sqlite_native_wal_durability.feature`, plus the Scala `UnsupportedTargetStorage` FFI guard
  scenario corresponding to `sqlite_js_storage_guard.feature`) running on JVM, Scala.js (Node.js),
  and Scala Native.

## Capabilities

### New Capabilities

- `sqlite-inline-projections`: Transactional inline projection hooks and scoped transaction handle
  executing inside `SqliteEventStore.append`'s `BEGIN IMMEDIATE` transaction with atomic
  commit/rollback, exactly-once execution across retries and empty batches, and full acceptance
  verification across JVM, Scala.js, and Scala Native.

### Modified Capabilities

None.

## Out of Scope

- PostgreSQL adapter (`eventing-postgres`, covered by Wave D.2).
- Asynchronous catch-up projections (`CatchUpRunner` already lives in `eventing-core`).

## Tracking

- Wave epic: `eventing-scala-9gj.4`
- Bead: `eventing-scala-9gj.4.3`

## Impact

- Module: `eventing-sqlite` (`modules/sqlite`), cross-built and tested on JVM, Scala.js (Node.js),
  and Scala Native.
- Depends on `port-sqlite-event-store` (`eventing-scala-9gj.4.2`).
