# sqlite-event-store Specification

## Purpose

Defines the durable SQLite `EventStore`, `CheckpointStore`, and `SnapshotStore` behavior
implementing the Wave B storage contracts (`event-store-contract`), including write-serialized
`BEGIN IMMEDIATE` transactions, structured unique-constraint error normalization without message
parsing, idempotent `EventId` retries, lossless payload and metadata fidelity, crash-safe file
durability, and shared conformance verification across JVM, Scala.js (Node.js), and Scala Native.
Ported from `sqlite-event-store` of `moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Write-serialized atomic append with ExpectedVersion enforcement
When `append` writes a batch of `ProposedEvent` values to `SqliteEventStore`, the system SHALL execute the precondition check and inserts inside an explicit `BEGIN IMMEDIATE` transaction, SHALL assign consecutive `StreamVersion` values and strictly monotonic `GlobalPosition` values, and SHALL commit all events atomically or roll back the entire batch.

#### Scenario: Concurrent or stale append rolls back atomically on version mismatch
- **WHEN** stream `"account-42"` is at version `2` and `append` supplies `ExpectedVersion.Exact(1)` with two new events
- **THEN** the transaction rolls back with zero rows inserted and aborts with `EventStoreError.ConcurrencyConflict` carrying `streamId`, `expected`, and `actual = Maybe.Present(StreamVersion(2))`

#### Scenario: Empty append validates ExpectedVersion without writing rows
- **WHEN** `append` receives an empty event batch with `ExpectedVersion.NoStream` on an existing stream
- **THEN** it aborts with `EventStoreError.ConcurrencyConflict`, whereas with a matching `ExpectedVersion` it returns an `AppendResult` with empty `recordedEvents` and unchanged stream coordinates

#### Scenario: Global positions remain strictly monotonic across streams and rollbacks
- **WHEN** events are appended to stream A, then a conflicting append to stream B rolls back, then a valid append to stream B commits
- **THEN** every committed event has a strictly greater `GlobalPosition` than all earlier committed events and never reuses a previous position

### Requirement: Unique-constraint normalization without message parsing
When a SQLite unique-constraint integrity violation occurs during `append`, the system SHALL classify the failure from structured database error metadata (`kyo.SqlServerConstraintViolationException` with `sqlState == "23505"`) and committed stream state—never by parsing error message text—aborting with `EventStoreError.ConcurrencyConflict` for stream-version collisions and `EventStoreError.DuplicateEventId` for conflicting event identifier reuse.

#### Scenario: Conflicting duplicate EventId within one batch is rejected before commit
- **WHEN** a single `append` call contains two `ProposedEvent` items with the same `EventId`
- **THEN** the store persists zero events and aborts with `EventStoreError.DuplicateEventId` carrying `streamId` and `eventId`

#### Scenario: Reusing an existing EventId outside an idempotent retry raises DuplicateEventId
- **WHEN** a caller appends a new event carrying an `EventId` that already exists on the same stream at a different position or on another stream
- **THEN** the transaction rolls back and aborts with `EventStoreError.DuplicateEventId`

### Requirement: Idempotent append retry by EventId sequence
When `append` receives `ExpectedVersion.NoStream` or `ExpectedVersion.Exact(v)` against a stream that already committed the exact same ordered `EventId` sequence starting at version `1` or `v + 1` and passes `StreamType` consistency, `SqliteEventStore` SHALL return the original committed `AppendResult` without inserting duplicate rows.

#### Scenario: Retrying an already committed batch returns original coordinates
- **WHEN** a caller appends `[e1, e2]` to `"account-42"` with `ExpectedVersion.NoStream` and repeats the identical call with the same `EventId` sequence
- **THEN** the second call succeeds with the original `StreamVersion` and `GlobalPosition` values and the table still contains only two rows

#### Scenario: Same pre-append ExpectedVersion with different EventIds fails as conflict
- **WHEN** a caller retries `ExpectedVersion.NoStream` on `"account-42"` with a different `EventId` sequence than what was committed at version `1`
- **THEN** the store aborts with `EventStoreError.ConcurrencyConflict` without modifying the stream

### Requirement: Lossless stream reads, global reads, and payload fidelity
`SqliteEventStore` SHALL execute `readStream`, `readAll`, and `streamVersion` with exact `StreamVersion` and `GlobalPosition` ordering, optional filters, and `BatchSize` pagination, SHALL preserve `Payload.Json`, `Payload.Binary`, `EventMetadata`, `SchemaVersion`, and `Timestamp` values losslessly, and SHALL reject non-persistable `Payload.Json` values with `EventStoreError.CodecError`.

#### Scenario: Non-persistable JSON payloads abort with CodecError
- **WHEN** a caller appends an event or saves a snapshot carrying a `Payload.Json` with non-JSON `Structure.Value` leaves, non-finite decimals, or lone UTF-16 surrogates
- **THEN** the operation rolls back without writing rows and aborts with `EventStoreError.CodecError`

#### Scenario: JSON and binary payloads with metadata round-trip losslessly
- **WHEN** a caller appends one event carrying `Payload.Json` and another carrying `Payload.Binary` with a validated `ContentType`, `CorrelationId`, `CausationId`, and custom metadata entries
- **THEN** reading the stream returns identical `StoredEvent[Payload]` values with preserved types, bytes, content type, and immutable metadata

#### Scenario: StreamType filter on readAll excludes unrelated categories
- **WHEN** events exist on streams of `StreamType` `"account"` and `"ledger"` and `readAll` filters by `StreamType` `"account"`
- **THEN** only `"account"` events are returned in strictly increasing `GlobalPosition` order with pagination resuming cleanly via `afterPosition`

#### Scenario: Backward stream read respects starting version and batch size
- **WHEN** a stream contains versions `1..5` and `readStream` requests `ReadDirection.Backward` with `fromVersion = Maybe.Present(StreamVersion(4))` and `batchSize = Maybe.Present(BatchSize(2))`
- **THEN** it returns versions `[4, 3]` in descending order

### Requirement: Durable CheckpointStore and SnapshotStore persistence
The SQLite adapter SHALL implement `CheckpointStore` and `SnapshotStore` with atomic `BEGIN IMMEDIATE` upsert semantics in `STRICT` tables, returning `Maybe.Absent` for absent projections or streams and preserving stored checkpoints and snapshots across database reopens.

#### Scenario: Checkpoint upsert overwrites prior position for the same projection
- **WHEN** a projection saves `GlobalPosition` `5`, then saves `GlobalPosition` `12` under the same `ProjectionName`, and the file-backed database is reopened
- **THEN** `load` returns `Maybe.Present(GlobalPosition(12))` and an unknown `ProjectionName` returns `Maybe.Absent`

#### Scenario: Snapshot upsert stores both JSON and binary payloads across reopen
- **WHEN** a `Snapshot` at `StreamVersion` `10` is saved for `"account-42"`, then replaced with a `Snapshot` at `StreamVersion` `20`, and the file-backed database is reopened
- **THEN** `load` returns `Maybe.Present(snapshot)` at `StreamVersion` `20` with identical `SchemaVersion`, `Payload`, and `Timestamp`

### Requirement: Shared Phase 1 EventStore Conformance Suite compliance
`SqliteEventStore`, `SqliteCheckpointStore`, and `SqliteSnapshotStore` SHALL execute and pass the identical shared `EventStoreConformanceSuite` on JVM, Scala.js (Node.js), and Scala Native in both in-memory and file-backed WAL modes with non-zero executed tests on every supported target.

#### Scenario: SQLite passes every shared conformance check on JVM, Scala.js, and Scala Native
- **WHEN** the shared conformance suite executes against SQLite factories for in-memory and file-backed WAL modes on JVM, Scala.js (Node.js), and Scala Native
- **THEN** all seven contract areas pass identically to `InMemoryEventStore` with non-zero executed tests on every target
