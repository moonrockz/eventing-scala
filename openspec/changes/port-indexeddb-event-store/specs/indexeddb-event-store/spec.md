## ADDED Requirements

### Requirement: Atomic single-transaction append, durability, and optimistic concurrency
When `append` executes on an IndexedDB event store, the system SHALL derive the stream head and global tail inside one `readwrite` `IDBTransaction` configured with `IdbDurability`, SHALL enforce `ExpectedVersion` (`Any`, `NoStream`, `StreamExists`, `Exact(v)`) and immutable `StreamType` consistency, and SHALL commit all events atomically or persist zero events on failure.

#### Scenario: Optimistic concurrency mismatch aborts the transaction cleanly
- **WHEN** stream `"account-1"` is at version `2` and `append` supplies `ExpectedVersion.Exact(1)` with two proposed events
- **THEN** `append` aborts with `EventStoreError.ConcurrencyConflict` with `actual = Maybe.Present(2)` and persists zero new events

#### Scenario: Conflicting StreamType on an existing stream raises InvalidStream
- **WHEN** stream `"account-1"` exists with `StreamType("account")` and `append` supplies `StreamType("order")`
- **THEN** `append` aborts with `EventStoreError.InvalidStream` and modifies zero object stores

#### Scenario: Empty append batch validates preconditions without creating absent streams
- **WHEN** `append` receives an empty `Chunk.empty` on an absent stream with `ExpectedVersion.NoStream`
- **THEN** `append` succeeds with `nextExpectedVersion = Maybe.empty`, `recordedEvents = Chunk.empty`, and leaves the stream absent

### Requirement: Global EventId uniqueness and idempotent append retry
The IndexedDB event store SHALL enforce global `EventId` uniqueness across all streams via a unique index (normalizing `ConstraintError` to `EventStoreError.DuplicateEventId`), SHALL reject intra-batch duplicates and conflicting `EventId` reuse atomically, and SHALL return the original `AppendResult` on an exact `EventId` sequence retry at the original `NoStream` or `Exact(v)` position.

#### Scenario: Idempotent retry returns original coordinates without duplicating events
- **WHEN** a caller commits `[e1, e2]` at `ExpectedVersion.NoStream`, appends `[e3]`, and retries `[e1, e2]` at `ExpectedVersion.NoStream`
- **THEN** the retry writes zero new records and returns the exact original `AppendResult` with original `StreamVersion` and `GlobalPosition` values

#### Scenario: Cross-stream EventId reuse fails atomically
- **WHEN** a caller appends an event to stream B reusing an `EventId` already committed on stream A
- **THEN** the transaction aborts with `EventStoreError.DuplicateEventId` and writes zero records

### Requirement: Stream reads, global reads, and Phase 1 EventStore conformance
The IndexedDB event store SHALL implement `readStream` (`ReadDirection.Forward` and `ReadDirection.Backward` via reverse cursor, inclusive `fromVersion`, `BatchSize`), `readAll` (ascending `GlobalPosition`, exclusive `afterPosition`, optional `StreamType` filter handling absent `streamType` cleanly, `BatchSize`), and `streamVersion`, passing the shared Phase 1 conformance suite (`ConformanceChecks`) on `InMemoryIdbBackend` (JVM, Scala.js, Scala Native) and `fake-indexeddb` (Scala.js).

#### Scenario: Shared Phase 1 conformance suite passes on both in-memory and fake-indexeddb backends
- **WHEN** `InMemoryIdbConformanceTest` (JVM, Scala.js, Scala Native) and `FakeIdbConformanceTest` (Scala.js with `fake-indexeddb`) execute all 7 shared Phase 1 conformance checks
- **THEN** every conformance check passes with zero skips, including untyped streams alongside `StreamType`-filtered `readAll` queries

### Requirement: CheckpointStore and SnapshotStore persistence across reopen
The IndexedDB adapter SHALL implement `CheckpointStore` in `eventing_checkpoints` and `SnapshotStore` in `eventing_snapshots` (copying `Chunk[Byte]` into standalone `Uint8Array` instances for native binary storage on Scala.js), returning `Maybe.empty` for absent keys and surviving database close and reopen.

#### Scenario: Checkpoints and binary snapshots survive close and reopen
- **WHEN** a caller saves checkpoints and JSON/binary snapshots (including slices of a larger `Chunk[Byte]` buffer), closes `IndexedDbStore`, and reopens the same database name
- **THEN** loading returns the exact latest `GlobalPosition` checkpoints and `Snapshot` records with unmodified `streamVersion`, `schemaVersion`, `recordedAt`, and payload bytes

### Requirement: Close lifecycle, close reason, and multi-tab versionchange handling
When a caller closes an `IndexedDbStore`, receives an IndexedDB `versionchange` event from another tab, or observes an abnormal `onclose` event, the system SHALL close the underlying `IDBDatabase` handle idempotently, record the `IndexedDbCloseReason` (`Explicit`, `VersionChange`, or `Abnormal`), and reject subsequent operations with `EventStoreError.StorageError`.

#### Scenario: Operations after close fail with typed StorageError and expose close reason
- **WHEN** a caller closes `IndexedDbStore` explicitly or triggers a `versionchange` from a second handle
- **THEN** `isClosed` returns `true`, `closeReason` reports `Maybe.Present(Explicit)` or `Maybe.Present(VersionChange)`, repeated `close` calls succeed idempotently, and every subsequent store operation aborts with `EventStoreError.StorageError`
