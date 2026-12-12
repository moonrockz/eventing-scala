# indexeddb-event-store Specification

## Purpose

Define the IndexedDB `EventStore`, `CheckpointStore`, and `SnapshotStore` engine (`IndexedDbEngine`) and Scala.js browser facade (`IndexedDbStore`), covering single-transaction append atomicity, settled positional retry semantics, forward and backward pagination, explicit and external close lifecycles, and shared conformance verification.

## Requirements

### Requirement: Atomic single-transaction append, durability, and optimistic concurrency
When `append` executes on an IndexedDB event store, the system SHALL derive the stream head and global tail inside one `readwrite` transaction with `IdbDurability`, SHALL enforce `ExpectedVersion` and immutable `StreamType`, SHALL sample `EventClock.now` only after admitting a fresh non-empty append, SHALL return canonical `AppendResult` values, and SHALL insert events via `Add` atomically or persist zero events on failure.

#### Scenario: Optimistic concurrency mismatch aborts cleanly without ticking the clock
- **WHEN** stream `"account-1"` is at version `2` and `append` supplies `ExpectedVersion.Exact(1)` with two proposed events
- **THEN** `append` aborts with `EventStoreError.ConcurrencyConflict` with `actual = Maybe.Present(2)`, skips `EventClock.now`, and persists zero new events

#### Scenario: Conflicting StreamType on an existing stream raises InvalidStream
- **WHEN** stream `"account-1"` exists with `StreamType("account")` and `append` supplies `StreamType("order")`
- **THEN** `append` aborts with `EventStoreError.InvalidStream` and modifies zero object stores

#### Scenario: Empty append batch validates preconditions without creating absent streams or ticking the clock
- **WHEN** `append` receives an empty `Chunk.empty` on an absent stream with `ExpectedVersion.NoStream`
- **THEN** `append` succeeds with `nextExpectedVersion = Maybe.empty`, `recordedEvents = Chunk.empty`, skips `EventClock.now`, and leaves the stream absent

#### Scenario: Canonical JSON payloads match identically across first append, reads, and retries
- **WHEN** a caller appends `Payload.Json` containing `Structure.Value.BigNum(BigDecimal(1))` and then reads the stream, reads globally, reopens the store, and executes a positional retry
- **THEN** `AppendResult`, `readStream`, `readAll`, reopen read, and positional retry all return identical canonical `Structure.Value.Integer(1L)` events

### Requirement: Global EventId uniqueness and idempotent append retry
The IndexedDB event store SHALL enforce global `EventId` uniqueness via insert-only `Add` and `by_event_id` evidence classification (`DuplicateEventId` vs `StorageError`), SHALL reject intra-batch duplicates and conflicting reuse atomically, and on stale `NoStream` or `Exact(v)` mismatches SHALL match the ordered `EventId` slice (enforcing `StreamType`, ignoring changed content) and return the original `AppendResult`.

#### Scenario: Positional retry returns original coordinates and stored content without duplicating events
- **WHEN** a caller commits `[e1, e2]` at `ExpectedVersion.NoStream`, appends `[e3]`, and retries `[e1, e2]` (even with modified payload/metadata) at `ExpectedVersion.NoStream`
- **THEN** the retry writes zero new records, skips `EventClock.now`, leaves stored events unchanged, and returns the exact original `AppendResult` with original `StreamVersion` and `GlobalPosition` values

#### Scenario: Cross-stream EventId reuse fails atomically
- **WHEN** a caller appends an event to stream B reusing an `EventId` already committed on stream A
- **THEN** the transaction aborts with `EventStoreError.DuplicateEventId` and writes zero records

### Requirement: Stream reads, global reads, and Phase 1 EventStore conformance
The IndexedDB event store SHALL implement `readStream` (`Forward` and `Backward`, inclusive `fromVersion`, `BatchSize`), `readAll` (ascending `GlobalPosition`, exclusive `afterPosition` with closed-check-before-`Long.MaxValue` guard, optional `StreamType` filter), and `streamVersion`, passing all 7 shared Phase 1 `ConformanceChecks` on `InMemoryIdbBackend` (JVM, JS, Native) and `fake-indexeddb` (JS).

#### Scenario: Shared Phase 1 conformance suite passes on both in-memory and fake-indexeddb backends
- **WHEN** `InMemoryIdbConformanceTest` (JVM, Scala.js, Scala Native) and `FakeIdbConformanceTest` (Scala.js with `fake-indexeddb`) execute all 7 shared Phase 1 conformance checks
- **THEN** every conformance check passes with zero skips, including untyped streams alongside `StreamType`-filtered `readAll` queries

### Requirement: CheckpointStore and SnapshotStore persistence across reopen
The IndexedDB adapter SHALL implement `CheckpointStore` in `eventing_checkpoints` and `SnapshotStore` in `eventing_snapshots` (copying `Chunk[Byte]` into standalone `Uint8Array` instances for native binary storage on Scala.js), returning `Maybe.empty` for absent keys and surviving database close and reopen.

#### Scenario: Checkpoints and binary snapshots survive close and reopen
- **WHEN** a caller saves checkpoints and JSON/binary snapshots (including slices of a larger `Chunk[Byte]` buffer), closes `IndexedDbStore`, and reopens the same database name
- **THEN** loading returns the exact latest `GlobalPosition` checkpoints and `Snapshot` records with unmodified `streamVersion`, `schemaVersion`, `recordedAt`, and payload bytes

### Requirement: Close lifecycle, close reason, and multi-tab versionchange handling
When a caller closes an `IndexedDbStore`, receives a `versionchange` event, or observes an abnormal `onclose` event, the system SHALL close the handle idempotently, preserve the first `IndexedDbCloseReason` (`Explicit`, `VersionChange`, or `Abnormal`), reject subsequent operations before every fast path with `EventStoreError.StorageError`, and support positional retry recovery after post-submission cancellation.

#### Scenario: Operations after close fail before fast paths and preserve the first close reason
- **WHEN** a caller closes `IndexedDbStore` explicitly or triggers a `versionchange` or `Abnormal` close and then invokes `append`, `readStream`, `readAll(afterPosition = Long.MaxValue)`, `streamVersion`, `loadCheckpoint`, or `loadSnapshot`
- **THEN** `isClosed` returns `true`, `closeReason` preserves the first close reason across repeated closes, and every subsequent store operation aborts with `EventStoreError.StorageError`
