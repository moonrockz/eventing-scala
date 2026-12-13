# event-store-contract Specification

## Purpose

Defines the backend-agnostic Kyo-effectful `EventStore`, `CheckpointStore`, and `SnapshotStore`
contracts, typed `EventStoreError` failures, `EventClock` and `IdGenerator` services,
`DeciderRunner` command execution with bounded optimistic-concurrency retries, and Live and
Checkpointed catch-up projection runners. Ported from `event-store-contract` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Async EventStore contract without external runtime dependency
The system SHALL define an open `EventStore` trait in `eventing-core` exposing Kyo-effectful operations `append`, `readStream`, `readAll`, and `streamVersion` with effect row `A < (Async & Abort[EventStoreError])`, using only the Scala standard library and pinned Kyo modules (with their declared platform transitives) and no database or third-party runtime dependency.

#### Scenario: Backend implements EventStore without core changes
- **WHEN** a storage backend in `eventing-memory` or a separate adapter module implements `EventStore`
- **THEN** callers can execute `append`, `readStream`, `readAll`, and `streamVersion` polymorphically against the trait on the JVM, Scala.js, and Scala Native

### Requirement: Atomic append and optimistic concurrency enforcement
When `append` receives a batch of `ProposedEvent` values with an `ExpectedVersion`, the store SHALL check intra-batch `EventId` uniqueness, `ExpectedVersion` (with eligible idempotent retry), `StreamType` consistency, empty-batch no-op handling, and cross-stream `EventId` uniqueness in that order, and SHALL persist non-empty batches atomically with consecutive `StreamVersion` and strictly increasing `GlobalPosition` values.

#### Scenario: NoStream succeeds on absent stream and fails on existing stream
- **WHEN** `append` targets a new stream with `ExpectedVersion.NoStream`
- **THEN** the batch is persisted starting at `StreamVersion` `1`, and a subsequent `append` with `ExpectedVersion.NoStream` and different `EventId` values aborts with `EventStoreError.ConcurrencyConflict` without writing events

#### Scenario: Empty batch checks precondition without modifying stream state
- **WHEN** `append` targets an absent stream with an empty batch and `ExpectedVersion.NoStream`, or targets that same absent stream with `ExpectedVersion.Exact(1)`
- **THEN** `NoStream` succeeds with `nextExpectedVersion = Maybe.Absent`, `lastGlobalPosition = Maybe.Absent`, and empty `recordedEvents` while keeping the stream absent, whereas `Exact(1)` aborts with `EventStoreError.ConcurrencyConflict`

#### Scenario: Exact version mismatch rejects the entire batch
- **WHEN** a stream is at version `2` and `append` supplies `ExpectedVersion.Exact(1)` with two new events
- **THEN** `append` aborts with `EventStoreError.ConcurrencyConflict` carrying the stream, expected version, and actual version, and the stream remains at version `2`

#### Scenario: StreamExists fails on absent stream and succeeds on existing stream
- **WHEN** `append` supplies `ExpectedVersion.StreamExists`
- **THEN** it aborts with `EventStoreError.ConcurrencyConflict` on an absent stream and appends sequentially on a stream with at least one event

#### Scenario: Existing stream rejects incompatible StreamType
- **WHEN** `append` targets an existing stream with a `StreamType` that differs from the stream's recorded `StreamType` (or supplies a `StreamType` on an untyped stream)
- **THEN** `append` aborts with `EventStoreError.InvalidStream` and persists zero events

### Requirement: Idempotent append retry by EventId
When `append` retries a non-empty batch with a positional `ExpectedVersion` (`NoStream` or `Exact(v)`) whose `EventId` sequence matches the contiguous stored slice at that position and passes `StreamType` consistency, the store SHALL return the `AppendResult` reconstructed from that slice without duplicating events.

#### Scenario: Retrying an already committed batch does not duplicate events
- **WHEN** a batch `[e1, e2]` is appended with `ExpectedVersion.NoStream` and the exact same call is issued a second time
- **THEN** the second call succeeds with the stored slice's committed version and positions and the stream still contains only `[e1, e2]`

#### Scenario: Non-positional ExpectedVersion is not eligible for idempotent retry
- **WHEN** a caller repeats an already-committed `EventId` using `ExpectedVersion.Any` or `ExpectedVersion.StreamExists`
- **THEN** the store rejects the append with `EventStoreError.DuplicateEventId` and persists zero events

#### Scenario: Duplicate EventId within one batch is rejected
- **WHEN** a single `append` call includes two `ProposedEvent` items carrying the same `EventId` (even with a stale `ExpectedVersion`)
- **THEN** the store rejects the batch by aborting with `EventStoreError.DuplicateEventId` and persists zero events

### Requirement: Stream and global log reading semantics
The `EventStore` contract SHALL support reading a single stream via `readStream` (ordered by `StreamVersion`, supporting `ReadDirection.Forward` and `ReadDirection.Backward`, optional inclusive `fromVersion`, and optional `BatchSize`), reading the global log via `readAll` (strictly ordered by `GlobalPosition` with optional exclusive `afterPosition`, optional `StreamType` filter, and optional `BatchSize`), and querying `streamVersion`.

#### Scenario: Reading an absent stream returns an empty result
- **WHEN** `readStream` or `streamVersion` is called for a stream that has no events
- **THEN** `readStream` returns an empty `Chunk` and `streamVersion` returns `Maybe.Absent`

#### Scenario: Global log preserves cross-stream append order
- **WHEN** events are appended to stream A, then stream B, then stream A
- **THEN** `readAll` returns all three events in strictly increasing `GlobalPosition` order matching their commit sequence

#### Scenario: Batch pagination resumes without gaps or duplicates
- **WHEN** a caller reads a stream or global log in pages of `BatchSize` `2` starting after the last seen version or `GlobalPosition`
- **THEN** concatenating all pages yields every event exactly once in order

### Requirement: Typed EventStoreError hierarchy
The system SHALL model storage failures as a closed `enum EventStoreError` distinguishing `ConcurrencyConflict`, `DuplicateEventId`, `CodecError`, `InvalidStream`, and `StorageError`, so every backend maps storage-specific failures to uniform semantic cases.

#### Scenario: Callers match on typed concurrency conflict without parsing messages
- **WHEN** an optimistic concurrency failure occurs in any `EventStore` implementation
- **THEN** callers handle it via exhaustive pattern matching on `EventStoreError.ConcurrencyConflict` without inspecting error message text

### Requirement: Async CheckpointStore and SnapshotStore contracts
The system SHALL define open Kyo-effectful `CheckpointStore` (`load`, `save` keyed by `ProjectionName` and `GlobalPosition`) and `SnapshotStore` (`load`, `save` keyed by `StreamId` with `StreamVersion`, `SchemaVersion`, `Payload`, and `Timestamp`) traits with effect row `A < (Async & Abort[EventStoreError])`.

#### Scenario: Checkpoint round-trips per projection name
- **WHEN** a projection saves `GlobalPosition` `5` under its `ProjectionName` and later loads it
- **THEN** `load` returns `Maybe.Present(GlobalPosition(5))` while an unknown `ProjectionName` returns `Maybe.Absent`

#### Scenario: Snapshot stores latest folded state with exact StreamVersion
- **WHEN** a `Snapshot` is saved for a `StreamId` at `StreamVersion` `10`
- **THEN** loading that `StreamId` returns `Maybe.Present(snapshot)` carrying `StreamVersion` `10`, and saving a newer `Snapshot` at version `20` replaces it

### Requirement: DeciderRunner command execution and conflict retry
The system SHALL provide a `DeciderRunner` that loads stream history (optionally starting from a `Snapshot` and folding only tail events after the snapshot version), applies upcasters and `EventCodec`, folds state, evaluates `Decider.decide`, appends emitted events using optimistic concurrency and explicit `IdGenerator` identifiers, and retries on `EventStoreError.ConcurrencyConflict` up to a validated `RetryPolicy`.

#### Scenario: Accepted idempotent no-op skips store append
- **WHEN** `Decider.decide` returns `Result.Success(Chunk.empty)` during `DeciderRunner.execute`
- **THEN** `DeciderRunner` returns `CommandOutcome.NoOp(state)` and does not call `EventStore.append`

#### Scenario: Domain rejection skips store append
- **WHEN** `Decider.decide` returns `Result.Failure(rejection)` during `DeciderRunner.execute`
- **THEN** `DeciderRunner` returns `CommandOutcome.Rejected(rejection)` and leaves the event store unchanged

#### Scenario: Concurrency conflict retries up to configured limit
- **WHEN** `EventStore.append` aborts with `EventStoreError.ConcurrencyConflict` on the first attempt and `RetryPolicy` allows retries
- **THEN** `DeciderRunner` reloads the latest stream events, re-runs `decide`, and succeeds if the retry appends cleanly or aborts with `EventStoreError.ConcurrencyConflict` once retries are exhausted

#### Scenario: Snapshot accelerates reload without changing folded state
- **WHEN** a `Snapshot` exists at version `5` and the stream holds events `1..8`
- **THEN** `DeciderRunner` loads the snapshot and reads only events `6..8` to produce the exact state equivalent to folding events `1..8` from `initialState`

### Requirement: Live and Checkpointed catch-up projection runners
The system SHALL provide a Live projection runner (`Projections.projectStream`) that folds a pure `View` from `initialState` (or from a persisted `Snapshot` carrying both state and `StreamVersion`) without reading a position-only checkpoint, and a Checkpointed catch-up runner (`CatchUpRunner`) that drives a durable `ProjectionHandler` owning its read-model state and advances `CheckpointStore` only after each batch succeeds.

#### Scenario: Live projection computes current read state without checkpointing
- **WHEN** `Projections.projectStream` executes a `View` over a stream with three events
- **THEN** it folds from `initialState` across all three events and returns the complete read state without reading or writing `CheckpointStore`

#### Scenario: Live projection resumes from a Snapshot carrying state and version
- **WHEN** `Projections.projectStream` loads a `Snapshot` at version `3` for a stream containing five events
- **THEN** it restores the snapshot state and folds only events `4..5`, producing the exact state equivalent to folding events `1..5` from `initialState`

#### Scenario: Catch-up projection resumes strictly after its saved checkpoint with durable handler state
- **WHEN** a Checkpointed catch-up projection handler persists read-model updates for events `1..3`, advances checkpoint `3`, and restarts after events `4..5` are appended
- **THEN** the next run loads checkpoint `3`, delivers only events `4..5` to the durable handler, preserves prior read-model state through event `3`, and updates the checkpoint to `5`

#### Scenario: Failed catch-up batch does not advance checkpoint
- **WHEN** a durable projection handler aborts while processing a batch of events `4..5`
- **THEN** `CheckpointStore` remains at checkpoint `3` so the subsequent run retries events `4..5`

#### Scenario: Checkpoint save failure replays batch under at-least-once delivery
- **WHEN** a durable projection handler succeeds on events `4..5` and `CheckpointStore.save` subsequently aborts
- **THEN** `CatchUpRunner` aborts with the checkpoint failure, the next run redelivers events `4..5` under at-least-once semantics, an idempotent handler produces no duplicate read-model updates, and the checkpoint advances to `5` once `save` succeeds

### Requirement: Explicit EventClock and IdGenerator service ports
The system SHALL provide explicit `EventClock` (`now: Timestamp < Sync`) and `IdGenerator` (`next: EventId < Sync`) ports in `eventing-core`, with deterministic `fixed` constructors and a `EventClock.fromKyoClock` adapter backed by `kyo.Clock`, so shell runners and stores never read ambient system time or randomness directly.

#### Scenario: Fixed EventClock and IdGenerator return deterministic values
- **WHEN** a caller builds `EventClock.fixed(ts)` and `IdGenerator.fixed(id)` and reads them repeatedly
- **THEN** every read returns `ts` and `id` under `Sync` on the JVM, Scala.js, and Scala Native without accessing system time or randomness
