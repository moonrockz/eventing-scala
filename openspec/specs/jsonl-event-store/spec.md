# jsonl-event-store Specification

## Purpose

Defines the append-only JSONL `EventStore`, `CheckpointStore`, and `SnapshotStore` engine
supporting both `SingleLog` and canonical `PerStream` directory layouts, manifest layout/version
verification, shared lazy byte-offset indexing, optimistic concurrency, global `EventId`
idempotency, and per-key atomic checkpoints and snapshots. Ported from `jsonl-event-store` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Store initialization and manifest layout/version guard
When a JSONL store opens a root directory, the system SHALL create the directory structure and write `manifest.json` (`{"format_version":1,"layout":"single_log"|"per_stream"}`) atomically if absent, and SHALL reject reopening an existing directory whose manifest records an unsupported format version or a different layout.

#### Scenario: Opening an empty directory writes manifest.json
- **WHEN** a JSONL store opens a new directory configured with `JsonlLayout.PerStream`
- **THEN** the directory is initialized with `manifest.json` recording `format_version: 1` and `layout: "per_stream"`

#### Scenario: Reopening with a mismatched layout fails fast
- **WHEN** a directory previously initialized with `JsonlLayout.PerStream` is opened with `JsonlLayout.SingleLog`
- **THEN** opening fails with `JsonlOpenError.LayoutMismatch` without modifying any file on disk

#### Scenario: Reopening a newer unsupported format version fails cleanly
- **WHEN** a directory contains a `manifest.json` with `format_version` greater than `1` (whether its `layout` token is known or unknown)
- **THEN** opening checks `format_version` before parsing version-specific fields and fails with `JsonlOpenError.UnsupportedFormatVersion` without modifying any file on disk

### Requirement: Dual canonical on-disk layouts over one shared lazy index
The JSONL event store SHALL support `JsonlLayout.SingleLog` (`<root>/events.jsonl` in strictly ascending `GlobalPosition` order) and `JsonlLayout.PerStream` (`<root>/streams/<SafeFileStem>.jsonl` bound to each stream's canonical path, with no redundant global index file), and SHALL verify decoded record identity on every lazy read.

#### Scenario: SingleLog appends events into events.jsonl in global order
- **WHEN** events are appended across multiple streams to a `SingleLog` store
- **THEN** all events are persisted in `<root>/events.jsonl` in strictly ascending `GlobalPosition` order and `readAll` returns them in exact commit order

#### Scenario: PerStream isolates each stream into its own canonical JSONL file
- **WHEN** events are appended to stream `"session-1"` and stream `"session-2"` in a `PerStream` store
- **THEN** each stream is written only to its own `<root>/streams/<SafeFileStem>.jsonl` file in a single append operation, no separate global index file is created, and `readAll` returns all events across both streams in strictly ascending `GlobalPosition` order

#### Scenario: Lazy byte-offset reads preserve full payload fidelity and verify record identity
- **WHEN** a store indexes committed events and serves `readStream` or `readAll` with a `BatchSize` limit
- **THEN** the store reads only the byte ranges of the matching records on a warm index, verifies decoded `(eventId, streamId, streamVersion, globalPosition)` matches the index entry, and returns freshly isolated `StoredEvent[Payload]` values

### Requirement: Atomic append, optimistic concurrency, and StreamType consistency
When `append` executes, the system SHALL pre-validate `ExpectedVersion`, immutable `StreamType`, persistable JSON payloads, scalar-valid identifiers, and checked byte offsets BEFORE writing, SHALL serialize the batch into one append buffer with `batch` framing when `events.size > 1`, and SHALL write zero batch bytes on any pre-write rejection.

#### Scenario: Optimistic concurrency mismatch rejects the entire batch atomically
- **WHEN** a stream is at version `2` and `append` supplies `ExpectedVersion.Exact(1)` with two new events
- **THEN** `append` writes zero batch bytes (without reading `EventClock`) and aborts with `EventStoreError.ConcurrencyConflict` carrying `streamId`, `expected`, and `actual = Maybe.Present(2)`

#### Scenario: Empty batch validates preconditions without creating absent streams
- **WHEN** `append` receives an empty `Chunk` on an absent stream with `ExpectedVersion.NoStream`
- **THEN** `append` succeeds with `nextExpectedVersion = Maybe.Absent`, `recordedEvents = Chunk.empty`, writes zero batch bytes, and creates no stream file or event line

#### Scenario: Conflicting StreamType on an existing stream aborts with InvalidStream
- **WHEN** a stream already exists with `StreamType("session")` and `append` supplies `StreamType("ledger")`
- **THEN** `append` writes zero batch bytes and aborts with `EventStoreError.InvalidStream`

#### Scenario: Non-persistable JSON payload aborts with CodecError before writing
- **WHEN** `append` or `snapshot.save` receives a `Payload.Json` containing non-RFC-8259 `Structure.Value` leaves (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`), non-finite `Decimal`, or lone UTF-16 surrogates
- **THEN** the operation writes zero bytes and aborts with `EventStoreError.CodecError`

### Requirement: Global EventId uniqueness and idempotent append retry
The JSONL event store SHALL enforce global `EventId` uniqueness across all streams in both `SingleLog` and `PerStream` layouts, SHALL reject intra-batch duplicates and conflicting `EventId` reuse atomically with `EventStoreError.DuplicateEventId`, and SHALL treat a retry with the exact committed `EventId` sequence at the original pre-append `NoStream` or `Exact(v)` position as idempotent.

#### Scenario: Retrying a committed batch returns the original AppendResult without duplicating lines
- **WHEN** a caller appends `[e1, e2]` at `ExpectedVersion.NoStream` (or `Exact(v)`), appends a later batch `[e3]`, and then retries `[e1, e2]` at the original `NoStream` (or `Exact(v)`)
- **THEN** the retry writes zero batch bytes and returns the exact original `AppendResult` with original `StreamVersion` and `GlobalPosition` coordinates

#### Scenario: Reusing an EventId on another stream fails atomically
- **WHEN** a caller appends an event to stream B using an `EventId` already committed on stream A
- **THEN** the store writes zero batch bytes, leaves stream B unmodified, and aborts with `EventStoreError.DuplicateEventId`

### Requirement: Stream reads, global reads, and streamVersion semantics
The JSONL event store SHALL implement `readStream` (`Forward` and `Backward`, optional inclusive `fromVersion`, optional `BatchSize`), `readAll` (ascending `GlobalPosition`, optional exclusive `afterPosition`, optional `StreamType` filter, optional `BatchSize`), and `streamVersion` identically across `SingleLog` and `PerStream`.

#### Scenario: Backward stream read respects inclusive fromVersion and batch size
- **WHEN** a stream contains versions `1..5` and `readStream` requests `ReadDirection.Backward`, `fromVersion = Maybe.Present(4)`, and `batchSize = Maybe.Present(2)`
- **THEN** it returns versions `[4, 3]` in descending order

#### Scenario: Global read with StreamType filter and afterPosition paginates without gaps or duplicates
- **WHEN** events from multiple typed and untyped streams are interleaved and `readAll` paginates with `StreamType("session")`, `BatchSize(2)`, and `afterPosition`
- **THEN** concatenating all pages yields every `"session"` event exactly once in ascending `GlobalPosition` order

### Requirement: Per-key atomic CheckpointStore and SnapshotStore persistence
The JSONL adapter SHALL implement `CheckpointStore` (storing `<root>/checkpoints/<SafeFileStem>.json`) and `SnapshotStore` (storing `<root>/snapshots/<SafeFileStem>.json`) using atomic write-and-replace semantics under lock, returning `Maybe.Absent` for absent keys and surviving store reopens across both layouts.

#### Scenario: Checkpoint save replaces prior position atomically without affecting other projections
- **WHEN** projection `"proj-a"` saves `GlobalPosition(5)` and then `GlobalPosition(12)` while `"proj-b"` saves `GlobalPosition(3)` and the store is reopened
- **THEN** loading `"proj-a"` returns `Maybe.Present(GlobalPosition(12))`, loading `"proj-b"` returns `Maybe.Present(GlobalPosition(3))`, and an unknown projection returns `Maybe.Absent`

#### Scenario: Snapshot save preserves JSON and binary payloads across reopen
- **WHEN** a `Snapshot` carrying `Payload.Json` is saved for `"session-42"`, later overwritten with a `Snapshot` carrying `Payload.Binary`, and the store is reopened
- **THEN** loading `"session-42"` returns the latest `Snapshot` with identical `StreamVersion`, `SchemaVersion`, `Payload`, and `Timestamp`

### Requirement: Store close lifecycle
When a caller closes a `JsonlStore`, the system SHALL wait for any in-flight operation holding the store gate to finish, SHALL mark the store closed idempotently, and SHALL reject any subsequent `EventStore`, `CheckpointStore`, or `SnapshotStore` operation with `EventStoreError.StorageError`.

#### Scenario: Operations after close fail with typed StorageError
- **WHEN** a caller closes a `JsonlStore` and then invokes `append`, `readStream`, `checkpoint.load`, or `snapshot.save` on its store handles
- **THEN** `isClosed` reports `true`, repeated `close` calls succeed idempotently, and every store operation aborts with `EventStoreError.StorageError`
