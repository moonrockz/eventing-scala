# postgres-event-store Specification

## Purpose

Defines the durable PostgreSQL implementations of the Wave B `EventStore`, `CheckpointStore`, and
`SnapshotStore` contracts (`event-store-contract`), including atomic `append_events` execution,
structured `SQLSTATE 23505` error normalization, lossless canonical payload and metadata
persistence, and stream archiving. Ported from `postgres-event-store` of `moonrockz/eventing` at
the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Single-roundtrip atomic append with ExpectedVersion enforcement
When `append` writes a non-empty batch of `ProposedEvent` values to PostgreSQL, the store SHALL evaluate `ExpectedVersion` (`Any`, `NoStream`, `StreamExists`, or `Exact(StreamVersion)`), insert all events with consecutive `stream_version` values and monotonically increasing `BIGSERIAL` `seq_id` values, update stream metadata, and return assigned `seq_id` and `stream_version` values atomically in one SQL invocation (executing in a single network roundtrip on a prepared-statement cache hit).

#### Scenario: Concurrent appends on one stream enforce optimistic concurrency
- **WHEN** two concurrent callers execute `append` against the same stream with the same `ExpectedVersion.Exact(v)` and distinct `EventId` batches
- **THEN** exactly one append commits with consecutive `stream_version` values starting at `v + 1`, and the other aborts with `EventStoreError.ConcurrencyConflict` without committing partial events

#### Scenario: Concurrent first appends with ExpectedVersion::Any both succeed
- **WHEN** two concurrent callers append distinct batches to an absent stream using `ExpectedVersion.Any`
- **THEN** the stream-creation race is resolved by locking the committed stream row and appending against its current version so both batches persist atomically with consecutive non-overlapping `StreamVersion` values and zero `ConcurrencyConflict` errors

#### Scenario: Empty append validates ExpectedVersion without allocating positions
- **WHEN** `append` receives an empty `ProposedEvent` batch with an `ExpectedVersion`
- **THEN** the store checks `ExpectedVersion` against the current stream state, aborts with `EventStoreError.ConcurrencyConflict` on mismatch (including `Exact(Long.MaxValue)` without integer overflow), and returns an empty `AppendResult` without consuming `seq_id` values on match

### Requirement: Idempotent append retry and duplicate EventId rejection
When `append` encounters duplicate `EventId` values within one batch or conflicting reuse on a stream, the store SHALL abort with `EventStoreError.DuplicateEventId` without writing events; when retried with the exact committed `EventId` sequence at the pre-append `ExpectedVersion`, the store SHALL return the original `AppendResult` without duplicating rows.

#### Scenario: Duplicate EventId inside one batch fails before database write
- **WHEN** a caller supplies two `ProposedEvent` values carrying the same `EventId` in a single `append` call
- **THEN** the store rejects the batch with `EventStoreError.DuplicateEventId` before touching PostgreSQL and persists zero rows

#### Scenario: Retrying an already committed batch returns the original AppendResult
- **WHEN** a caller appends `[e1, e2]` with `ExpectedVersion.NoStream`, later appends `[e3]`, and retries `[e1, e2]` with `ExpectedVersion.NoStream` (even with changed payload, metadata, or timestamp)
- **THEN** PostgreSQL returns the originally committed `StreamVersion`, `GlobalPosition`, canonical `Payload`, `EventMetadata`, and `Timestamp` values and the stream still contains only `[e1, e2, e3]`

### Requirement: Structured PostgreSQL unique violation normalization
When `kyo-sql-postgres` reports a `SqlServerException` with `sqlState == "23505"`, the store SHALL normalize that failure into a stream-creation retry for `ExpectedVersion.Any`, an idempotent `AppendResult`, `EventStoreError.DuplicateEventId`, or `EventStoreError.ConcurrencyConflict` using structured SQLSTATE and constraint fields plus stream state inspection without matching on error message text.

#### Scenario: SQLSTATE 23505 on ExpectedVersion::Any stream creation retries against committed row
- **WHEN** a unique violation with `sqlState == "23505"` occurs during stream creation for `ExpectedVersion.Any` with non-duplicate `EventId`s
- **THEN** the store retries by locking the now-existing stream row and appending against its current version instead of aborting with `EventStoreError.ConcurrencyConflict`

#### Scenario: SQLSTATE 23505 on stream version conflict maps to ConcurrencyConflict
- **WHEN** a unique violation with `sqlState == "23505"` occurs for non-matching concurrent `EventId`s
- **THEN** the store aborts with `EventStoreError.ConcurrencyConflict` carrying the `StreamId`, `ExpectedVersion`, and observed actual `StreamVersion`

#### Scenario: SQLSTATE 23505 on conflicting EventId maps to DuplicateEventId
- **WHEN** a unique violation with `sqlState == "23505"` occurs because an incoming `EventId` already exists outside an idempotent retry prefix
- **THEN** the store aborts with `EventStoreError.DuplicateEventId` carrying the `StreamId` and colliding `EventId`

### Requirement: Stream reading, global log reading, and lossless payload round-trip
The PostgreSQL `EventStore` SHALL implement `readStream` (`Forward` and `Backward`, optional `fromVersion`, optional `batchSize`), `readAll` (ordered by `seq_id` over committed-visible events, optional `afterPosition`, optional `streamType`, optional `batchSize`; resumable concurrent consumption uses `GapAwareCatchUp`), and `streamVersion`, preserving canonical JSONB and binary payloads, `EventMetadata`, `SchemaVersion`, and checked finite `EventClock` timestamps without loss.

#### Scenario: JSONB and binary payloads round-trip with full metadata fidelity
- **WHEN** a caller appends events carrying `Payload.Json` (with arbitrary object key ordering) and `Payload.Binary` with a `ContentType`, `CorrelationId`, `CausationId`, and custom metadata entries using an injected `EventClock`
- **THEN** reading the stream returns identical canonical `Payload`, `EventMetadata`, `SchemaVersion`, and `Timestamp` values

#### Scenario: JSON payloads containing NUL escapes round-trip losslessly as Payload::Json
- **WHEN** a caller persists an event or snapshot carrying a valid `Payload.Json` value containing `\u0000`
- **THEN** the store persists it via the `'json_raw'` fallback (`BYTEA`) without PostgreSQL JSONB rejection and decodes it back as the exact canonical `Payload.Json` value

#### Scenario: Global log read_all filters by StreamType in strict seq_id order
- **WHEN** events are appended across streams of `StreamType` `"account"` and `"ledger"` and `readAll` filters by `"account"` with a `BatchSize`
- **THEN** paginated `readAll` calls return only `"account"` events in strictly increasing `GlobalPosition` order with no duplicates

### Requirement: Stream archiving
The PostgreSQL store SHALL support marking an existing stream as archived (`is_archived = true`), rejecting subsequent appends to that stream with `EventStoreError.InvalidStream` while keeping historical events readable via `readStream`.

#### Scenario: Appending to an archived stream fails while reads continue to work
- **WHEN** a stream with committed events is archived via `archiveStream` and a caller attempts to `append` a new event to it
- **THEN** `append` aborts with `EventStoreError.InvalidStream`, no event is written, `isStreamArchived` returns `true`, and `readStream` continues to return the stream's historical events

### Requirement: Durable PostgreSQL CheckpointStore and SnapshotStore
The system SHALL implement the Wave B `CheckpointStore` trait against the `event_progression` table and the Wave B `SnapshotStore` trait against the `snapshots` table with atomic upsert semantics.

#### Scenario: Checkpoint upsert persists latest GlobalPosition per ProjectionName
- **WHEN** `PgCheckpointStore.save` stores `GlobalPosition(10)` and later `GlobalPosition(25)` (or overwrites with a lower position) for a `ProjectionName`
- **THEN** `PgCheckpointStore.load` returns `Maybe.Present` with the latest saved `GlobalPosition` while other projection names remain unaffected

#### Scenario: Snapshot upsert replaces prior snapshot for the same StreamId
- **WHEN** `PgSnapshotStore.save` stores a `Snapshot` at `StreamVersion(5)` and later at `StreamVersion(12)` (or overwrites with a lower version) for the same `StreamId`
- **THEN** `PgSnapshotStore.load` returns `Maybe.Present` with the latest saved `Snapshot` and matching `SchemaVersion`, canonical `Payload`, and checked `Timestamp`
