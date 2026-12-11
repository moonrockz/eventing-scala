# in-memory-event-store Specification

## Purpose

Defines the deterministic in-memory `EventStore`, `CheckpointStore`, and `SnapshotStore`
implementations in `eventing-memory` supporting both direct `Sync` testing without an async
scheduler and full `EventStore` / `CheckpointStore` / `SnapshotStore` contract compliance across
the JVM, Scala.js, and Scala Native. Ported from `in-memory-event-store` of `moonrockz/eventing`
at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Dual synchronous and async EventStore interface
The system SHALL provide `InMemoryEventStore` exposing both direct `Sync` methods (`appendSync`, `readStreamSync`, `readAllSync`, `streamVersionSync`) for zero-ceremony unit tests without an async fiber runtime and an `EventStore` trait implementation backed by identical storage semantics.

#### Scenario: Synchronous append and read require no event loop
- **WHEN** a unit test constructs an `InMemoryEventStore` with a deterministic `EventClock` and calls its `Sync` append and read methods
- **THEN** events are stored, versioned, and returned under `Sync` with no async fiber runtime or scheduler

#### Scenario: Async EventStore trait calls observe identical state
- **WHEN** events are appended through the `EventStore` trait on `InMemoryEventStore` and read through `Sync` methods (or vice versa)
- **THEN** both views observe the exact same streams, versions, and global positions

### Requirement: Deterministic timestamping via explicit Clock
When `InMemoryEventStore` records a non-empty appended batch, it SHALL obtain the recorded `Timestamp` exclusively from the `EventClock` supplied at store construction and SHALL assign strictly increasing `GlobalPosition` values starting from `1`.

#### Scenario: Identical inputs and clock produce identical StoredEvent records
- **WHEN** two `InMemoryEventStore` instances receive a fixed `EventClock` or independently initialized deterministic `EventClock` instances producing the same timestamp sequence, and the same sequence of appends
- **THEN** every resulting `StoredEvent` has identical `StreamVersion`, `GlobalPosition`, and `Timestamp` values on the JVM, Scala.js, and Scala Native

### Requirement: In-memory CheckpointStore and SnapshotStore implementations
The system SHALL provide `InMemoryCheckpointStore` and `InMemorySnapshotStore` implementations supporting both direct `Sync` access (`loadSync`, `saveSync`) and the `CheckpointStore` and `SnapshotStore` traits with no external dependencies beyond `eventing-core`.

#### Scenario: In-memory checkpoints and snapshots isolate keys
- **WHEN** two projections save different checkpoints or two streams save different snapshots
- **THEN** each `ProjectionName` and `StreamId` retrieves only its own latest saved value

### Requirement: Isolation against caller mutation
`InMemoryEventStore` SHALL return immutable `Chunk` results and immutable `StoredEvent` values so caller operations on returned data cannot alter stored history.

#### Scenario: Subsequent appends do not invalidate earlier read snapshots
- **WHEN** a caller reads a stream at version `2` and later appends a third event
- **THEN** the earlier read result still contains exactly the two events at versions `1` and `2`
