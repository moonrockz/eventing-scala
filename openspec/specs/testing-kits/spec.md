# testing-kits Specification

## Purpose

Defines the pure BDD Given-When-Then `Decider` specification kit, deterministic `FakeClock` and
`SequentialIdGenerator` test doubles in `eventing-testkit`, and the shared backend-agnostic
`EventStore` Conformance Suite in `eventing-conformance` reused across in-memory, JSONL, SQLite,
and PostgreSQL stores. Ported from `testing-kits` of `moonrockz/eventing` at the commit pinned in
`PORTING.md`.

## Requirements

### Requirement: Pure BDD Given-When-Then Decider specification kit
The system SHALL provide a pure Given-When-Then specification kit (`Given` -> `when` -> `thenEvents`, `thenNoEvents`, `thenRejected`) in `eventing-testkit` with no Kyo effects and no side effects that executes any `Decider[C, S, E, R]` purely and exposes inspectable outcomes usable with `kyo-test` assertions.

#### Scenario: then_events succeeds when emitted events match expected sequence
- **WHEN** a test runs `Given(decider, history).when(command).thenEvents(expected)` and `decide` emits events equal to `expected`
- **THEN** the specification returns `Result.Success(result)` without error

#### Scenario: then_no_events distinguishes accepted no-op from rejection
- **WHEN** a test calls `thenNoEvents` after a command returns `Result.Success(Chunk.empty)`
- **THEN** the specification returns `Result.Success(result)`, whereas returning `Result.Failure(rejection)` or non-empty `Result.Success(events)` returns `Result.Failure(BddAssertionError)` with a diagnostic mismatch error

#### Scenario: then_rejected verifies exact typed domain rejection
- **WHEN** a test calls `thenRejected(expectedRejection)` after `decide` returns `Result.Failure(actual)`
- **THEN** the specification returns `Result.Success(result)` only when `actual == expectedRejection` and returns `Result.Failure(BddAssertionError)` carrying both expected and actual outcomes otherwise

### Requirement: Deterministic test doubles for Clock and IdGenerator
The testing kit SHALL provide deterministic `EventClock` and `IdGenerator` doubles (`FakeClock` and `SequentialIdGenerator`) in `eventing-testkit` using Kyo `Sync` and typed `Abort` errors for reproducible tests across the JVM, Scala.js, and Scala Native.

#### Scenario: Fake clock advances only when explicitly stepped
- **WHEN** a test reads `FakeClock` twice without advancing it, then advances it by `1000` milliseconds
- **THEN** the first two reads return the initial `Timestamp` and the third read returns `initial + 1000` milliseconds

#### Scenario: SequentialIdGenerator emits deterministic prefixed EventIds
- **WHEN** a test constructs a `SequentialIdGenerator` with a valid prefix (at most `236` UTF-16 code units, with no surrounding whitespace or ASCII control characters) and generates three identifiers through `IdGenerator`
- **THEN** the generated identifiers are `<prefix>-1`, `<prefix>-2`, and `<prefix>-3`, and invalid prefixes abort with a typed `SequentialIdGeneratorError`

### Requirement: Shared backend-agnostic EventStore Conformance Suite
The workspace SHALL provide a shared `EventStore` Conformance Suite in `eventing-conformance` parameterized by a `ConformanceHarness` fixture factory so any `EventStore`, `CheckpointStore`, and `SnapshotStore` implementation executes the identical contract suite.

#### Scenario: Conformance suite verifies all seven contract areas
- **WHEN** the conformance suite runs against a backend factory
- **THEN** it verifies optimistic concurrency, stream ordering and pagination, idempotent append retry, `readAll` global ordering and category filtering, read-time upcasting, checkpoint persistence and catch-up resumption, and snapshot persistence and reload equivalence, and guarantees fixture cleanup even when a check fails

#### Scenario: InMemoryEventStore passes the full conformance suite on all targets
- **WHEN** `eventing-conformance` executes against `InMemoryEventStore`
- **THEN** every conformance check runs and passes on the JVM, Scala.js, and Scala Native with non-zero executed tests on every target
