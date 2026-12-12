# shared-contracts-verification Specification

## Purpose

Define the pinned offline snapshot of `moonrockz/eventing` shared cross-runtime contracts (`contracts/` `v0.1.0`), the pure Scala sbt manifest and strict JSON validator (`mise run validate:contracts`), and the cross-target JVM/Scala.js/Scala Native contract vector verification suites (`modules/contracts`).

## Requirements

### Requirement: Pinned offline cross-runtime contracts and manifest integrity validation
The repository SHALL store a pinned copy of `moonrockz/eventing` `contracts/` (`v0.1.0`, commit `5cdf1e628ee4c2e8609b33c0603399ac4eed1450`), SHALL record the pin in `PORTING.md`, and SHALL provide a Scala sbt validator (`validateContracts` / `mise run validate:contracts`) verifying semver `VERSION`, UTF-8 byte-sorted SHA-256 `MANIFEST.sha256`, and valid JSON syntax for every `.json` file.

#### Scenario: Manifest validator passes on intact contracts and rejects tampering or unsorted entries
- **WHEN** `mise run validate:contracts` runs against the committed `contracts/` directory
- **THEN** validation succeeds with zero errors, and a negative test modifying a contract byte or disordering `MANIFEST.sha256` fails validation with a clear diagnostic

### Requirement: Cross-target core primitive boundary contract verification
The system SHALL embed `contracts/core/v1/primitives.json` via sbt test source generation with zero duplicated fixture files and SHALL execute every vector across JVM, Scala.js, and Scala Native against `StreamId`, `StreamType`, `EventId`, `EventType`, `CorrelationId`, `CausationId`, `ProjectionName`, `ContentType`, `StreamVersion`, `GlobalPosition`, `SnapshotVersion`, `Timestamp`, `SchemaVersion`, `BatchSize`, and `RetryPolicy`.

#### Scenario: All 340 core primitive contract vectors pass identically on JVM, Scala.js, and Scala Native
- **WHEN** `CorePrimitivesContractTest` runs on JVM, Scala.js, and Scala Native
- **THEN** every valid sample parses to the exact expected value and every invalid sample fails with the exact expected typed error variant and UTF-16 length metadata

### Requirement: Cross-target wire and PostgreSQL contract vector verification
The system SHALL verify every section of `contracts/wire/v1/vectors.json` (`wireVersion: 1`) and all 28 sections of `contracts/postgres/v1/wire-vectors.json` (`wireVersion: 1`) across JVM, Scala.js, and Scala Native against the corresponding Scala domain types, preserving 64-bit decimal strings above `2^53 - 1`, `__proto__` metadata keys, and wire-level non-finite double string tokens (`"NaN"`, `"Infinity"`, `"-Infinity"`) while recording intentional Scala adapter differences in `design.md`.

#### Scenario: Wire and PostgreSQL golden vectors verify across all three targets with recorded adapter differences
- **WHEN** `WireVectorsContractTest` and `PostgresWireContractTest` run on JVM, Scala.js, and Scala Native
- **THEN** every core, JSONL, SQLite, IndexedDB, and PostgreSQL vector decodes into valid Scala domain types and matches its canonical wire representation, with documented Scala adapter differences (`SqliteDatabase` bind-time `NaN` rejection, `PgParam.Float64` bind-time non-finite rejection, `PgCoordinatorError`/`PgListenerError` transport consolidation, unit `LeaseAlreadyReleased`, `CatchUpStatus.Delivered` via `GapCatchUpSummary`, and `PgListenerError.InvalidPayload` shape) explicitly recorded
