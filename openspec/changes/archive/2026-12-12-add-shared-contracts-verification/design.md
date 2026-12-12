# Design: `add-shared-contracts-verification`

## Architecture and Module Boundary

- **`contracts/` (root directory)**: Verbatim offline copy of `moonrockz/eventing` `contracts/` at pinned commit `5cdf1e628ee4c2e8609b33c0603399ac4eed1450` (`VERSION = 0.1.0`). Files stay byte-for-byte identical so `MANIFEST.sha256` verifies offline without network access.
- **`project/ContractsPlugin.scala` (Scala sbt automation, `CODING_STANDARDS.md` §5)**:
  - Registers sbt command/task `validateContracts` (`mise run validate:contracts`), added to `mise run validate` so `mise run check` and CI `Lint and validate` always verify contract integrity.
  - Checks:
    1. `contracts/VERSION` matches `^\d+\.\d+\.\d+$` (strict `MAJOR.MINOR.PATCH` semver with no leading zeros on multi-digit components).
    2. `contracts/MANIFEST.sha256` has one `<64-hex-sha256>  <relative-path>` line per file under `contracts/` (excluding `MANIFEST.sha256`), sorted strictly in UTF-8 byte (`LC_ALL=C`) order, with zero duplicates, zero missing files, zero extra entries, and exact SHA-256 digest matches computed via `java.security.MessageDigest("SHA-256")`.
    3. Every `.json` file under `contracts/` parses cleanly as strict RFC 8259 JSON via a pure Scala JSON syntax validator in `ContractsPlugin`.
  - Also exposes a pure helper `ContractsPlugin.generateFixtureSource(contractsDir, managedDir)` used by `modules/contracts` (`Test / sourceGenerators`) to emit `ContractFixtures.scala` embedding each contract file's exact UTF-8 text (chunked safely under JVM 64 KiB string-constant limits). This keeps `contracts/` as the sole source of truth while running identically on JVM, Scala.js, and Scala Native without filesystem I/O.
- **`modules/contracts` (`eventing-contracts-verify`, cross-project JVM / JS / Native, `publish / skip := true`)**:
  - Depends on `core`, `jsonl`, `sqlite`, `postgres`, and `indexeddbCore` plus `kyo("kyo-schema-json")` and `kyo("kyo-test")`.
  - Contains three `kyo.test.Test` suites executed on JVM, Scala.js, and Scala Native:
    1. `CorePrimitivesContractTest`: Parses `contracts/core/v1/primitives.json` with `kyo-schema-json` (`Json.decode[Structure.Value]`) and checks every sample across all 7 identifier kinds (`StreamId`, `StreamType`, `EventId`, `EventType`, `CorrelationId`, `CausationId`, `ProjectionName`), `ContentType`, 3 positive `Int64` kinds (`StreamVersion`, `GlobalPosition`, `SnapshotVersion`), `Timestamp`, 2 positive `Int32` kinds (`SchemaVersion`, `BatchSize`), and `RetryPolicy`.
    2. `WireVectorsContractTest`: Parses `contracts/wire/v1/vectors.json` (`wireVersion == 1`), builds Scala domain values for every core, JSONL, SQLite, and IndexedDB section, and verifies canonical externally tagged camelCase wire encoding and decoding round-trip equality against the contract vectors (including 64-bit decimal strings above `2^53 - 1`, `__proto__` metadata keys, and non-finite IEEE-754 double tokens `"NaN"`, `"Infinity"`, `"-Infinity"`).
    3. `PostgresWireContractTest`: Parses `contracts/postgres/v1/wire-vectors.json` (`wireVersion == 1`) and verifies all 28 PostgreSQL contract sections against `eventing-postgres` domain types (`PgConnectionConfig`, `PoolConfig`, `PgSchemaName`, `TablePrefix`, `PgChannelName`, `PgTxSnapshot`, `EventNotification` including direct `toJsonString`/`parseJson` round-trip checks, `GapPolicy`, `PendingGap`, `SkippedGap`, `CatchUpStatus`, `PgParam`, `RawSql`, `PgSql`, `PgQuery`, `AdvisoryLockKey`, `LeaseAcquisition`, `NotificationPollResult`, `GapCatchUpSummary`, and error types including `SqlStateError`, `PgSnapshotError`, `PgConfigError`, `PgConnectionConfigError`, `PgCoordinatorError`, `PgListenerError`), plus structural validation of MoonBit bridge-only sections (`clockModes`, `statements`, `dbValues`, `dbRow`, `execResult`, `bridgeErrors`).

## Decisions

| Label | Decision | Rationale |
| --- | --- | --- |
| Call | Embed `contracts/` via sbt `Test / sourceGenerators` instead of duplicating JSON or reading from disk | Single source of truth under `contracts/`, zero drift, identical pure execution on JVM, Scala.js, and Scala Native. |
| Call | Keep `modules/contracts` as an aggregated cross-target verification module (`publish / skip := true`) | Every `mise run test` and CI matrix job (`jvm`, `js`, `native`) executes all contract vector tests automatically with non-zero `[test-counts]`. |
| Call | Validate `bridgeErrors` and `clockModes` structurally while round-tripping all native Scala domain sections | `bridgeErrors` and `clockModes` describe MoonBit's FFI/C-ABI wire bridge (`moonrockz/eventing`), whereas native `eventing-scala` passes `EventClock` directly; structural checks still verify contract schema integrity. |
| Call | Record intentional `PgCoordinatorError.LeaseAlreadyReleased` shape difference | In `eventing-scala`, `PgCoordinatorError.LeaseAlreadyReleased` is a unit case because the caller already holds `PgLeaderLease.lockKey`, whereas MoonBit's wire contract embeds `lockKey` inside `leaseAlreadyReleased`. `PostgresWireContractTest` verifies `LeaseAlreadyReleased` directly and separately checks `AdvisoryLockKey.fromLong` preserves the negative 64-bit fixture key. |
