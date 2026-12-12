# postgres-conformance-testing Specification

## Purpose

Defines the real-PostgreSQL conformance, integration, acceptance, and property-law testing contract
for `eventing-postgres`, including pure Scala Docker-managed PostgreSQL orchestration,
`mise run test:docker`, and CI `ci-ok` enforcement. Ported from `postgres-conformance-testing` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Full Phase 1 EventStore Conformance Suite against real PostgreSQL
The workspace SHALL execute the complete Wave B `EventStoreConformanceSuite` against `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore` backed by a real PostgreSQL container started via Docker with automatic `try/finally` cleanup, authenticated TCP readiness checks, and isolated per-test schemas.

#### Scenario: PostgreSQL passes every Phase 1 conformance check
- **WHEN** `PgConformanceTest` executes against a real PostgreSQL container via `mise run test:docker`
- **THEN** all seven shared conformance checks (optimistic concurrency, stream ordering and pagination, idempotent append retry and duplicate rejection, `readAll` ordering and `StreamType` filtering, read-time upcasting, checkpoint resumption, and snapshot reload equivalence) pass with verified non-zero executed tests on JVM, Scala.js (Node.js), and Linux Scala Native

### Requirement: PostgreSQL-specific acceptance and four-target law suites
The workspace SHALL provide three-target pure property-based laws in `modules/postgres` (without Docker) and real-PostgreSQL integration and acceptance suites in `modules/postgres-it` verifying all 17 Gherkin scenarios (8 inline projections, 4 leader coordination, 5 listen and gaps) plus store integration edge cases against real PostgreSQL.

#### Scenario: Pure PostgreSQL laws run on all three targets without Docker
- **WHEN** `mise run test` executes across JVM, Scala.js, and Scala Native without a Docker Engine
- **THEN** all pure `eventing-postgres` unit and property-law suites compile and pass with non-zero executed tests on every target

#### Scenario: Docker acceptance suite verifies Postgres-specific behaviors end to end
- **WHEN** `mise run test:docker` executes against a real PostgreSQL container
- **THEN** all 17 ported Gherkin acceptance scenarios and the integration suite (stream archiving, legacy migration, `23505` savepoint recovery, size-1 pool cancellation, reversed-XID gap proof, codec/checkpoint/snapshot invariants) pass end to end

### Requirement: Native target gate and explicit Docker availability handling
Real-PostgreSQL integration suites SHALL live in an unaggregated `modules/postgres-it` cross-project excluded from default `mise run test`; when Docker is unavailable locally and `EVENTING_PG_URL` is unset, `mise run test:docker` SHALL print an explicit skip notice and exit 0, and when `EVENTING_REQUIRE_DOCKER=true` is set without `EVENTING_PG_URL`, SHALL fail with a non-zero exit code.

#### Scenario: Default workspace test run skips Docker-backed integration modules
- **WHEN** `mise run test` runs across JVM, Scala.js, and Scala Native without Docker
- **THEN** default `testFull` executes all pure `eventing-postgres` tests and skips `modules/postgres-it` without requiring a running Docker Engine

#### Scenario: Missing Docker Engine skips explicitly locally and fails in CI mode
- **WHEN** `mise run test:docker` runs on a machine without an accessible Docker Engine and without `EVENTING_PG_URL`
- **THEN** it prints an explicit skip notice and exits 0 when `EVENTING_REQUIRE_DOCKER` is unset or false, and prints an explicit error and exits non-zero when `EVENTING_REQUIRE_DOCKER=true`

### Requirement: Dedicated test:docker task script and CI ci-ok gate
The workspace SHALL provide a `test:docker` mise task backed by a pure Scala sbt plugin managing an ephemeral `postgres:16-alpine` container (`try/finally` cleanup, authenticated TCP `SELECT 1` readiness, per-run scoped `Test / envVars`, non-zero test execution guard, or external `EVENTING_PG_URL`) and SHALL run a three-target `test-docker` job with `EVENTING_REQUIRE_DOCKER=true` in `.github/workflows/ci.yml` listed in `needs` of `ci-ok`.

#### Scenario: CI blocks merge when real PostgreSQL tests fail
- **WHEN** a pull request runs GitHub Actions CI on `ubuntu-latest`
- **THEN** the `test-docker` job executes `mise run test:docker` across `jvm`, `js`, and `native` with `EVENTING_REQUIRE_DOCKER=true` against real PostgreSQL, fails if zero tests run or any test fails, and `ci-ok` passes only if `test-docker` and all other required jobs succeed
