# postgres-conformance-testing Specification

## Purpose

Defines the real-PostgreSQL conformance, acceptance, and property-law testing contract for
`eventing-postgres`, including Docker-managed PostgreSQL execution across JVM, Scala.js (Node.js),
and Scala Native, `mise run test:docker`, and CI `ci-ok` enforcement. Ported from
`postgres-conformance-testing` of `moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Full Phase 1 EventStore Conformance Suite against real PostgreSQL
The workspace SHALL execute the complete Wave B `EventStoreConformanceSuite` against `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore` backed by a real PostgreSQL container started via Docker with automatic cleanup and isolated per-test schemas.

#### Scenario: PostgreSQL passes every Phase 1 conformance check
- **WHEN** `PgConformanceTest` executes against a real PostgreSQL container via `mise run test:docker`
- **THEN** all seven shared conformance checks (optimistic concurrency, stream ordering and pagination, idempotent append retry and duplicate rejection, `readAll` ordering and `StreamType` filtering, read-time upcasting, checkpoint resumption, and snapshot reload equivalence) pass with non-zero executed tests on JVM, Scala.js, and Scala Native

### Requirement: PostgreSQL-specific acceptance and four-target law suites
The workspace SHALL provide three-target pure property-based laws in `modules/postgres` (covering configuration parsers, DDL builders, JSONB operator escaping, `SQLSTATE 23505` normalization, codecs, and sequence-gap tracking without Docker) and real-PostgreSQL acceptance suites in `modules/postgres-it` verifying all 17 Gherkin scenarios (inline projections, `LISTEN`/`NOTIFY`, sequence gaps, archiving, JSONB `?` queries, and advisory lock leader failover) against real PostgreSQL.

#### Scenario: Pure PostgreSQL laws run on all three targets without Docker
- **WHEN** `mise run test` executes across JVM, Scala.js, and Scala Native without a Docker Engine
- **THEN** all pure `eventing-postgres` unit and property-law suites compile and pass with non-zero executed tests on every target

#### Scenario: Docker acceptance suite verifies Postgres-specific behaviors end to end
- **WHEN** `mise run test:docker` executes against a real PostgreSQL container
- **THEN** all 17 ported Gherkin acceptance scenarios pass end to end, verifying inline projection atomicity and rollback, dedicated-connection `LISTEN`/`NOTIFY` delivery and clean shutdown, concurrent sequence-gap catch-up, stream archiving, JSONB `?` queries, and advisory lock leader failover

### Requirement: Native target gate and explicit Docker availability handling
Real-PostgreSQL integration suites SHALL live in a dedicated `modules/postgres-it` cross-project excluded from default `mise run test`; when Docker is unavailable locally, `mise run test:docker` SHALL print an explicit skip notice rather than failing silently or faking green tests, and when `EVENTING_REQUIRE_DOCKER=true` is set, `mise run test:docker` SHALL fail with a non-zero exit code.

#### Scenario: Default workspace test run skips Docker-backed integration modules
- **WHEN** `mise run test` runs across JVM, Scala.js, and Scala Native without Docker
- **THEN** default `testFull` executes all pure `eventing-postgres` tests and skips `modules/postgres-it` without requiring a running Docker Engine

#### Scenario: Missing Docker Engine skips explicitly locally and fails in CI mode
- **WHEN** `mise run test:docker` runs on a machine without an accessible Docker Engine
- **THEN** it prints an explicit skip notice and exits 0 when `EVENTING_REQUIRE_DOCKER` is unset or false, and prints an explicit error and exits non-zero when `EVENTING_REQUIRE_DOCKER=true`

### Requirement: Dedicated test:docker task script and CI ci-ok gate
The workspace SHALL provide a `test:docker` mise task managing an ephemeral `postgres:16-alpine` container (with `trap` cleanup and `pg_isready` health check, or reusing an externally supplied `EVENTING_PG_URL`) and SHALL run a `test-docker` job with `EVENTING_REQUIRE_DOCKER=true` in `.github/workflows/ci.yml` listed in `needs` of `ci-ok`.

#### Scenario: CI blocks merge when real PostgreSQL tests fail
- **WHEN** a pull request runs GitHub Actions CI
- **THEN** the `test-docker` job executes `mise run test:docker` with `EVENTING_REQUIRE_DOCKER=true` against real PostgreSQL, and `ci-ok` passes only if `test-docker` and all other required jobs succeed
