# Proposal: Port `postgres-conformance-testing` to `eventing-postgres`

## Why

Pure unit and property-law tests verify PostgreSQL configuration, DDL, codecs, error classification,
JSONB escaping, notifications, and sequence-gap state transitions without Docker, but real
PostgreSQL guarantees — single-roundtrip `append_events`, `SQLSTATE 23505` concurrent races,
`JSONB`/`'json_raw'`/`BYTEA` round-trips, `LISTEN`/`NOTIFY` frame delivery, MVCC `pg_snapshot_xmin`
sequence-gap recovery, transactional inline projections, savepoint recovery, and session advisory
lock failover — MUST be verified against a real PostgreSQL 16 server across JVM, Scala.js (Node.js),
and Scala Native and enforced by CI `ci-ok`.

## What Changes

- Port the full Wave B `EventStoreConformanceSuite` (all 7 shared conformance checks + isolated
  schema-per-test cleanup) into `PgConformanceTest.scala` plus `PgEventStoreIntegrationTest.scala`
  (covering `append_events` concurrency races, `'json_raw'` `\u0000` round-trip, stream archiving,
  and schema bootstrap idempotency).
- Port ALL 17 Gherkin acceptance scenarios from `moonrockz/eventing` `v0.5.0`
  `tests/postgres-acceptance/features/*.feature` into three real-PostgreSQL acceptance suites:
  - `PgInlineProjectionsAcceptanceTest.scala` (all 8 scenarios from `postgres_inline_projections.feature`)
  - `PgLeaderCoordinationAcceptanceTest.scala` (all 4 scenarios from `postgres_leader_coordination.feature`)
  - `PgListenAndGapsAcceptanceTest.scala` (all 5 scenarios from `postgres_listen_and_gaps.feature`)
- Isolate real-PostgreSQL suites cleanly from default `mise run test` (via `modules/postgres-it` or
  dedicated `postgresIntegration` sbt subproject so default `mise run test` runs all pure
  `eventing-postgres` unit & law suites without Docker, while `mise run test:docker` starts an
  ephemeral `postgres:16-alpine` Docker container with `trap` cleanup and runs the real-PostgreSQL
  conformance + acceptance suites across JVM, Scala.js (Node.js), AND Scala Native!).
- Add `test:docker` mise task (`.config/mise/config.toml` + `scripts/test-docker.sh`) with explicit
  local skip notice when Docker is unavailable and hard non-zero failure when
  `EVENTING_REQUIRE_DOCKER=true`, and wire a `test-docker` job (running with
  `EVENTING_REQUIRE_DOCKER=true`) into `.github/workflows/ci.yml` as a required dependency of `ci-ok`.

## Capabilities

### New Capabilities

- `postgres-conformance-testing`: Real-PostgreSQL conformance and acceptance verification across
  JVM, Scala.js (Node.js), and Scala Native, `mise run test:docker` orchestration, and CI `ci-ok`
  enforcement.

## Impact

- Adds `modules/postgres-it` (or `postgresIt` cross-project) for Docker-backed real-PostgreSQL
  conformance & acceptance suites so default `mise run test` never fails when Docker is absent.
- Adds `mise run test:docker` and a `test-docker` job in `.github/workflows/ci.yml` required by
  `ci-ok`.
