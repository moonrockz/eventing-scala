# Proposal: Port `postgres-conformance-testing` to `eventing-postgres`

## Why

Porting `postgres-conformance-testing` from `moonrockz/eventing` `v0.5.0`
(`1b9a565a75929469951b1a0e41ad7e5273023b37`) completes Wave D.2 verification for `eventing-postgres`.
While pure unit and property-law tests in `modules/postgres` verify configuration, DDL, codecs,
error classification, JSONB escaping, notifications, SQL guarding, and sequence-gap state transitions
without Docker, real PostgreSQL guarantees — atomic `append_events`, `SQLSTATE 23505` concurrent
races, `JSONB`/`'json_raw'`/`BYTEA` round-trips, `LISTEN`/`NOTIFY` delivery, MVCC reader-fence
sequence-gap recovery, transactional inline projections, savepoint recovery, stream archiving, and
session advisory lock failover — must be verified against a real PostgreSQL 16 server and enforced
by CI `ci-ok`.

## What Changes

- Add an unaggregated integration cross-project `modules/postgres-it` (`postgresItJVM`,
  `postgresItJS`, `postgresItNative`) depending on `postgres`, `testkit % Test`, and
  `conformance % Test`, keeping default `mise run test` Docker-free while wiring explicit
  `Test/compile`, `scalafmtCheckAll`, and `checkKyoDependencies` into `mise run build`,
  `mise run lint`, and `mise run format`, and leaving `eventing-core` untouched.
- Implement a pure Scala sbt plugin `project/PostgresDockerPlugin.scala` (complying with
  `CODING_STANDARDS.md` §5 — zero shell scripts with logic) invoked by `mise run test:docker`
  (`:jvm`, `:js`, `:native`) that manages an ephemeral `postgres:16-alpine` container inside
  `try/finally`, waits for a bounded authenticated TCP `SELECT 1` readiness probe, injects
  `EVENTING_PG_*` via per-run scoped `Test / envVars`, enforces non-zero executed test counts, and
  implements explicit local `SKIP` vs `EVENTING_REQUIRE_DOCKER=true` non-zero failure (plus
  `EVENTING_PG_URL` external-endpoint mode).
- Port all 7 shared Wave B conformance checks (`EventStoreConformanceSuite`) into
  `PgConformanceTest.scala` and add `PgEventStoreIntegrationTest.scala` covering stream archiving,
  legacy `42P13` bootstrap migration, concurrent fresh-schema bootstrap, `JSONB`/`'json_raw'`/`BYTEA`
  and metadata round-trips, JSONB key-order canonicalization, timestamp bounds, `Exact(Long.MaxValue)`,
  changed-payload positional retries, non-positional duplicates, backward page boundaries, corrupt
  rows, lower-value checkpoint/snapshot overwrites, real `23505` savepoint recovery, caught-hook
  rollback + outer commit, size-1 pool cancellation + reuse, and reversed-XID MVCC gap commit and
  rollback tests.
- Port all 17 Gherkin acceptance scenarios from `moonrockz/eventing` `v0.5.0`
  `tests/postgres-acceptance/features/*.feature` into three real-PostgreSQL acceptance suites:
  - `PgInlineProjectionsAcceptanceTest.scala` (all 8 scenarios from `postgres_inline_projections.feature`)
  - `PgLeaderCoordinationAcceptanceTest.scala` (all 4 scenarios from `postgres_leader_coordination.feature`)
  - `PgListenAndGapsAcceptanceTest.scala` (all 5 scenarios from `postgres_listen_and_gaps.feature`)
- Add a three-leg `test-docker` job (`matrix.target: [jvm, js, native]`,
  `EVENTING_REQUIRE_DOCKER: 'true'`) to `.github/workflows/ci.yml` on `ubuntu-latest` and include
  `test-docker` in `needs` of `ci-ok`.

## Out of Scope

- Implementation of `eventing-postgres` production library code (prerequisite changes
  `port-postgres-schema-and-config`, `port-postgres-event-store`,
  `port-postgres-async-coordination`, and `port-postgres-inline-projections`).
- Changes to `eventing-core` or Wave A–C modules.

## Capabilities

### New Capabilities

- `postgres-conformance-testing`: Real-PostgreSQL conformance, integration, and 17-scenario
  acceptance verification, pure Scala `mise run test:docker` sbt orchestration, and CI `ci-ok`
  enforcement.

## Impact

- Adds `modules/postgres-it` and `project/PostgresDockerPlugin.scala`.
- Adds `test:docker`, `test:docker:jvm`, `test:docker:js`, and `test:docker:native` tasks in
  `.config/mise/config.toml` and the `test-docker` matrix job in `.github/workflows/ci.yml`.
- Zero changes to `eventing-core`.
