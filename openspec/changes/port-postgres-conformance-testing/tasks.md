# Tasks

Bead: `eventing-scala-9gj.4.8`

Prerequisites: `port-postgres-schema-and-config` (`eventing-scala-9gj.4.4`),
`port-postgres-event-store` (`eventing-scala-9gj.4.5`), `port-postgres-async-coordination`
(`eventing-scala-9gj.4.6`), and `port-postgres-inline-projections` (`eventing-scala-9gj.4.7`).

## 1. Integration module, pure Scala Docker sbt plugin, and CI gate

- [ ] 1.1 Wire unaggregated `modules/postgres-it` (`postgresItJVM`, `postgresItJS`,
  `postgresItNative`, `CrossType.Full` with platform `TestPgEnv` reading `process.env` on Scala.js
  and `sys.env` on JVM/Native, `Test / parallelExecution := false`, `Test / fork := true` on JVM)
  in `build.sbt`, and wire explicit `postgresIt{JVM,JS,Native}/Test/compile`,
  `postgresIt{JVM,JS,Native}/Test/scalafmtCheck`, `postgresIt{JVM,JS,Native}/scalafmtAll`, and
  `postgresIt{JVM,JS,Native}/checkKyoDependencies` into `mise run build`, `mise run lint`, and
  `mise run format` while keeping default `mise run test` Docker-free.
- [ ] 1.2 Implement `project/PostgresDockerPlugin.scala` (pure Scala sbt plugin, zero shell scripts
  with logic) and wire `test:docker`, `test:docker:jvm`, `test:docker:js`, and `test:docker:native`
  in `.config/mise/config.toml` with ephemeral `postgres:16-alpine` (`try/finally` removal,
  `max_connections=200`, authenticated TCP `SELECT 1` readiness probe), `EVENTING_PG_URL` external
  mode, per-run scoped `Test / envVars`, non-zero executed test count guard, explicit local `SKIP`
  vs `EVENTING_REQUIRE_DOCKER=true` non-zero failure, and explicit upstream RC7 macOS Native kqueue
  diagnostic.
- [ ] 1.3 Add `test-docker` job (`EVENTING_REQUIRE_DOCKER: 'true'`, `matrix.target: [jvm, js, native]`
  on `ubuntu-latest`, pinned Node.js on `js`, verified `clang` and `libssl-dev` on `native`) to
  `.github/workflows/ci.yml` and include `test-docker` in `needs` of `ci-ok`.

## 2. Real-PostgreSQL conformance, integration, and acceptance suites (7 conformance + 17 Gherkin)

- [ ] 2.1 Add `PgTestSupport.scala` (reads `EVENTING_PG_*` via `TestPgEnv`, creates `ev_t_<unique>`
  isolated schemas with namespaced channels/advisory keys, drops schemas in `Scope.ensure` with
  visible cleanup failure), `PgConformanceTest.scala` (all 7 Wave B conformance checks + aggregate
  isolation), and `PgEventStoreIntegrationTest.scala` (warm append roundtrip, `Exact`/`Any` races,
  real `23505` savepoint recovery, caught-hook rollback + outer commit, `JSONB`/`'json_raw'`/`BYTEA`
  + metadata, JSONB key-order canonicalization, `TIMESTAMPTZ` bounds + `±infinity`,
  `Exact(Long.MaxValue)`, changed-payload positional retry after later append, non-positional
  duplicates, backward page boundaries, corrupt rows, lower-value checkpoint/snapshot overwrites,
  stream archiving, legacy `42P13` migration + concurrent fresh-schema bootstrap + payload checks,
  size-1 pool cancellation + reuse, and reversed-XID MVCC gap commit/rollback tests).
- [ ] 2.2 Add `PgInlineProjectionsAcceptanceTest.scala` mapping all 8 Gherkin scenarios from
  `postgres_inline_projections.feature` to named Kyo test leaves.
- [ ] 2.3 Add `PgLeaderCoordinationAcceptanceTest.scala` mapping all 4 Gherkin scenarios from
  `postgres_leader_coordination.feature` (plus `Long.MinValue` lock key) to named Kyo test leaves.
- [ ] 2.4 Add `PgListenAndGapsAcceptanceTest.scala` mapping all 5 Gherkin scenarios from
  `postgres_listen_and_gaps.feature` to named Kyo test leaves.

## 3. Verification and review

- [ ] 3.1 Verify `mise run test:docker` passes with non-zero executed `kyo-test` counts against
  real `postgres:16-alpine` (JVM and Scala.js locally on macOS; JVM, Scala.js, and Scala Native on
  Linux CI) and verify missing-Docker skip vs `EVENTING_REQUIRE_DOCKER=true` failure and
  `EVENTING_PG_URL` external-endpoint behavior.
- [ ] 3.2 Run full `mise run check` (`Strict`) and read-only `code-review`, fixing all confirmed
  findings before merging into `campaign/wave-d-postgres`.
