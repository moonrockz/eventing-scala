# Tasks

Bead: `eventing-scala-9gj.4.8`

## 1. Integration module, Docker script, and CI gate

- [ ] 1.1 Wire `modules/postgres-it` (`postgresItJVM`, `postgresItJS`, `postgresItNative`) in
  `build.sbt` forwarding `EVENTING_PG_*` environment variables on JVM (`Test / fork := true`),
  Scala.js (`NodeJSEnv`), and Scala Native, and keep `modules/postgres-it` compiled in `mise run build`
  and formatted/checked in `mise run lint` while excluded from default Docker-free `mise run test`.
- [ ] 1.2 Add `scripts/test-docker.sh` and `test:docker` / `test:docker:jvm` / `test:docker:js` /
  `test:docker:native` tasks in `.config/mise/config.toml` with ephemeral `postgres:16-alpine`
  container lifecycle (`trap` cleanup, `pg_isready`, `max_connections=200`), explicit local skip
  notice when Docker is unavailable, and non-zero failure when `EVENTING_REQUIRE_DOCKER=true`.
- [ ] 1.3 Add `test-docker` job (`EVENTING_REQUIRE_DOCKER=true`, matrix `[jvm, js, native]`) to
  `.github/workflows/ci.yml` and include `test-docker` in `needs` of `ci-ok`.

## 2. Real-PostgreSQL conformance and acceptance suites (7 conformance checks + 17 Gherkin scenarios)

- [ ] 2.1 Add `PgTestSupport.scala` (reads `EVENTING_PG_*`, creates/drops isolated per-test schemas
  via `Scope.ensure`), `PgConformanceTest.scala` (all 7 Wave B conformance checks + aggregate
  isolation), and `PgEventStoreIntegrationTest.scala` (concurrent `Exact`/`Any` races, `'json_raw'`
  `\u0000` event & snapshot round-trips, stream archiving, idempotent/concurrent bootstrap).
- [ ] 2.2 Add `PgInlineProjectionsAcceptanceTest.scala` covering all 8 Gherkin scenarios from
  `postgres_inline_projections.feature`.
- [ ] 2.3 Add `PgLeaderCoordinationAcceptanceTest.scala` covering all 4 Gherkin scenarios from
  `postgres_leader_coordination.feature`.
- [ ] 2.4 Add `PgListenAndGapsAcceptanceTest.scala` covering all 5 Gherkin scenarios from
  `postgres_listen_and_gaps.feature`.

## 3. Verification and review

- [ ] 3.1 Verify `mise run test:docker` passes with non-zero `kyo-test` counts on JVM, Scala.js
  (Node.js), and Scala Native against real `postgres:16-alpine` (and verify missing-Docker skip vs
  `EVENTING_REQUIRE_DOCKER=true` failure behavior).
- [ ] 3.2 Run full `mise run check` (`Strict`) and read-only `code-review`, fixing all confirmed
  findings before merging into `campaign/wave-d-postgres`.
