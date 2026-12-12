# Design: `port-postgres-conformance-testing`

## Architecture

### 1. Dedicated Integration Module (`modules/postgres-it`)
- `lazy val postgresIt = crossProject(JVMPlatform, JSPlatform, NativePlatform).crossType(CrossType.Pure).in(file("modules/postgres-it"))`
  depending on `postgres`, `testkit % Test`, `conformance % Test`, with `publish / skip := true`.
- **Crucial separation**: `postgresIt` is NOT aggregated in `root`'s default `testFull` (or `mise run test` runs the 6 non-Docker modules, while `mise run test:docker` runs `postgresItJVM/testFull`, `postgresItJS/testFull`, `postgresItNative/testFull`!) so:
  - `mise run check` / `mise run test` NEVER fails when Docker is unavailable and STILL compiles `postgresIt` on `mise run build` (`sbt Test/compile` compiles every project if aggregated for compile, OR `build` explicitly compiles `postgresIt` too so integration tests never bit-rot!).
  - Wait: to keep `sbt testFull` (used by `mise run test`) free of Docker tests while `sbt Test/compile` STILL compiles `postgresIt`, we can leave `postgresIt` out of `root` aggregation and have `mise run build` run `sbt "Test/compile; postgresItJVM/Test/compile; postgresItJS/Test/compile; postgresItNative/Test/compile"` and `mise run lint` include `postgresIt` in `scalafmtCheckAll` / `checkKyoDependencies`!
  - Let's verify: `scalafmtCheckAll` only formats aggregated projects unless `postgresIt` is either aggregated or explicitly checked — let's check! If `postgresIt` is NOT aggregated in `root`, we include `postgresItJVM/Test/scalafmtCheck; postgresItJS/Test/scalafmtCheck; postgresItNative/Test/scalafmtCheck` and `postgresItJVM/checkKyoDependencies` etc. in `mise run lint` / `mise run format` / `mise run build`!

### 2. Docker Orchestration (`scripts/test-docker.sh` + `mise run test:docker`)
- Reads `EVENTING_PG_URL` (optional; if set, runs directly against that PostgreSQL instance without
  starting Docker) and `EVENTING_REQUIRE_DOCKER` (default `false`).
- If `EVENTING_PG_URL` is unset:
  1. Checks `docker info >/dev/null 2>&1`.
  2. If unavailable:
     - If `EVENTING_REQUIRE_DOCKER=true`: prints an explicit error and exits `1`.
     - Otherwise: prints an explicit skip notice (`SKIP: Docker Engine unavailable ...`) and exits `0`.
  3. Starts an ephemeral `postgres:16-alpine` container bound to `127.0.0.1:0:5432` (random free
     host port, `POSTGRES_USER=eventing`, `POSTGRES_PASSWORD=eventing`, `POSTGRES_DB=eventing`,
     `max_connections=200` so concurrent JVM/JS/Native suites never exhaust connections!), registers
     `trap 'docker rm -f "$CID" >/dev/null 2>&1 || true' EXIT`, discovers the mapped port via
     `docker port "$CID" 5432`, and waits until `pg_isready -U eventing -d eventing` succeeds.
  4. Exports `EVENTING_PG_HOST=127.0.0.1`, `EVENTING_PG_PORT=<port>`, `EVENTING_PG_USER=eventing`,
     `EVENTING_PG_PASSWORD=eventing`, `EVENTING_PG_DATABASE=eventing` to sbt (`Test / envVars` on
     `postgresItJVM` with `fork := true`, `NodeJSEnv` `env` on `postgresItJS`, and `Test / envVars`
     on `postgresItNative`!).
  5. Runs `sbt "postgresItJVM/testFull; postgresItJS/testFull; postgresItNative/testFull"` (or
     single target via `mise run test:docker:jvm` / `:js` / `:native`!).
- Every test case creates a unique isolated `PgSchemaName` (`ev_t_<unique>`) via `PgSchemaBootstrap`
  and drops it (`DROP SCHEMA "<name>" CASCADE`) in `Scope.ensure` so tests can run in parallel
  across JVM, Scala.js, and Scala Native with zero cross-test interference!

### 3. Ported Suites in `modules/postgres-it` (17/17 Acceptance Scenarios + 7/7 Conformance Checks)
1. **`PgConformanceTest.scala`**: Runs `EventStoreConformanceSuite` (all 7 checks + aggregate
   isolation check) against real PostgreSQL with per-check isolated schemas.
2. **`PgEventStoreIntegrationTest.scala`**: Verifies single-roundtrip `append_events`, concurrent
   `Exact(v)` and `Any` races, `'json_raw'` `\u0000` event & snapshot round-trips, stream archiving
   (`archiveStream` / `isStreamArchived` / `InvalidStream`), idempotent `PgSchemaBootstrap`
   (including concurrent bootstrap under `pg_advisory_xact_lock`), and `PgCheckpointStore` /
   `PgSnapshotStore` upserts.
3. **`PgInlineProjectionsAcceptanceTest.scala`**: All 8 scenarios from
   `postgres_inline_projections.feature`.
4. **`PgLeaderCoordinationAcceptanceTest.scala`**: All 4 scenarios from
   `postgres_leader_coordination.feature`.
5. **`PgListenAndGapsAcceptanceTest.scala`**: All 5 scenarios from
   `postgres_listen_and_gaps.feature`.

### 4. CI Integration (`.github/workflows/ci.yml`)
- Add `test-docker` job (matrix `target: [jvm, js, native]` or single `test-docker` job on
  `ubuntu-latest` with `EVENTING_REQUIRE_DOCKER: 'true'` running `mise run test:docker:${{ matrix.target }}`
  or `mise run test:docker`), and add `test-docker` to `needs: [lint, test, test-docker]` of `ci-ok`!
- Using a 3-way matrix `target: [jvm, js, native]` for `test-docker` keeps wall-clock CI time fast
  (parallelized just like `test`) and proves real PostgreSQL on JVM, Scala.js (Node.js), AND Scala
  Native on every PR!

## Decisions

- **Docker CLI ephemeral container vs `testcontainers-java` (`Call`)**: Using an ephemeral Docker
  `postgres:16-alpine` container managed by `scripts/test-docker.sh` (with `trap` cleanup) works
  identically across JVM, Scala.js (Node.js), AND Scala Native — whereas `testcontainers-java` is
  JVM-only. Also supports `EVENTING_PG_URL` / `EVENTING_PG_*` env vars for external/CI databases.
- **Separate `modules/postgres-it` cross-project (`Call`)**: Keeps default `mise run test` 100%
  Docker-free while still compiling and formatting `modules/postgres-it` in `mise run build` and
  `mise run lint`.
- **Per-test unique schema isolation (`Call`)**: Each test allocates a unique `PgSchemaName` and
  drops it in `Scope.ensure`, eliminating shared-table flakiness under parallel Kyo test execution.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Container orchestration | `moonrockz/testcontainers-postgres@0.1.0` (native-only) + `scripts/test-docker.mbtx` | `scripts/test-docker.sh` + `mise run test:docker` running `postgres:16-alpine` across JVM, Scala.js (Node.js), and Scala Native | `Call` — enables real-PostgreSQL testing on all 3 Scala targets instead of native-only |
| Target matrix for Docker tests | Native-only (`supported_targets = "native"`) | All 3 targets (`postgresItJVM`, `postgresItJS`, `postgresItNative`) | `Owner` (2026-12-11) — `kyo-sql-postgres` targets JVM, Scala.js, and Scala Native |
| Law suite targets | Four MoonBit targets (`wasm`, `wasm-gc`, `js`, `native`) | Three Scala targets (`JVM`, `Scala.js`, `Scala Native`) | `Owner` (2026-12-10) — Scala target matrix in `PORTING.md` |
| Task script language | MoonBit `.mbtx` (`scripts/test-docker.mbtx`) | POSIX shell script (`scripts/test-docker.sh`) invoked from `.config/mise/config.toml` | `Call` — `eventing-scala` uses `.config/mise/config.toml` tasks directly (no MoonBit toolchain) |
