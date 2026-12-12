# Design: `port-postgres-conformance-testing`

## Architecture

### 1. Dedicated Integration Module (`modules/postgres-it`)
- `lazy val postgresIt = crossProject(JVMPlatform, JSPlatform, NativePlatform).crossType(CrossType.Full).in(file("modules/postgres-it"))`
  (sharing test sources in `shared/src/test/scala` with tiny platform `TestPgEnv` shims in
  `jvm/`, `js/`, and `native/` so Scala.js reads `js.Dynamic.global.process.env` while JVM and
  Scala Native read `scala.sys.env`), depending on `postgres`, `testkit % Test`, and
  `conformance % Test`, with `publish / skip := true` and `Test / parallelExecution := false`.
- **Unaggregated isolation**: `postgresIt` is intentionally NOT aggregated in `root` so default
  `sbt testFull` (`mise run test` and `mise run check`) remains 100% Docker-free. To prevent
  integration test bit-rot and satisfy workspace formatting and dependency checks:
  - `mise run build` explicitly compiles `postgresItJVM/Test/compile`, `postgresItJS/Test/compile`,
    and `postgresItNative/Test/compile`.
  - `mise run lint` explicitly checks `postgresItJVM/Test/scalafmtCheck`,
    `postgresItJS/Test/scalafmtCheck`, `postgresItNative/Test/scalafmtCheck`, and
    `postgresIt{JVM,JS,Native}/checkKyoDependencies` (since root `scalafmtCheckAll` only covers
    aggregated projects).
  - `mise run format` formats `postgresIt` sources alongside root sources.
  - This integration-only non-aggregation is recorded as an explicit exception to
    `CODING_STANDARDS.md` §4 (which requires ordinary library modules to be aggregated in `root`).

### 2. Pure Scala Docker Orchestration (`project/PostgresDockerPlugin.scala` + `mise run test:docker`)
- Complies strictly with `CODING_STANDARDS.md` §5 (zero shell scripts with logic).
- Exposes sbt commands `testDocker`, `testDockerJvm`, `testDockerJs`, and `testDockerNative`
  invoked by `.config/mise/config.toml` tasks `test:docker`, `test:docker:jvm`, `test:docker:js`,
  and `test:docker:native`.
- Execution algorithm:
  1. Reads `EVENTING_PG_URL` (optional) and `EVENTING_REQUIRE_DOCKER` (default `false`).
  2. **External endpoint mode (`EVENTING_PG_URL` set)**: parses connection settings (`EVENTING_PG_*`)
     from the URL, runs an authenticated TCP readiness probe against it, and executes the requested
     `postgresIt*` test legs without starting Docker (ignoring Docker daemon absence even when
     `EVENTING_REQUIRE_DOCKER=true` because an explicit PostgreSQL endpoint was supplied).
  3. **Managed Docker mode (`EVENTING_PG_URL` unset)**:
     - Probes `docker info`.
     - If unavailable: when `EVENTING_REQUIRE_DOCKER=true`, logs an explicit error and fails the
       sbt command (non-zero exit); otherwise logs an explicit `SKIP: Docker Engine unavailable ...`
       notice and returns cleanly (exit 0).
     - Starts an ephemeral `postgres:16-alpine` container bound to `127.0.0.1:0:5432`
       (`POSTGRES_USER=eventing`, `POSTGRES_PASSWORD=eventing`, `POSTGRES_DB=eventing`,
       `-c max_connections=200`) inside a Scala `try/finally` block that always removes the
       container (`docker rm -f <cid>`) on success, failure, or exception.
     - Discovers the mapped TCP host port via `docker port <cid> 5432`, then polls a bounded
       authenticated TCP query (`SELECT 1` over `127.0.0.1:<port>` via `psql` or container TCP
       check, NOT Unix-socket `pg_isready` alone, which can report ready while TCP still refuses
       connections).
  4. Injects `EVENTING_PG_HOST`, `EVENTING_PG_PORT`, `EVENTING_PG_USER`, `EVENTING_PG_PASSWORD`,
     and `EVENTING_PG_DATABASE` into the executed sbt state via per-run scoped `Test / envVars`
     (with `Test / fork := true` on JVM, `NodeJSEnv` / `Test / envVars` on Scala.js using
     `Def.uncached` if customized, and `Test / envVars` on Scala Native) so warm sbt servers never
     serve stale inherited environment variables.
  5. **Non-zero test execution guard**: attaches an sbt `TestReportListener` (or inspects fresh
     test execution events / JUnit XML output) during each target leg and fails the command if zero
     tests were executed or any test failed, preventing false greens from disabled discovery or
     forked-JVM summary quirks.
  6. **Upstream Kyo `1.0.0-RC7` macOS Native kqueue handling**:
     - On Linux hosts (including GitHub Actions `ubuntu-latest`), `testDocker` runs `jvm`, `js`,
       and `native`, and `testDockerNative` executes natively via `epoll`.
     - On macOS hosts, `kyo-net_native0.5_3:1.0.0-RC7` throws
       `kyo.net.NetBackendUnavailableException` (`KqueueBindingsImpl` stub built on Linux).
       `testDocker` runs `jvm` and `js` natively and prints an explicit diagnostic explaining that
       live-TCP Native execution is verified on Linux CI until upstream Kyo ships macOS kqueue
       bindings; invoking `testDockerNative` directly on macOS with `EVENTING_REQUIRE_DOCKER=true`
       fails loudly with that exact diagnostic rather than faking green.

### 3. Test Isolation and Suite Inventory in `modules/postgres-it`
- **`PgTestSupport.scala`**:
  - Reads `EVENTING_PG_*` via platform `TestPgEnv`.
  - Creates a unique `PgSchemaName` prefixed with `ev_t_<unique>` (never `pg_`, which PostgreSQL
    reserves), derives schema-namespaced `PgChannelName` and `AdvisoryLockKey` values so tests
    never collide on cluster-wide `NOTIFY` channels or advisory locks, and runs
    `DROP SCHEMA "<name>" CASCADE` in `Scope.ensure` while surfacing drop failures visibly to the
    test (verifying cleanup after success, failure, and cancellation).
  - `Test / parallelExecution := false` ensures gap-tracking tests never suffer cross-schema
    PostgreSQL snapshot `xmin` interference from unrelated concurrent test writers.
- **5 Real-PostgreSQL Test Suites**:
  1. **`PgConformanceTest.scala`**: All 7 shared Wave B conformance checks from
     `EventStoreConformanceSuite` (optimistic concurrency, stream ordering and pagination,
     idempotent append retry and duplicate rejection, `readAll` ordering and `StreamType`
     filtering, read-time upcasting, checkpoint resumption, snapshot reload equivalence) plus
     aggregate stream isolation.
  2. **`PgEventStoreIntegrationTest.scala`**:
     - Warm single-roundtrip `append_events` verification (plus `Exact` and `Any` concurrent races)
     - Real `SQLSTATE 23505` savepoint recovery and caught-hook rollback + outer commit verification
     - `JSONB`, `'json_raw'` (`\u0000` in event payload, snapshot payload, and custom metadata), and
       `BYTEA` binary round-trips with full `EventMetadata` and `EventClock`
     - JSONB key-order canonicalization across fresh append, read, and idempotent retry
     - Checked `TIMESTAMPTZ` boundary and `±infinity` stored-row rejection
     - `Exact(Long.MaxValue)` mismatch conflict without `22003` overflow
     - Positional retry with changed payload and metadata after a later append, non-positional
       duplicate `EventId`, backward page boundaries, and corrupt stored row detection
     - Dedicated `PgCheckpointStore` and `PgSnapshotStore` assertions including lower-value
       overwrites
     - Stream archiving (`archiveStream`, `isStreamArchived`, `InvalidStream` on subsequent append,
       historical `readStream` preserved)
     - Legacy `append_events` `42P13` bootstrap migration, concurrent fresh-schema multi-prefix
       bootstrap (`pg_namespace` safety), and `payload_kind` check constraints
     - Size-1 pool cancellation followed by successful subsequent query reuse
     - Reversed-XID MVCC gap commit and rollback tests (proving the fresh reader XID fence fixes
       the `xmin == xmax` counterexample)
  3. **`PgInlineProjectionsAcceptanceTest.scala`**: All 8 Gherkin scenarios from
     `postgres_inline_projections.feature`, each mapped to a named Kyo test leaf.
  4. **`PgLeaderCoordinationAcceptanceTest.scala`**: All 4 Gherkin scenarios from
     `postgres_leader_coordination.feature` (plus `Long.MinValue` advisory lock key test), each
     mapped to a named Kyo test leaf.
  5. **`PgListenAndGapsAcceptanceTest.scala`**: All 5 Gherkin scenarios from
     `postgres_listen_and_gaps.feature`, each mapped to a named Kyo test leaf.

### 4. CI Integration (`.github/workflows/ci.yml`)
- Add one single-owner `test-docker` job on `ubuntu-latest` with `strategy.matrix.target: [jvm, js, native]`
  and `env: EVENTING_REQUIRE_DOCKER: 'true'`, running `mise run test:docker:${{ matrix.target }}`
  (reusing the existing toolchain setup action for pinned Java/sbt/Node.js and verifying `clang`
  and `libssl-dev` on the `native` leg).
- Add `test-docker` to `needs: [lint, test, test-docker]` of `ci-ok`.

## Decisions

- **Pure Scala sbt plugin (`project/PostgresDockerPlugin.scala`) instead of shell script (`Call`)**:
  Enforces `CODING_STANDARDS.md` §5, avoids warm sbt server environment caching via per-run scoped
  `Test / envVars`, guarantees `try/finally` container removal, and works across JVM, Scala.js,
  and Linux Scala Native.
- **Unaggregated `modules/postgres-it` with explicit lint/build/format wiring (`Call`)**: Keeps
  default `mise run check` Docker-free while compiling, formatting, and dependency-checking all
  integration test sources on every check. Recorded as an integration-only exception to
  `CODING_STANDARDS.md` §4.
- **Sequential integration execution + namespaced schema/channel/lock isolation (`Call`)**: Prevents
  cluster-wide PostgreSQL `NOTIFY` collisions and snapshot `xmin` holdback between concurrent
  schemas during gap-tracker tests.
- **Single container owner in CI (`Call`)**: `mise run test:docker:${{ matrix.target }}` owns the
  `postgres:16-alpine` lifecycle in both local and CI runs, eliminating divergence between local
  scripts and GitHub `services:`.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Container orchestration | `moonrockz/testcontainers-postgres@0.1.0` (native-only) + `scripts/test-docker.mbtx` | Pure Scala sbt plugin `project/PostgresDockerPlugin.scala` invoked by `mise run test:docker` across JVM, Scala.js (Node.js), and Linux Scala Native | `Call` — `CODING_STANDARDS.md` §5 requires Scala for automation with logic and supports all 3 Scala targets |
| Target matrix for Docker tests | Native-only (`supported_targets = "native"`) | Three targets (`postgresItJVM`, `postgresItJS`, `postgresItNative`; live TCP Native verified on Linux `epoll` CI; macOS Native live TCP blocked upstream by RC7 `KqueueBindingsImpl`) | `Owner` (2026-12-11) — `kyo-sql-postgres` `1.0.0-RC7` target coverage |
| Law suite targets | Four MoonBit targets (`wasm`, `wasm-gc`, `js`, `native`) | Three Scala targets (`JVM`, `Scala.js`, `Scala Native`) | `Owner` (2026-12-10) — Scala target matrix in `PORTING.md` |
| Integration test parallelism | Native sequential execution | `Test / parallelExecution := false` with per-test `ev_t_<unique>` schemas and namespaced channels/lock keys | `Call` — prevents cross-schema PostgreSQL snapshot `xmin` and `NOTIFY` interference |
