# Tasks

Bead: `eventing-scala-9gj.4.4`

## 1. Build wiring and validated configuration primitives

- [ ] 1.1 Wire `modules/postgres` (`eventing-postgres`) cross-project (`JVMPlatform`, `JSPlatform`,
  `NativePlatform`, `CrossType.Pure`) in `build.sbt` with `kyo("kyo-sql-postgres")`,
  `kyo("kyo-schema-json")`, and `kyoDependencyCheckSettings` (zero JMH; zero DB deps on `core`),
  and add `postgresJVM/testFull`, `postgresJS/testFull`, `postgresNative/testFull` to
  `.config/mise/config.toml`.
- [ ] 1.2 Implement `PgConfig.scala` (`PgIdentifierField`, `PgConfigError`, `PgConnectionField`,
  `PgConnectionConfigError`, `DurationMillis`, `PgSchemaName`, `TablePrefix`, `PgChannelName`,
  `AdvisoryLockKey` with exact 64-bit FNV-1a parity, `PoolConfig`, `GapPolicy`,
  `PgConnectionConfig` with redacted `toString`, and `PgStoreConfig`).

## 2. Schema DDL, JSONB query builder, array literals, and `PgPool`

- [ ] 2.1 Implement `PgSchemaLayout.scala` generating the exact Marten-inspired `streams`, `events`,
  `event_progression`, `snapshots` DDL, partial `stream_type` index, `append_events` PL/pgSQL
  routine, and `dropAppendEventsFunctionSql`.
- [ ] 2.2 Implement `PgQuery.scala` (pure `@tailrec` `escapeJsonbOperators`, `PgParam`, `RawSql`,
  `PgSql`, `PgQuery`) and `PgArrayLiteral.scala` (typed PostgreSQL array text literal encoders with
  `NULL` and hex `BYTEA` support).
- [ ] 2.3 Implement `PgPool.scala` (supervised `Scope` lifecycle over `PostgresBackendFactory`,
  structured `SqlConfig.Address.Network`, `execute`/`query`/`queryOne`, `withConnection`,
  `withTransaction`) and `PgSchemaBootstrap.scala` (`pg_advisory_xact_lock` idempotent bootstrap
  with `42P13` function-signature migration retry).

## 3. Unit tests, property laws, and review

- [ ] 3.1 Add `PgConfigTest.scala`, `PgConfigLaws.scala`, `PgSchemaLayoutTest.scala`,
  `PgQueryTest.scala`, `PgQueryLaws.scala`, and `PgArrayLiteralTest.scala` passing on JVM, Scala.js,
  and Scala Native without Docker.
- [ ] 3.2 Run `mise run lint`, `mise run validate`, and `postgresJVM/testFull`, `postgresJS/testFull`,
  `postgresNative/testFull` (`Strict`), plus read-only `code-review`, fixing all confirmed findings
  before merging into `campaign/wave-d-postgres`.
