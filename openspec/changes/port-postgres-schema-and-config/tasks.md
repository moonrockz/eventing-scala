# Tasks

Bead: `eventing-scala-9gj.4.4`

## 1. Build wiring and validated configuration primitives

- [ ] 1.1 Wire `modules/postgres` (`eventing-postgres`) cross-project (`JVMPlatform`, `JSPlatform`,
  `NativePlatform`, `CrossType.Pure`) in `build.sbt` with `kyo("kyo-sql-postgres")`,
  `kyo("kyo-schema-json")`, existing OpenSSL 3 link settings on Native, and
  `kyoDependencyCheckSettings` (zero JMH, zero JDBC, zero DB deps on `core`), and add
  `postgresJVM/testFull`, `postgresJS/testFull`, and `postgresNative/testFull` to `test:jvm`,
  `test:js`, and `test:native` in `.config/mise/config.toml`.
- [ ] 1.2 Implement `PgConfig.scala` (`PgIdentifierField`, `PgConfigError`, `PgConnectionField`,
  `PgConnectionConfigError`, finite-bounded `DurationMillis`, `PgSchemaName`, `TablePrefix`,
  `PgChannelName`, `AdvisoryLockKey` with exact 64-bit FNV-1a parity for `forProjection`,
  `forSchemaBootstrap`, and `forSchemaCreation`, `PoolConfig`, `GapPolicy`, `PgConnectionConfig`
  with TLS/searchPath/connectTimeout options and redacted `toString`, and `PgStoreConfig`).

## 2. Schema DDL, JSONB query builder, array literals, and `PgPool`

- [ ] 2.1 Implement `PgSchemaLayout.scala` generating the Marten-inspired `streams`, `events`,
  `event_progression`, `snapshots` DDL, partial `stream_type` index, overflow-safe `append_events`
  PL/pgSQL routine, and `dropAppendEventsFunctionSql`.
- [ ] 2.2 Implement `PgQuery.scala` (pure `@tailrec` `escapeJsonbOperators` handling CR/LF `--`,
  nested `/* */`, full identifiers with `$`, and Unicode case-sensitive `$tag$`, plus `PgParam`,
  `RawSql`, `PgSql`, `PgQuery`) and `PgArrayLiteral.scala` (typed PostgreSQL array text literal
  encoders with `NULL` and hex `BYTEA` support).
- [ ] 2.3 Implement `PgPool.scala` (supervised `Scope` lifecycle over `PostgresBackendFactory.open`
  with named `Address.Network` arguments, checked match to `PostgresClient`, `PostgresConfig` /
  `Url.Options` wiring, `Connection.extendedQuery` / `extendedExecute` binding `Chunk[Sql.BoundValue[?]]`,
  `execute`/`query`/`queryOne`, and `withIndependentConnection`) and `PgSchemaBootstrap.scala`
  (schema-level + layout-level `pg_advisory_xact_lock`, `pg_proc` signature check + savepoint
  fallback for `42P13`).

## 3. Unit tests, property laws, and review

- [ ] 3.1 Add `PgConfigTest.scala`, `PgConfigLaws.scala`, `PgSchemaLayoutTest.scala` (including
  exact SQL fixtures for mixed-case identifiers, empty prefix, and 45-byte maximum prefix),
  `PgQueryTest.scala` (including CR-terminated `--`, Unicode dollar quotes, and identifiers
  containing `$tag$`), `PgQueryLaws.scala`, and `PgArrayLiteralTest.scala` passing on JVM,
  Scala.js, and Scala Native without Docker. (Real-PostgreSQL bootstrap, legacy migration,
  concurrent fresh-schema bootstrap, pooling, and target-connectivity acceptance tests are wired
  and executed in Change 5 `port-postgres-conformance-testing`.)
- [ ] 3.2 Run full `mise run check` (`Strict`: `lint`, `validate`, `build`, `test` across JVM,
  Scala.js, and Scala Native), plus read-only `code-review`, fixing all confirmed findings before
  merging into `campaign/wave-d-postgres`.
