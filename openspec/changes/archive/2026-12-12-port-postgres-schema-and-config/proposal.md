# Proposal: Port `postgres-schema-and-config` to `eventing-postgres`

## Why

Wave D.2 brings the production PostgreSQL storage adapter (`eventing-postgres`) from
`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) to Scala 3.9 and Kyo
`1.0.0-RC7` across JVM, Scala.js (Node.js), and Scala Native. Per the recorded Owner decision
(2026-12-11 in `PORTING.md`), the adapter uses `kyo-sql-postgres` `1.0.0-RC7` (pure Scala wire
protocol v3 over `kyo-net`, zero JDBC).

This first change establishes the `modules/postgres` (`eventing-postgres`) cross-project, validated
PostgreSQL configuration domain types, FNV-1a 64-bit `AdvisoryLockKey` derivation, idempotent
Marten-inspired DDL generation (`PgSchemaLayout`) and advisory-locked bootstrap (`PgSchemaBootstrap`),
pure JSONB operator escaping (`escapeJsonbOperators` / `RawSql` / `PgSql` / `PgQuery`), typed
PostgreSQL array literals (`PgArrayLiteral`), and `PgPool` lifecycle over `kyo-sql-postgres`.

## What Changes

- Wire `modules/postgres` (`eventing-postgres`) into `build.sbt` and `.config/mise/config.toml` as a
  three-target cross-project (`JVMPlatform`, `JSPlatform`, `NativePlatform`) depending on `core` and
  `kyo("kyo-sql-postgres")` + `kyo("kyo-schema-json")` (with JMH excluded and verified by
  `checkKyoDependencies`), leaving `eventing-core` untouched with zero database dependencies.
- Implement validated immutable configuration domain types (`PgSchemaName`, `TablePrefix`,
  `PgChannelName`, `DurationMillis`, `PoolConfig`, `GapPolicy`, `AdvisoryLockKey`,
  `PgConnectionConfig`, `PgStoreConfig`, `PgConfigError`, `PgConnectionConfigError`) with exact
  64-bit FNV-1a lock-key parity with `moonrockz/eventing` `v0.5.0`.
- Implement pure `PgSchemaLayout` generating the Marten-inspired `streams`, `events`,
  `event_progression`, `snapshots` DDL, partial `stream_type` index, and overflow-safe
  `append_events` PL/pgSQL routine, plus `PgSchemaBootstrap` guarded by schema-level and
  layout-level transaction advisory locks and signature-aware legacy function migration.
- Implement pure `@tailrec` `escapeJsonbOperators`, `PgParam`, `RawSql`, `PgSql`, `PgQuery`, and
  `PgArrayLiteral` (typed PostgreSQL array text literal encoding with `NULL` and hex `BYTEA`
  support, paired with `SET LOCAL array_nulls = on`).
- Implement `PgPool` wrapping `kyo.PostgresClient` (opened via `PostgresBackendFactory.open` with
  structured `SqlConfig.Address.Network` named arguments and a checked pattern match to
  `PostgresClient`) with supervised `Scope` ownership, `execute`/`query`/`queryOne`, and explicit
  independent-connection and transaction helpers.

## Out of Scope

- Durable `PgEventStore`, `PgCheckpointStore`, and `PgSnapshotStore` implementations (covered in
  `port-postgres-event-store`).
- Dedicated `LISTEN`/`NOTIFY` listener, sequence-gap tracker, and advisory lock leader coordinator
  (covered in `port-postgres-async-coordination`).
- Transactional inline projection hooks and `PgTx` (covered in `port-postgres-inline-projections`).
- Docker-backed real-PostgreSQL conformance and acceptance suites (covered in
  `port-postgres-conformance-testing`).

## Capabilities

### New Capabilities

- `postgres-schema-and-config`: Validated PostgreSQL configuration primitives, idempotent
  Marten-inspired schema DDL and bootstrap, pure JSONB operator escaping and typed query builder,
  and three-target `kyo-sql-postgres` pool isolation.

## Impact

- New module `modules/postgres` (`eventing-postgres`) aggregated in `build.sbt`.
- Zero changes to `eventing-core` dependencies.
- Pure configuration, DDL, array-literal, and JSONB escaping unit and property-law suites run in
  default `mise run test` across JVM, Scala.js, and Scala Native without Docker.
