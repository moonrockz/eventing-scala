# postgres-schema-and-config Specification

## Purpose

Defines the validated PostgreSQL configuration primitives, idempotent Marten-inspired schema DDL
generation and bootstrap, pure JSONB operator escaping and typed query builder, and three-target
isolation rules for `eventing-postgres`. Ported from `postgres-schema-and-config` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## ADDED Requirements

### Requirement: Validated PostgreSQL configuration primitives
When callers supply PostgreSQL schema names, table prefixes, notification channel names, pool bounds, advisory lock keys, or connection settings, the system SHALL parse each value into an immutable domain type via a smart constructor returning `Either` and SHALL return a typed parse error on invalid input.

#### Scenario: Unsafe or invalid SQL identifier is rejected
- **WHEN** a caller constructs a `PgSchemaName`, `TablePrefix`, or `PgChannelName` from an empty string, a string exceeding its byte limit (`63` bytes for schema/channel, `45` bytes for prefix), a string starting with a digit, or text containing quotes, spaces, semicolons, non-ASCII text, or ASCII control characters
- **THEN** parsing fails with a typed `PgConfigError` naming the identifier field, input, and violated rule

#### Scenario: Invalid pool, duration, or connection bounds are rejected
- **WHEN** a caller constructs `DurationMillis`, `PoolConfig`, or `PgConnectionConfig` with a non-positive or out-of-range finite duration, negative `minConnections`, non-positive `maxConnections`, `minConnections > maxConnections`, empty/whitespace-padded/control-character host/user/database, or port outside `1..65535`
- **THEN** parsing fails with a typed `PgConfigError` or `PgConnectionConfigError` and prevents construction of an invalid configuration

#### Scenario: Valid PostgreSQL configuration preserves immutability and FNV-1a lock-key parity
- **WHEN** a caller constructs a `PgStoreConfig` from validated primitives and derives `AdvisoryLockKey` values via `forProjection` or `forSchemaBootstrap`
- **THEN** all fields remain private behind immutable accessors, builder methods return new `PgStoreConfig` instances without mutating the original, `PgConnectionConfig.toString` redacts the password, and `AdvisoryLockKey` produces exact 64-bit FNV-1a hashes matching `moonrockz/eventing` `v0.5.0`

### Requirement: Idempotent Marten-inspired PostgreSQL schema bootstrap
When schema initialization runs against a PostgreSQL database, the system SHALL idempotently create the configured schema, `streams` table, `events` table with `BIGSERIAL` primary key and `UNIQUE (stream_id, stream_version)` + `UNIQUE (event_id)`, `event_progression` table, `snapshots` table, supporting partial index, and atomic `append_events` routine under deterministic transaction advisory locks without losing existing data.

#### Scenario: Schema bootstrap succeeds on an empty database
- **WHEN** `PgSchemaBootstrap` runs against a fresh PostgreSQL database for a configured `PgSchemaName` and `TablePrefix`
- **THEN** all required tables, constraints, partial index, and the `append_events` PL/pgSQL routine exist and accept appends, reads, checkpoints, and snapshots immediately

#### Scenario: Repeated and concurrent schema bootstrap is idempotent
- **WHEN** schema initialization runs a second time (or concurrently across connections for the same or distinct prefixes in one schema) on a database with existing data or a legacy `append_events` signature
- **THEN** initialization serializes via schema-level and layout-level `pg_advisory_xact_lock`, upgrades incompatible legacy function signatures cleanly without `25P02`, and keeps all existing rows intact

#### Scenario: Events and snapshots enforce mutually exclusive payload columns
- **WHEN** a row is inserted into the `events` or `snapshots` table
- **THEN** database check constraints accept only valid `payload_kind` combinations (`'jsonb'` with non-null JSONB `data`, `'json_raw'` with non-null `data_binary` and null `content_type` for JSON values containing `\u0000`, or `'binary'` with non-null `data_binary` and `content_type`) and reject inconsistent rows

### Requirement: JSONB operator escaping for moonpostgres query translation
When SQL text using PostgreSQL positional parameters (`$1`, `$2`, ...) and JSONB existence operators (`?`, `?|`, `?&`) is prepared via `escapeJsonbOperators` or `RawSql.prepare`, the system SHALL escape unquoted JSONB operators as `??`, `??|`, and `??&` while preserving placeholders, quoted literals, Unicode dollar-quoted blocks, identifiers containing `$`, and CR/LF or nested comments verbatim, and SHALL provide a typed `PgQuery` builder separating SQL from parameters.

#### Scenario: Unquoted JSONB existence operators are escaped
- **WHEN** a SQL predicate contains `metadata ? 'tenant'` or `data ?| array['a','b']` or `data ?& array['a','b']`
- **THEN** `escapeJsonbOperators` emits `metadata ?? 'tenant'`, `data ??| array['a','b']`, and `data ??& array['a','b']`

#### Scenario: Positional parameter placeholders and JSONB operators coexist safely
- **WHEN** a parameterized SQL statement such as `UPDATE account_balances SET balance = $1 WHERE metadata ? $2` is prepared or built via `PgQuery`
- **THEN** `$1` and `$2` remain intact as bind parameter placeholders, `PgSql.asString` carries the escaped `??` form, and `kyo-sql-postgres` execution sends the native PostgreSQL `$1`/`$2` + `?` statement verbatim without placeholder corruption

#### Scenario: Question marks inside quoted literals, dollar quotes, and comments remain unchanged
- **WHEN** a SQL statement contains `'is valid?'`, `E'escaped \'?'`, `"col?"`, `$$why?$$`, `$tag$still?here$tag$`, Unicode dollar tags, identifiers containing `$tag$`, `-- comment?\r`, or `/* nested /* ? */ */`
- **THEN** the question marks inside literals, identifiers, and comments remain single `?` characters while unquoted `?` operators following them are escaped

### Requirement: Strict target isolation and zero-dependency core preservation
The `eventing-postgres` module SHALL target JVM, Scala.js (Node.js), and Scala Native using `kyo-sql-postgres` `1.0.0-RC7` with zero JDBC dependencies (with live TCP Native verified on Linux `epoll` while upstream RC7 macOS kqueue is unavailable), SHALL keep `org.openjdk.jmh` absent from every compile and test classpath, and SHALL add zero database dependencies to `eventing-core`.

#### Scenario: Workspace builds and tests all three targets without Docker or JMH leakage
- **WHEN** the workspace runs `mise run lint`, `mise run build`, and `mise run test` without a Docker Engine
- **THEN** `eventing-core` compiles and passes tests on JVM, Scala.js, and Scala Native with zero database dependencies, pure `eventing-postgres` suites compile and pass on all three targets, and `checkKyoDependencies` reports zero JMH artifacts
