# Design: `port-postgres-schema-and-config`

## Architecture

`modules/postgres` (`eventing-postgres`) is a single Scala 3.9 cross-project (`JVMPlatform`,
`JSPlatform`, `NativePlatform`, `CrossType.Pure`) built on `kyo-sql-postgres` `1.0.0-RC7` (pure
Scala wire protocol v3 over `kyo-net`, zero JDBC, zero `koffi`).

### Key Components

1. **Validated Configuration Primitives (`PgConfig.scala`)**:
   - `PgIdentifierField` (`Schema`, `Prefix`, `Channel`), `PgConfigError`, `PgConnectionField`
     (`Host`, `User`, `Database`), `PgConnectionConfigError`.
   - Opaque / private-constructor domain types with smart constructors returning `Either`:
     - `DurationMillis` (`millis >= 1L`)
     - `PgSchemaName` (`[A-Za-z_][A-Za-z0-9_]*`, `1..63` ASCII bytes; default `"public"`, `.quoted`)
     - `TablePrefix` (empty via `TablePrefix.none` or `[A-Za-z_][A-Za-z0-9_]*`, `1..45` ASCII bytes;
       default `"eventing_"`)
     - `PgChannelName` (`[A-Za-z_][A-Za-z0-9_]*`, `1..63` ASCII bytes; `.quoted`)
     - `AdvisoryLockKey` (`Long` wrapper + deterministic 64-bit FNV-1a `forProjection(schema, proj)`
       and `forSchemaBootstrap(schema, prefix)` matching `moonrockz/eventing` `v0.5.0` byte-for-byte
       with `0x00` UTF-8 field separators)
     - `PoolConfig` (`minConnections >= 0`, `maxConnections >= 1`, `min <= max`, `acquireTimeout`;
       defaults `0`, `16`, `30_000ms`)
     - `GapPolicy` (`stallWarningThreshold` default `5_000ms`, `maxGapSpan` default `1024`)
     - `PgConnectionConfig` (`host`, `port` `1..65535` default `5432`, `user`, `password` opaque
       default `""`, `database`; `toString` redacts password as `***`)
     - `PgStoreConfig` (`clock: EventClock`, `schema`, `tablePrefix`, `notifyChannel: Maybe[PgChannelName]`,
       `pool: PoolConfig`, immutable `with*` builders)
2. **Schema DDL & Bootstrap (`PgSchemaLayout.scala`, `PgSchemaBootstrap.scala`)**:
   - `PgSchemaLayout`: pure deterministic generator producing the exact Marten-inspired DDL from
     `moonrockz/eventing` `v0.5.0`:
     1. `CREATE SCHEMA IF NOT EXISTS "<schema>"`
     2. `"<schema>"."<prefix>streams"` (`stream_id`, `stream_type`, `version >= 0`, `is_archived`,
        `created_at`, `updated_at`)
     3. `"<schema>"."<prefix>events"` (`seq_id BIGSERIAL PRIMARY KEY`, `event_id`, `stream_id FK`,
        `stream_version >= 1`, `event_type`, `schema_version >= 1`, 3-way `payload_kind` CHECK for
        `'jsonb'` / `'json_raw'` / `'binary'`, `data JSONB`, `data_binary BYTEA`, `content_type`,
        `correlation_id`, `causation_id`, `metadata JSONB`, `metadata_raw BYTEA`, `timestamp`,
        `UNIQUE (stream_id, stream_version)`, `UNIQUE (event_id)`)
     4. Partial index `idx_<prefix>streams_type ON streams (stream_type, stream_id) WHERE stream_type IS NOT NULL`
     5. `"<schema>"."<prefix>event_progression"` (`projection_name`, `last_seq_id >= 1`, `updated_at`)
     6. `"<schema>"."<prefix>snapshots"` (`stream_id`, `stream_version >= 1`, `schema_version >= 1`,
        3-way `payload_kind` CHECK, `data`, `data_binary`, `content_type`, `recorded_at`)
     7. `"<schema>"."<prefix>append_events"(...)` PL/pgSQL routine (verbatim SQL parity with `v0.5.0`,
        including `PERFORM pg_current_xact_id()` before `BIGSERIAL` allocation and optional
        transactional `pg_notify`)
     - Plus `dropAppendEventsFunctionSql` for safe `RETURNS TABLE` signature migration (`42P13`).
   - `PgSchemaBootstrap`: executes inside one PostgreSQL transaction (`BEGIN` -> `SELECT pg_advisory_xact_lock($1)` ->
     each DDL statement in `bootstrapStatements`, handling `42P13` via `dropAppendEventsFunctionSql`
     + retry of `createAppendEventsFunctionSql` -> `COMMIT`).
3. **JSONB Escaping, Query Builder & Array Literals (`PgQuery.scala`, `PgArrayLiteral.scala`)**:
   - `escapeJsonbOperators(sql: String): String`: pure `@tailrec` lexer handling `'...'` (`''`),
     `E'...'`/`e'...'` (`\'`, `\\`, `''`), `"..."` (`""`), `$$...$$` and `$tag$...$tag$`, `-- ...`,
     nested `/* ... */`, `$1` placeholders, and `?` / `?|` / `?&` -> `??` / `??|` / `??&`.
   - `RawSql` -> `PgSql` boundary: `PgSql` stores both the escaped form (`asString`, for contract
     parity) and the original native PostgreSQL SQL (`private[postgres] def nativeSql`) so
     `kyo-sql-postgres` executes native `$1`/`?` SQL directly without double-escaping or syntax
     errors on `??`.
   - `PgParam` ADT (`Null`, `Bool`, `Int`, `Long`, `Double`, `Text`, `Bytes`, `Json`, `Array`) and
     immutable `PgQuery` builder (`sql`, `param`, `append`, `toPgSql`).
   - `PgArrayLiteral`: pure PostgreSQL text-array literal encoder (`encodeTextArray`,
     `encodeOptionalTextArray`, `encodeIntArray`, `encodeOptionalJsonbArray`,
     `encodeOptionalByteaArray`) producing valid `NULL`-preserving PostgreSQL array literals (with
     hex `\x...` `BYTEA` encoding so `\u0000` never appears in `TEXT` parameters) cast via
     `$n::text[]`, `$n::integer[]`, `$n::jsonb[]`, `$n::bytea[]`.
4. **Connection Pool (`PgPool.scala`)**:
   - Wraps `kyo.PostgresClient` opened via `new PostgresBackendFactory().open(url, sqlConfig)` using
     structured `SqlConfig.Url(SqlConfig.Address.Network("postgres", host, port, user, database), Present(password), SqlConfig.Url.Options.default)`
     so special characters in passwords/usernames/databases never need URL escaping.
   - Managed by a supervised `Scope.run` owner fiber (mirroring `SqliteDatabase`) with idempotent
     `close`, `isClosed`, `scoped` (`Scope.acquireRelease`), `execute`, `query`, `queryOne`,
     `withConnection`, and `withTransaction`.
   - Rejects `Double.NaN` / non-finite doubles and `\u0000` in text parameters before binding with
     `EventStoreError.CodecError`.

## Decisions

- **Driver (`Owner`, recorded 2026-12-11)**: Use pinned `kyo-sql-postgres` `1.0.0-RC7` (zero JDBC)
  across JVM, Scala.js (Node.js), and Scala Native.
- **Native `$1` / `?` execution over `kyo-sql-postgres` (`Call`)**: Unlike `moonpostgres`,
  `kyo-sql-postgres` sends SQL verbatim to PostgreSQL `Parse` with `$1, $2` placeholders and never
  rewrites `?`. `escapeJsonbOperators` and `PgSql.asString` preserve exact `v0.5.0` API & law
  parity while `PgSql.nativeSql` sends native PostgreSQL `?`/`?|`/`?&` directly to PostgreSQL.
- **Array parameter binding (`Call`)**: `kyo-sql-postgres` `1.0.0-RC7`'s `SqlCodec.Writer` has
  non-nullable `arrayOfInt`/`arrayOfString`/`arrayOfJson` and no built-in `_bytea` array writer.
  Encoding nullable arrays via `PgArrayLiteral` + explicit `$n::bytea[]` / `$n::jsonb[]` /
  `$n::text[]` casts preserves the exact `v0.5.0` `append_events` signature with zero `pg_type`
  lookups and full cross-runtime DB compatibility.
- **Structured `SqlConfig.Address.Network` open (`Call`)**: Opening via
  `PostgresBackendFactory.open(SqlConfig.Url(Address.Network(...), ...), sqlConfig)` avoids URL
  percent-encoding pitfalls for arbitrary passwords while narrowing `SqlClient` to `PostgresClient`.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Driver & targets | `moonpostgres` + `moondb/apool` (`+native+wasm`, excluding `wasm-gc` and `js`) | `kyo-sql-postgres` `1.0.0-RC7` across JVM, Scala.js (Node.js), and Scala Native | `Owner` (2026-12-11) — Kyo SQL wire driver runs on all 3 Scala targets with zero JDBC |
| Package layout | Two MoonBit packages (`eventing-postgres/sql` four-target + `eventing-postgres` native/wasm) | One cross-project module `modules/postgres` (`eventing-postgres`) compiling and testing pure suites on all 3 targets | `Call` — `kyo-sql-postgres` supports all 3 Scala targets, so no target split is required |
| Smart constructors & errors | `raise PgConfigError` / `EventStoreError` | Pure smart constructors return `Either[PgConfigError, A]`; effectful operations use `Abort[EventStoreError]` & `Async` | `Call` — Scala 3 / Kyo coding standard |
| JSONB operator execution | `moonpostgres` requires `??` / `??|` / `??&` on the wire | `escapeJsonbOperators` & `PgSql.asString` preserve `??` parity; `kyo-sql-postgres` executes `PgSql.nativeSql` verbatim | `Call` — `kyo-sql-postgres` sends native PostgreSQL SQL verbatim to `Parse` |
| `PgPool` runtime metrics | Wraps `moondb/apool` exposing `idle_count` / `in_use_count` / `open_count` | Wraps `kyo.PostgresClient` exposing `maxSize`, `isClosed`, `close`, `execute`, `query`, `queryOne` | `Call` — `kyo-sql` pool internals are encapsulated; `SqlClient.close` handles clean teardown |
| Clock type | `@eventing.Clock` | `moonrockz.eventing.EventClock` | `Call` — Wave A/B Scala naming convention |
