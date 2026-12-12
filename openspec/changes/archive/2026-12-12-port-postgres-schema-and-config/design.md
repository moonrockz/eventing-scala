# Design: `port-postgres-schema-and-config`

## Architecture

`modules/postgres` (`eventing-postgres`) is a single Scala 3.9 cross-project (`JVMPlatform`,
`JSPlatform`, `NativePlatform`, `CrossType.Pure`) built on `kyo-sql-postgres` `1.0.0-RC7` (pure
Scala wire protocol v3 over `kyo-net`, zero JDBC, zero `koffi`). Scala Native reuses the existing
OpenSSL 3 link settings from `build.sbt`.

### Key Components

1. **Validated Configuration Primitives (`PgConfig.scala`)**:
   - `PgIdentifierField` (`Schema`, `Prefix`, `Channel`), `PgConfigError`, `PgConnectionField`
     (`Host`, `User`, `Database`, `CaCertPath`, `SearchPathEntry`), `PgConnectionConfigError`.
   - Opaque / private-constructor domain types with smart constructors returning `Either`:
     - `DurationMillis` (`millis >= 1L`, bounded below Kyo's finite `Duration` overflow ceiling so
       finite timeouts never collapse to `Duration.Infinity`, as `Long.MaxValue.millis` does in Kyo)
     - `PgSchemaName` (`[A-Za-z_][A-Za-z0-9_]*`, `1..63` ASCII bytes; default `"public"`, `.quoted`)
     - `TablePrefix` (empty via `TablePrefix.none` or `[A-Za-z_][A-Za-z0-9_]*`, `1..45` ASCII bytes;
       default `"eventing_"`)
     - `PgChannelName` (`[A-Za-z_][A-Za-z0-9_]*`, `1..63` ASCII bytes; `.quoted`)
     - `AdvisoryLockKey` (`Long` wrapper + deterministic 64-bit FNV-1a `forProjection(schema, proj)`
       and `forSchemaBootstrap(schema, prefix)` matching `moonrockz/eventing` `v0.5.0` byte-for-byte
       with `0x00` UTF-8 field separators, plus `forSchemaCreation(schema)` hashing
       `"eventing:schema" + \0 + schema` to serialize concurrent `CREATE SCHEMA` across distinct
       prefixes in one fresh schema)
     - `PoolConfig` (`minConnections >= 0` documented as initial warm-up size since idle eviction
       may shrink the pool below `minConnections`, `maxConnections >= 1`, `min <= max`,
       `acquireTimeout`; defaults `0`, `16`, `30_000ms`)
     - `GapPolicy` (`stallWarningThreshold` default `5_000ms`, `maxGapSpan` default `1024`)
     - `PgConnectionConfig` (`host`, `port` `1..65535` default `5432`, `user`, `password` opaque
       default `""`, `database`, optional `tlsMode: Maybe[SqlConfig.TlsMode]`, optional
       `caCertPath: Maybe[String]`, optional `connectTimeout: Maybe[DurationMillis]`, optional
       `queryTimeout: Maybe[DurationMillis]`, `searchPath: Chunk[String]`; `toString` redacts
       password as `***`)
     - `PgStoreConfig` (`clock: EventClock`, `schema`, `tablePrefix`, `notifyChannel: Maybe[PgChannelName]`,
       `pool: PoolConfig`, immutable `with*` builders)
2. **Schema DDL and Bootstrap (`PgSchemaLayout.scala`, `PgSchemaBootstrap.scala`)**:
   - `PgSchemaLayout`: pure deterministic generator producing the Marten-inspired DDL from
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
     7. `"<schema>"."<prefix>append_events"(...)` PL/pgSQL routine matching `v0.5.0` semantics
        (including `PERFORM pg_current_xact_id()` before `BIGSERIAL` allocation, `FOR UPDATE`,
        optional transactional `pg_notify`, and overflow-safe positional retry window comparison
        using `NUMERIC` / checked bounds so mismatched `Exact(Long.MaxValue)` never raises `22003`)
     - Plus `dropAppendEventsFunctionSql` for safe `RETURNS TABLE` signature migration.
   - `PgSchemaBootstrap`: executes on an independent connection inside one PostgreSQL transaction:
     1. `BEGIN`
     2. Acquire schema-level lock `SELECT pg_advisory_xact_lock($1::bigint)` with
        `AdvisoryLockKey.forSchemaCreation(schema)` so concurrent bootstraps with different table
        prefixes in the same fresh schema never race into `23505` on `pg_namespace`.
     3. Acquire layout-level lock `SELECT pg_advisory_xact_lock($1::bigint)` with
        `layout.bootstrapLockKey`.
     4. Execute `CREATE SCHEMA IF NOT EXISTS`, tables, constraints, and index DDL.
     5. Inspect existing `pg_proc` signature (`pg_get_function_result`) for `append_events`; if an
        incompatible legacy signature exists, run `dropAppendEventsFunctionSql` BEFORE `createAppendEventsFunctionSql` (preventing
        `42P13` -> `25P02` aborted transactions). Also wrap `createAppendEventsFunctionSql` in a
        savepoint fallback so an unexpected `42P13` rolls back to the savepoint, drops the legacy
        routine, and retries cleanly.
     6. `COMMIT`.
3. **JSONB Escaping, Query Builder, and Array Literals (`PgQuery.scala`, `PgArrayLiteral.scala`)**:
   - `escapeJsonbOperators(sql: String): String`: pure `@tailrec` PostgreSQL lexer handling:
     - Single-quoted strings `'...'` (`''`) and `E'...'`/`e'...'` (`\'`, `\\`, `''`)
     - Double-quoted identifiers `"..."` (`""`)
     - Full unquoted identifiers (including `$` inside identifiers such as `foo$tag$` so they are
       NOT misclassified as dollar-quote openers)
     - Dollar-quoted strings `$$...$$` and case-sensitive Unicode `$tag$...$tag$` per PostgreSQL
       lexical rules
     - Line comments `-- ...` terminated by CR (`\r`) OR LF (`\n`)
     - Nested block comments `/* /* ... */ */`
     - Positional placeholders `$1`, `$2`, ... preserved verbatim
     - Unquoted `?`, `?|`, `?&` escaped to `??`, `??|`, `??&`
   - `RawSql` -> `PgSql` boundary: `PgSql` stores both the escaped form (`asString`, for contract
     parity) and the original native PostgreSQL SQL (`private[postgres] def nativeSql`). Execution
     uses `kyo.db.Connection.extendedQuery` / `extendedExecute` (via `Sql.Fragment` bind parts,
     never bare unbound `query(sql)`) sending `PgSql.nativeSql` directly to PostgreSQL `Parse` so
     `$1`/`$2` binds and native `?`/`?|`/`?&` operators work cleanly.
   - `PgParam` ADT (`Null`, `Bool`, `Int32`, `Int64`, `Float64`, `Text`, `Bytes`, `Json`; nullable
     arrays bind via `PgArrayLiteral` + `PgParam.Text` with explicit PostgreSQL casts) and
     immutable `PgQuery` builder (`sql`, `param`, `paramCast`, `append`, `toPgSql`).
   - `PgArrayLiteral`: pure PostgreSQL text-array literal encoder (`encodeTextArray`,
     `encodeOptionalTextArray`, `encodeIntArray`, `encodeOptionalJsonbArray`,
     `encodeOptionalByteaArray`) producing valid `NULL`-preserving PostgreSQL array literals (with
     hex `\x...` `BYTEA` encoding so `\u0000` never appears in `TEXT` parameters) cast via
     `$n::text[]`, `$n::integer[]`, `$n::jsonb[]`, `$n::bytea[]`. Call sites executing array-cast
     appends run `SET LOCAL array_nulls = on` inside the append transaction so `NULL` elements are
     preserved even if the PostgreSQL server or role configured `array_nulls = off`.
4. **Connection Pool (`PgPool.scala`)**:
   - Opens `kyo.PostgresClient` via `new PostgresBackendFactory().open(url, sqlConfig)` using named
     arguments:
     `SqlConfig.Url(SqlConfig.Address.Network("postgres", host, port, database = database, user = Present(user)), Present(password), urlOptions)`
     where `urlOptions` carries `connectTimeout`, `tlsMode`, and `caCertPath`, and `PostgresConfig`
     carries `searchPath` (since `Url.Options.extra` does not configure `search_path` or
     `statement_timeout` in RC7).
   - Narrows the returned `SqlClient` to `PostgresClient` using a checked pattern match inside the
     effect (`Abort.fail` on unexpected client type, never `asInstanceOf`).
   - Distinguishes Kyo `queryTimeout` (`SqlConnectionQueryTimeoutException`) from PostgreSQL
     `SET LOCAL statement_timeout` (`SQLSTATE 57014`).
   - Managed by a supervised `Scope.run` owner fiber (mirroring `SqliteDatabase`) with idempotent
     `close`, `isClosed`, `scoped` (`Scope.acquireRelease`), `execute`, `query`, `queryOne`, and
     `withIndependentConnection` (delegating to `client.useIndependentConnection`).
   - Rejects `Double.NaN` / non-finite doubles and `\u0000` in text parameters before binding with
     `EventStoreError.CodecError` (and routes NUL-bearing JSON event/snapshot payloads through
     `json_raw` / `BYTEA`).

## Decisions

- **Driver (`Owner`, recorded 2026-12-11)**: Use pinned `kyo-sql-postgres` `1.0.0-RC7` (zero JDBC)
  across JVM, Scala.js (Node.js), and Scala Native.
- **Verified Native live-TCP boundary (`Call`)**: Empirical review probes confirmed
  `kyo-sql-postgres` `1.0.0-RC7` compiles and passes pure tests on JVM, Scala.js, and Scala Native
  (both macOS and Linux), and connects to real PostgreSQL on JVM (macOS/Linux), Scala.js/Node.js
  (macOS/Linux), and Scala Native on Linux (`epoll`). On macOS ARM64 Native, the published
  `kyo-net_native0.5_3:1.0.0-RC7` artifact was built on Linux and throws
  `kyo.net.NetBackendUnavailableException` (`KqueueBindingsImpl` stub for `sys/event.h`). Live TCP
  Native integration tests are therefore gated on Linux (`ubuntu-latest` CI) until an upstream Kyo
  release ships macOS kqueue bindings.
- **Native `$1` / `?` execution over `kyo-sql-postgres` (`Call`)**: `kyo-sql-postgres` sends SQL
  verbatim to PostgreSQL `Parse` with `$1, $2` placeholders and never rewrites `?`.
  `escapeJsonbOperators` and `PgSql.asString` preserve `v0.5.0` API and law parity while
  `PgSql.nativeSql` executes natively via `Connection.extendedQuery` / `extendedExecute` with
  `Chunk[Sql.BoundValue[?]]`.
- **Array parameter binding with `SET LOCAL array_nulls = on` (`Call`)**: Encoding nullable arrays
  via `PgArrayLiteral` with `$n::text[]`, `$n::integer[]`, `$n::jsonb[]`, `$n::bytea[]` casts and
  `SET LOCAL array_nulls = on` preserves the `v0.5.0` `append_events` signature and guarantees
  `NULL` element fidelity even under `array_nulls = off`.
- **Structured `SqlConfig.Address.Network` open (`Call`)**: Opening via
  `PostgresBackendFactory.open` with named `database` and `user = Present(user)` avoids URL
  percent-encoding pitfalls for arbitrary passwords, users, and database names.
- **Dual advisory lock + `pg_proc` inspection in `PgSchemaBootstrap` (`Call`)**: Acquiring a
  schema-level advisory lock before the layout advisory lock prevents `23505` on `pg_namespace`
  when two prefixes bootstrap the same fresh schema concurrently, and checking `pg_proc` before
  replacing `append_events` avoids `42P13` -> `25P02` aborted transactions.

## Differences from the source

| Area | Source (`moonrockz/eventing` `v0.5.0`) | Target (`eventing-scala`) | Label / Reason |
| --- | --- | --- | --- |
| Driver and targets | `moonpostgres` + `moondb/apool` (`+native+wasm`, excluding `wasm-gc` and `js`) | `kyo-sql-postgres` `1.0.0-RC7` across JVM, Scala.js (Node.js), and Scala Native (live TCP Native verified on Linux `epoll`; macOS Native live TCP blocked upstream by RC7 `KqueueBindingsImpl`) | `Owner` (2026-12-11) — Kyo SQL wire driver with zero JDBC |
| Package layout | Two MoonBit packages (`eventing-postgres/sql` four-target + `eventing-postgres` native/wasm) | One cross-project module `modules/postgres` (`eventing-postgres`) compiling and testing pure suites on all 3 targets | `Call` — `kyo-sql-postgres` compiles on all 3 Scala targets |
| Smart constructors and errors | `raise PgConfigError` / `EventStoreError` | Pure smart constructors return `Either[PgConfigError, A]`; effectful operations use `Abort[EventStoreError]` and `Async` | `Call` — Scala 3 / Kyo coding standard |
| JSONB operator execution | `moonpostgres` requires `??` / `??|` / `??&` on the wire | `escapeJsonbOperators` and `PgSql.asString` preserve `??` parity; `kyo-sql-postgres` executes `PgSql.nativeSql` verbatim via `Connection.extendedQuery` | `Call` — `kyo-sql-postgres` sends native PostgreSQL SQL verbatim to `Parse` |
| PostgreSQL lexer edge cases | ASCII-only dollar tags, LF-only `--`, identifier `$tag$` edge case | Full PostgreSQL lexical rules (CR or LF `--`, Unicode case-sensitive `$tag$`, identifiers containing `$`) | `Call` — prevents silent SQL corruption on valid PostgreSQL syntax |
| `PgPool` runtime metrics | Wraps `moondb/apool` exposing `idle_count` / `in_use_count` / `open_count` | Wraps `kyo.PostgresClient` exposing `maxSize`, `isClosed`, `close`, `execute`, `query`, `queryOne`, `withIndependentConnection` | `Call` — `kyo-sql` pool internals are encapsulated; `minConnections` is warm-up size |
| Clock type | `@eventing.Clock` | `moonrockz.eventing.EventClock` | `Call` — Wave A/B Scala naming convention |
