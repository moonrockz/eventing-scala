# Proposal

## Why

Wave D introduces embedded SQLite persistence (`eventing-sqlite`) and PostgreSQL persistence
(`eventing-postgres`) built on the pinned Kyo SQL libraries (`kyo-sql-sqlite` and
`kyo-sql-postgres` `1.0.0-RC7`, zero JDBC) targeting JVM, Scala.js (Node.js), and Scala Native
(Owner decision, 2026-12-11). Before implementing the SQLite `EventStore`, `CheckpointStore`,
`SnapshotStore`, or transactional inline projections, the workspace needs the `sqlite` sbt
cross-project module, validated SQLite storage configuration types, `kyo-sql-sqlite` connection
opening and pragma setup, idempotent `STRICT` schema bootstrap with non-mutating schema version
guards, safe idempotent closing, and FIFO exclusive connection serialization.

## What Changes

- Add the `sqlite` (`modules/sqlite`, `eventing-sqlite`) cross-project sbt module (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` depending on `core`,
  `kyo("kyo-sql-sqlite")`, and `kyo("kyo-schema-json")` (and `% Test` on `testkit` and
  `conformance`), aggregate all three targets in `root`, and add `sqliteJVM`, `sqliteJS`, and
  `sqliteNative` to `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- Wire `kyo-sql-sqlite` runtime execution across all three targets:
  - JVM: fork tests with `--enable-native-access=ALL-UNNAMED` so JDK 25 Panama FFM loads the
    bundled `libkyo_sqlite` cleanly without native-access warnings.
  - Scala.js (Node.js): add a minimal root `package.json` + `package-lock.json` pinning
    devDependency `koffi`, run `npm ci` in `.github/actions/setup/action.yml`, and extract the
    host platform's `kyo-ffi/native/<os>-<arch>/libkyo_sqlite.<ext>` from the resolved
    `kyo-sql-sqlite` jar in `build.sbt` to configure `KYO_FFI_KYO_SQLITE_PATH` for `sqliteJS`
    tests.
  - Scala Native: link directly against the vendored C SQLite sources bundled inside
    `kyo-sql-sqlite_native0.5_3` (zero system `libsqlite3` required).
- Port `sqlite-connection-schema` from `moonrockz/eventing` `v0.5.0`
  (`1b9a565a75929469951b1a0e41ad7e5273023b37`, see `PORTING.md`) into package
  `moonrockz.eventing.sqlite`:
  - Validated configuration types and errors (`SqliteConfigError`, `SqliteOpenError`,
    `SqliteFilePath`, `FileJournalMode`, `SqliteStorage`, `BusyTimeout`, `SqliteConfig`).
  - Typed immutable SQL parameter value ADT (`SqliteValue`) converting cleanly to Kyo
    `Sql.BoundValue[?]` (rejecting `Double.NaN` deterministically) and returning Kyo `SqlRow`
    values.
  - `SqliteDatabase` with non-mutating SQLite file header `user_version` pre-check before opening
    via `SqliteClient.openUnscoped` (so `kyo-sql-sqlite`'s built-in WAL pragma never mutates an
    unsupported legacy `delete`-mode database), connection pragmas (`foreign_keys = ON`,
    `busy_timeout`, `journal_mode = WAL` + `synchronous = NORMAL` or `journal_mode = DELETE`),
    idempotent `STRICT` DDL bootstrap inside `BEGIN IMMEDIATE`, `Meter.initMutexUnscoped` FIFO
    exclusive connection gate, uninterruptible draining idempotent `close`, and serialized
    `execute`, `query`, and `queryOne` helpers.
- Add unit tests and property laws covering configuration parsing, pragma activation, non-mutating
  schema-version guard, safe close lifecycle, and concurrent serialization across JVM, Scala.js,
  and Scala Native.

## Capabilities

### New Capabilities

- `sqlite-connection-schema`: Validated SQLite storage configuration, three-target `kyo-sql-sqlite`
  database opening and pragma initialization, idempotent `STRICT` schema bootstrap with
  non-mutating schema version guard, safe closing lifecycle, and FIFO exclusive connection
  serialization.

### Modified Capabilities

None.

## Out of Scope

- `SqliteEventStore`, `SqliteCheckpointStore`, `SqliteSnapshotStore`, row codec, unique-constraint
  normalization, and shared `EventStore` conformance suite (covered by `port-sqlite-event-store`).
- `SqliteTransaction`, `SqliteInlineProjection`, inline projection hooks in `SqliteEventStore`,
  and inline projection acceptance scenarios (covered by `port-sqlite-inline-projections`).
- PostgreSQL adapter (`eventing-postgres`, covered by Wave D.2).

## Tracking

- Wave epic: `eventing-scala-9gj.4`
- Bead: `eventing-scala-9gj.4.1`

## Impact

- Module: `eventing-sqlite` (`modules/sqlite`), cross-built and tested on JVM, Scala.js (Node.js),
  and Scala Native.
- Dependencies: `eventing-core`, `kyo("kyo-sql-sqlite")`, `kyo("kyo-schema-json")` (JMH excluded
  via `kyo(...)`); `% Test` on `eventing-testkit` and `eventing-conformance`.
- Root `package.json` + `package-lock.json` (`koffi` devDependency for Node.js `kyo-ffi`),
  `.github/actions/setup/action.yml` (`npm ci`), `.gitignore` (`node_modules/`), and
  `.config/mise/config.toml` updated to include `sqliteJVM`, `sqliteJS`, and `sqliteNative`.
