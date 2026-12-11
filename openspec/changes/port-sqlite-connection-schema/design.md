# Design: port-sqlite-connection-schema

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements the SQLite
connection, configuration, pragma initialization, `STRICT` schema bootstrap, close lifecycle, and
FIFO connection gate in `pkgs/eventing-sqlite/config.mbt` and `pkgs/eventing-sqlite/database.mbt`
on top of `moonbitstack/moondb` (`@moonsqlite.SqliteDriver`).

In `eventing-scala`, the Owner decided on 2026-12-11 (recorded in `PORTING.md` and epic
`eventing-scala-9gj.4`) to implement Wave D storage adapters using the pinned Kyo SQL libraries
(`kyo-sql-sqlite` and `kyo-sql-postgres` `1.0.0-RC7`) with zero JDBC, targeting JVM, Scala.js
(Node.js), and Scala Native.

Empirically verified `kyo-sql-sqlite` `1.0.0-RC7` properties (from Maven Central jars):
- `io.getkyo:kyo-sql-sqlite_3`, `_sjs1_3`, and `_native0.5_3` all exist at `1.0.0-RC7` and depend
  on `kyo-sql`, `kyo-sql-sqlite-driver`, and `kyo-ffi`.
- JVM bundles `META-INF/native/<os>-<arch>/libkyo_sqlite.<ext>` loaded via JDK 25 Panama FFM.
- Scala Native bundles vendored `scala-native/sqlite3.c`, `sqlite3.h`, and `kyo_sqlite.c` inside
  the jar (no system `libsqlite3` installation required).
- Scala.js bundles `kyo-ffi/native/<os>-<arch>/libkyo_sqlite.<ext>` inside the jar; at runtime on
  Node.js, `kyo.ffi.internal.NativeLoader` resolves `process.env.KYO_FFI_KYO_SQLITE_PATH` and loads
  the shared library via `koffi`. In browser runtimes (where `process` and `require` are
  undefined), `NativeLoader.load` throws `kyo.ffi.FfiLoadError.Unsupported`.
- **Critical RC7 driver behavior**: `kyo.internal.sqlite.SqliteConnectionFactory.configured`
  unconditionally executes `PRAGMA journal_mode = WAL` whenever opening ANY non-`:memory:` file
  path. Opening an existing `delete`-mode legacy file with `PRAGMA user_version = 2` directly via
  `SqliteClient.openUnscoped` would therefore mutate its journal mode on disk before application
  code can inspect `PRAGMA user_version`.

## Goals / Non-Goals

### Goals

- Port all 6 requirements of `sqlite-connection-schema` into `modules/sqlite` (`eventing-sqlite`,
  package `moonrockz.eventing.sqlite`) across JVM, Scala.js (Node.js), and Scala Native.
- Preserve exact SQLite DDL compatibility with MoonBit `v0.5.0` (`PRAGMA user_version = 1`,
  `eventing_events`, `idx_eventing_events_stream_type_global_pos`, `eventing_checkpoints`,
  `eventing_snapshots`, all `STRICT` and `CHECK` constraints) so SQLite database files created by
  MoonBit and Scala are mutually readable and interoperable.
- Guarantee non-mutating `UnsupportedSchemaVersion` rejection even though `kyo-sql-sqlite` RC7
  runs `PRAGMA journal_mode = WAL` on open.
- Guarantee single-connection persistence for `:memory:` and consistent pragma state across the
  database lifetime.
- Follow `CODING_STANDARDS.md`: immutable public domain types, smart constructors returning
  `Either[SqliteConfigError, A]`, typed Kyo `Abort[SqliteOpenError]` / `Abort[EventStoreError]`,
  zero `var`/`null`/`while`/`return`/`throw`/`asInstanceOf`/`AllowUnsafe` in library code, and
  zero `org.openjdk.jmh` via `kyo(...)`.

### Non-Goals

- Implementing `SqliteEventStore`, `SqliteCheckpointStore`, `SqliteSnapshotStore`, or row codecs
  (covered by `port-sqlite-event-store`).
- Implementing `SqliteTransaction` or `SqliteInlineProjection` (covered by
  `port-sqlite-inline-projections`).
- Browser WASM SQLite support (`WasmFacadeRegistry` provider); Node.js `koffi` is the supported
  Scala.js runtime for `kyo-sql-sqlite`, while non-Node browser environments cleanly report
  `SqliteOpenError.UnsupportedTargetStorage`.

## Decisions

### D1 (`Owner`): Use `kyo-sql-sqlite` `1.0.0-RC7` across JVM, Scala.js (Node.js), and Scala Native with zero JDBC

- Recorded in `PORTING.md` (`Answered Owner decisions`, 2026-12-11).
- **Parity difference from MoonBit `v0.5.0`**: MoonBit `v0.5.0` restricted `eventing-sqlite` to
  `native` (memory + file) and `js` (in-memory only, rejecting files with
  `UnsupportedTargetStorage`) and excluded `wasm`/`wasm-gc`. In `eventing-scala`, all three
  targets (JVM, Scala.js on Node.js, Scala Native) support BOTH `SqliteStorage.Memory` and
  `SqliteStorage.File` (`Wal` and `Delete`). `SqliteOpenError.UnsupportedTargetStorage` is retained
  in the error ADT and returned when `kyo-ffi` reports `FfiLoadError.Unsupported` (such as a
  browser JS runtime without Node `process`/`require`).
- Every Kyo dependency in `build.sbt` (`kyo("kyo-sql-sqlite")`, `kyo("kyo-schema-json")`) uses
  `kyo(...)` so `checkKyoDependencies` guarantees zero JMH leakage.

### D2 (`Call`): Non-mutating SQLite file header pre-check before `SqliteClient.openUnscoped`

- Because `kyo.internal.sqlite.SqliteConnectionFactory` executes `PRAGMA journal_mode = WAL` on
  any file path during `openLocal`, opening a `delete`-mode legacy file with `user_version = 2`
  directly via `SqliteClient.openUnscoped` would flip the file's journal mode to `wal` before
  `PRAGMA user_version` runs.
- **Solution**: Before calling `SqliteClient.openUnscoped` for `SqliteStorage.File(path, _)`, run
  a small platform-specific read-only header guard (`SqliteHeaderGuard.inspectUserVersion(path)`):
  - JVM (`scala-jvm`) and Scala Native (`scala-native`): `java.nio.file.Files.isRegularFile` +
    read up to 100 bytes via `Files.newInputStream` (never opening for write).
  - Scala.js (`scala-js`): Node `fs.existsSync` + `fs.statSync` + `fs.openSync(path, "r")` +
    `fs.readSync` (100 bytes) + `fs.closeSync`.
  - If the file exists, has length `>= 100`, and starts with the 16-byte SQLite 3 magic header
    `"SQLite format 3\u0000"`, decode bytes `60..63` as a big-endian signed 32-bit integer
    `headerUserVersion` (per the official SQLite database file format specification, section 1.3).
  - If `headerUserVersion < 0 || headerUserVersion > 1`, abort immediately with
    `SqliteOpenError.UnsupportedSchemaVersion(found = headerUserVersion, maxSupported = 1)`
    without calling `SqliteClient.openUnscoped` and without touching the file or creating `-wal`/
    `-shm` sidecars.
  - If the file does not exist yet, is empty/smaller than 100 bytes, or has `headerUserVersion` in
    `0..1`, proceed to `SqliteClient.openUnscoped`. Immediately after opening, STILL execute
    `PRAGMA user_version` before `bootstrapSchema` (and before switching journal mode when possible)
    so an uncheckpointed WAL database whose `-wal` frame holds `user_version = 2` (while the main
    file header still holds `0` and is already in `wal` mode) is also caught cleanly without
    creating eventing tables!
- **Direct `SqlConfig.Url` construction**: Construct
  `SqlConfig.Url(SqlConfig.Address.Local("sqlite", rawPath), Absent, SqlConfig.Url.Options.empty)`
  directly instead of string-parsing `sqlite://<path>`, so file paths containing `?`, `#`, `%`, or
  spaces are never mangled by URL query parsing.

### D3 (`Call`): Single persistent connection pool configuration and `FileJournalMode.Delete` handling

- Configure `SqlConfig.default.maxConnections(1).minConnections(1).acquireTimeout(timeout).idleTimeout(Duration.Infinity)`
  (verified against `SqlConfig` bounds; if `Duration.Infinity` is rejected by `SqlConfig`, use
  the maximum accepted finite duration and verify in tests):
  - Guarantees `:memory:` always talks to the exact same SQLite connection (a second connection to
    `:memory:` would see an empty database!).
  - Guarantees connection-scoped pragmas (`PRAGMA foreign_keys = ON`, `PRAGMA busy_timeout = <ms>`)
    remain active for the lifetime of `SqliteDatabase`.
- Apply connection pragmas immediately on open:
  1. `PRAGMA foreign_keys = ON`
  2. `PRAGMA busy_timeout = <millis>`
  3. Re-read `PRAGMA user_version` and reject if `< 0 || > 1` with `UnsupportedSchemaVersion`.
  4. For `SqliteStorage.Memory`: do not execute `PRAGMA journal_mode`.
  5. For `SqliteStorage.File(_, FileJournalMode.Wal)`: execute `PRAGMA journal_mode = WAL`, verify
     returned row text lowercased equals `"wal"`, then execute `PRAGMA synchronous = NORMAL`.
  6. For `SqliteStorage.File(_, FileJournalMode.Delete)`: execute `PRAGMA journal_mode = DELETE`,
     verify returned row text lowercased equals `"delete"` (overriding `kyo-sql-sqlite` RC7's
     default WAL pragma on open).
  7. Run idempotent `STRICT` schema bootstrap inside `BEGIN IMMEDIATE` (via
     `conn.beginTransaction(Absent, readOnly = false)`): re-check `PRAGMA user_version`, execute
     the 4 `CREATE TABLE/INDEX IF NOT EXISTS` statements, set `PRAGMA user_version = 1` if
     `version == 0`, and `COMMIT` (rolling back and closing the client on any error).

### D4 (`Call`): Typed immutable `SqliteValue` ADT + Kyo `SqlRow` for SQL helpers

- MoonBit `eventing-sqlite` exposes `execute(sql, params) -> Int64`, `query(sql, params) ->
  ReadOnlyArray[Row]`, and `query_one(sql, params) -> Row?` using `@moondb.Value` and
  `@moondb.Row`.
- In `eventing-scala`, `kyo.SqlRow` is already an immutable, typed row type with `.decode[A](idx)`
  / `.decode[A](name)` (`kyo.SqlSchema`). For parameters, define a small immutable closed ADT:
  ```scala
  enum SqliteValue:
    case Null
    case Integer(value: Long)
    case Real(value: Double)
    case Text(value: String)
    case Blob(value: Chunk[Byte])
  ```
  - `SqliteValue.Blob` holds immutable `Chunk[Byte]` (never exposing mutable `Array[Byte]` in the
    public API, per `CODING_STANDARDS.md`).
  - Binding converts each `SqliteValue` to `kyo.Sql.BoundValue[?]` using `SqlSchema.option(SqlSchema.string)`
    for `Null`, `SqlSchema.long` for `Integer`, `SqlSchema.double` for `Real` (rejecting
    `Double.NaN` up front with `EventStoreError.StorageError` before touching `SqliteParamWriter`
    so `SqliteNaNNotStorableException` never panics), `SqlSchema.string` for `Text`, and
    `SqlSchema.spanByte` (with a fresh copied `Array[Byte]` internal to binding) for `Blob`.
  - Provide convenience constructors on `SqliteValue` (`SqliteValue.fromInt(Int)`,
    `SqliteValue.fromBool(Boolean)`, `SqliteValue.fromOptionText(Option[String])`,
    `SqliteValue.fromMaybeText(Maybe[String])`).
- Helper signatures on `SqliteDatabase`:
  - `def execute(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Long < (Async & Abort[EventStoreError])`
  - `def query(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Chunk[SqlRow] < (Async & Abort[EventStoreError])`
  - `def queryOne(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Maybe[SqlRow] < (Async & Abort[EventStoreError])`

### D5 (`Call`): Unscoped FIFO `Meter` connection gate + uninterruptible draining `close`

- `SqliteDatabase` owns:
  - `client: SqliteClient`
  - `clock: EventClock`
  - `gate: Meter` (created via `Meter.initMutexUnscoped`, matching Wave C's `JsonlStore` and
    `InMemoryFileSystem` pattern)
  - `closed: AtomicBoolean`
- Every operation (`withConnection`, `withImmediateTransaction`, `execute`, `query`, `queryOne`)
  acquires `gate.run(...)` first, verifies `!closed.get`, and executes against the checked-out
  connection via `client.useConnection(...)`.
- `withImmediateTransaction` uses `conn.beginTransaction(Absent, readOnly = false)` (which emits
  `BEGIN IMMEDIATE` in `kyo-sql-sqlite`) and guarantees rollback on any `Abort`, panic, or fiber
  interruption before releasing `client.useConnection` and `gate`.
- `close: Unit < Async` runs inside `Async.mask` (uninterruptible) so a cancelled caller or
  `Scope.ensure` finalizer always drains any active operation holding `gate`, flips `closed` to
  `true` idempotently (`closed.compareAndSet(false, true)`), and closes `client` (`client.close`),
  swallowing secondary close errors so `close` is total and idempotent.
- `isClosed: Boolean < Sync` reads `closed.get`.
- **Parity difference from MoonBit `v0.5.0`**: MoonBit's `SqliteDatabase::open` is synchronous and
  `is_closed` is pure; in Scala + Kyo, `SqliteDatabase.open(config): SqliteDatabase < (Async & Abort[SqliteOpenError])`
  is effectful because `SqliteClient.openUnscoped` requires `Async`, and `isClosed: Boolean < Sync`
  reads `AtomicBoolean` under `Sync`.

### D6 (`Call`): Build & CI wiring for `kyo-sql-sqlite` on JVM, Scala.js (Node.js), and Scala Native

- `build.sbt`:
  - `lazy val sqlite = crossProject(JVMPlatform, JSPlatform, NativePlatform).crossType(CrossType.Pure).in(file("modules/sqlite"))`
  - Platform-specific source dirs (`scala-jvm`, `scala-js`, `scala-native`) for
    `SqliteHeaderGuard` (header pre-check) and `FfiErrorMapper` (`FfiLoadError.Unsupported`
    detection on JS).
  - `jvmSettings`: `Test / fork := true`, `Test / javaOptions += "--enable-native-access=ALL-UNNAMED"`.
  - `jsSettings`: custom sbt task `extractKyoSqliteNativeLib` locating the `kyo-sql-sqlite` jar on
    `Test / fullClasspath`, resolving host `<os>-<arch>` (`darwin-aarch64`, `darwin-x86_64`,
    `linux-aarch64`, `linux-x86_64`, etc.), extracting `kyo-ffi/native/<platform>/<libname>` to
    `target/kyo-ffi/<platform>/<libname>`, and setting
    `Test / jsEnv := new org.scalajs.jsenv.nodejs.NodeJSEnv(NodeJSEnv.Config().withEnv(Map("KYO_FFI_KYO_SQLITE_PATH" -> lib.getAbsolutePath)))`.
  - `nativeSettings`: standard `kyoTestNativeSettings` (links vendored C SQLite from
    `kyo-sql-sqlite_native0.5_3` automatically).
- Root `package.json` + `package-lock.json` (`"private": true`, `devDependencies: { "koffi": "..." }`)
  + `node_modules/` in `.gitignore` + `if [ -f package-lock.json ]; then mise exec -- npm ci; fi`
  in `.github/actions/setup/action.yml` (and caching `~/.npm` in actions/cache).

## Architecture & Domain Model

### Configuration Types (`SqliteConfig.scala`)

- `enum SqliteConfigError`:
  - `case EmptyPath`
  - `case InvalidPathControlChar(input: String)`
  - `case InvalidPathWhitespace(input: String)`
  - `case ReservedMemoryPath`
  - `case NegativeBusyTimeout(millis: Int)`
  - `case BusyTimeoutTooLarge(millis: Int, maxMillis: Int)`
- `enum SqliteOpenError`:
  - `case UnsupportedTargetStorage(target: String, reason: String)`
  - `case UnsupportedSchemaVersion(found: Int, maxSupported: Int)`
  - `case DriverError(reason: String)`
- `final case class SqliteFilePath private (value: String)`:
  - `SqliteFilePath.parse(raw: String): Either[SqliteConfigError, SqliteFilePath]`
  - Exact validation precedence matching MoonBit `pkgs/eventing-sqlite/config.mbt`:
    1. Empty -> `EmptyPath`
    2. Any ASCII control char (`c < 0x20 || c == 0x7F`) -> `InvalidPathControlChar(raw)`
    3. Leading or trailing whitespace (Unicode/ASCII whitespace, matching MoonBit `Char::is_whitespace`
       / `JsonlRootDir` whitespace predicate) -> `InvalidPathWhitespace(raw)`
    4. Exact match `":memory:"` -> `ReservedMemoryPath`
    5. Otherwise valid `SqliteFilePath(raw)`
  - Also rejects lone UTF-16 surrogates via `InvalidPathControlChar`? Wait: keep exact parity with
    MoonBit's 4 path rules (`EmptyPath`, `InvalidPathControlChar`, `InvalidPathWhitespace`,
    `ReservedMemoryPath`) and verify Unicode paths round-trip cleanly across JVM/JS/Native!
- `enum FileJournalMode`: `case Wal`, `case Delete`
- `enum SqliteStorage`: `case Memory`, `case File(path: SqliteFilePath, journalMode: FileJournalMode)`
- `final case class BusyTimeout private (millis: Int)`:
  - `BusyTimeout.maxMillis = 3_600_000`, `BusyTimeout.defaultMillis = 5_000`
  - `BusyTimeout.default: BusyTimeout`
  - `BusyTimeout.parse(millis: Int): Either[SqliteConfigError, BusyTimeout]` (`0 <= millis <= 3_600_000`)
- `final case class SqliteConfig private (storage: SqliteStorage, busyTimeout: BusyTimeout, clock: EventClock)`:
  - `SqliteConfig.inMemory(clock: EventClock): SqliteConfig`
  - `SqliteConfig.file(path: SqliteFilePath, clock: EventClock, journalMode: FileJournalMode = FileJournalMode.Wal): SqliteConfig`
  - `def withBusyTimeout(busyTimeout: BusyTimeout): SqliteConfig`

### SQLite Schema (`SqliteSchema.scala`)

Exact DDL matching `moonrockz/eventing` `v0.5.0` (`pkgs/eventing-sqlite/database.mbt:8-64`):
- `currentSchemaVersion: Int = 1`
- `eventing_events` (`STRICT`, 15 columns, `global_position INTEGER PRIMARY KEY AUTOINCREMENT`,
  `event_id TEXT NOT NULL UNIQUE`, `UNIQUE (stream_id, stream_version)`, payload mutual-exclusion
  `CHECK`)
- `idx_eventing_events_stream_type_global_pos` (partial index `WHERE stream_type IS NOT NULL`)
- `eventing_checkpoints` (`STRICT`, 3 columns, `projection_name TEXT PRIMARY KEY`)
- `eventing_snapshots` (`STRICT`, 8 columns, `stream_id TEXT PRIMARY KEY`, payload mutual-exclusion
  `CHECK`)

### Database Handle (`SqliteDatabase.scala`)

- `SqliteDatabase.open(config: SqliteConfig): SqliteDatabase < (Async & Abort[SqliteOpenError])`
- `def isClosed: Boolean < Sync`
- `def close: Unit < Async`
- `def execute(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Long < (Async & Abort[EventStoreError])`
- `def query(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Chunk[SqlRow] < (Async & Abort[EventStoreError])`
- `def queryOne(sql: String, params: Chunk[SqliteValue] = Chunk.empty): Maybe[SqlRow] < (Async & Abort[EventStoreError])`
- Internal `private[sqlite]` helpers for `port-sqlite-event-store` and `port-sqlite-inline-projections`:
  - `private[sqlite] def clock: EventClock`
  - `private[sqlite] def withConnection[A](f: kyo.db.Connection => A < (Async & Abort[EventStoreError])): A < (Async & Abort[EventStoreError])`
  - `private[sqlite] def withImmediateTransaction[A](f: kyo.db.Connection => ImmediateTxOutcome[A] < (Async & Abort[EventStoreError])): A < (Async & Abort[EventStoreError])`

## Risks / Trade-offs

- **Node.js `koffi` dependency for `sqliteJS` tests**: Requires `npm ci` in CI and local dev setup
  once; mitigated by pinning exact version in `package-lock.json`, running `npm ci` automatically
  in `.github/actions/setup/action.yml`, and documenting `npm ci` in `README.md`.
- **`kyo-sql-sqlite` RC7 `SqliteConnectionFactory` WAL pragma**: Runs before user code on open;
  mitigated cleanly by `SqliteHeaderGuard` pre-checking bytes `60..63` read-only before opening and
  by explicitly issuing `PRAGMA journal_mode = DELETE` when `FileJournalMode.Delete` is configured.
- **Uncheckpointed WAL file with `user_version = 2`**: Main file header may still read `0` while
  `-wal` holds `user_version = 2`; mitigated by checking `PRAGMA user_version` a second time after
  open before any DDL (and since the file is already WAL mode, `SqliteConnectionFactory`'s WAL
  pragma does not alter its journal mode).
- **JVM Temurin 25 native access warnings**: Mitigated by `Test / fork := true` and
  `Test / javaOptions += "--enable-native-access=ALL-UNNAMED"` on `sqliteJVM`.

## Testing Strategy

All tests use `kyo-test` (`Test` and `PropertyTest`) and execute on JVM, Scala.js (Node.js), and
Scala Native:
1. `SqliteConfigTest` + `SqliteConfigLaws`: path validation precedence (empty, NUL/control chars,
   leading/trailing ASCII & Unicode whitespace, `":memory:"`), `BusyTimeout` bounds (`-1`, `0`,
   `5000`, `3_600_000`, `3_600_001`, `Int.MinValue`, `Int.MaxValue`), `SqliteConfig` immutability
   and unrepresentable WAL-on-memory.
2. `SqliteDatabaseTest`:
   - In-memory pragmas (`foreign_keys = 1`, `busy_timeout = 2000`, `user_version = 1`).
   - File-backed WAL pragmas (`foreign_keys = 1`, `busy_timeout = 5000`, `journal_mode = "wal"`,
     `synchronous = 1`, `user_version = 1`) and file-backed DELETE pragmas (`foreign_keys = 1`,
     `busy_timeout = 1200`, `journal_mode = "delete"`, `user_version = 1`).
   - Reopening initialized file-backed database preserves existing rows and tables idempotently.
   - Legacy `delete`-mode database with `PRAGMA user_version = 2` fails with
     `UnsupportedSchemaVersion(2, 1)` and keeps `user_version = 2`, `journal_mode = "delete"`,
     zero eventing tables, and legacy marker row intact.
   - Negative `user_version` (`-1`) fails with `UnsupportedSchemaVersion(-1, 1)` without modifying
     the file.
   - `SqliteValue` binding (`Null`, `Integer`, `Real`, `Text`, `Blob`, `Double.NaN` rejection as
     `StorageError`).
   - Idempotent `close` (twice) + `isClosed` + post-close `execute`/`query`/`queryOne` aborting
     with `EventStoreError.StorageError`.
   - Concurrent fibers sharing one `SqliteDatabase` serialize through the FIFO gate and `close`
     drains active operations cleanly.
   - `FfiLoadError.Unsupported` maps to `SqliteOpenError.UnsupportedTargetStorage("js", _)`.
