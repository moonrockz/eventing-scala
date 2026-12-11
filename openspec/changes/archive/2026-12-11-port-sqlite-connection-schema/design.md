# Design: port-sqlite-connection-schema

## Context

`moonrockz/eventing` `v0.5.0` (`1b9a565a75929469951b1a0e41ad7e5273023b37`) implements SQLite
configuration, pragma setup, `STRICT` schema bootstrap, close lifecycle, and exclusive connection
serialization in `pkgs/eventing-sqlite/config.mbt` and `pkgs/eventing-sqlite/database.mbt`.

In `eventing-scala`, the Owner decided on 2026-12-11 (recorded in `PORTING.md` and epic
`eventing-scala-9gj.4`) to implement Wave D storage adapters using the pinned Kyo SQL libraries
(`kyo-sql-sqlite` and `kyo-sql-postgres` `1.0.0-RC7`) with zero JDBC, targeting JVM, Scala.js
(Node.js), and Scala Native.

Empirically verified `kyo-sql-sqlite` `1.0.0-RC7` properties (from Maven Central jars and live
three-target probes):
- `io.getkyo:kyo-sql-sqlite_3`, `_sjs1_3`, and `_native0.5_3` all exist at `1.0.0-RC7`.
- `SqliteClient.openUnscoped` is `private[kyo]`; the public structured-URL open SPI is
  `new kyo.internal.sqlite.SqliteBackendFactory().open(url, sqlConfig)` (requiring `Scope`), with
  `SqlConfig.Url.Options.default` (not `Options.empty`). Constructing `SqlConfig.Url` with
  `SqlConfig.Address.Local("sqlite", rawPath)` bypasses URL `?` splitting so paths containing `?`,
  `#`, `%`, or spaces open literally.
- `SqlConfig.acquireTimeout(0.millis)` fails pool warm-up (`SqlConnectionEstablishTimeoutException`)
  and checkout (`SqlConnectionAcquireTimeoutException`); SQLite's `BusyTimeout` (including `0`)
  MUST be applied via `PRAGMA busy_timeout = <ms>` independently from Kyo's positive pool acquire
  timeout.
- `SqlClient.useConnection` does not accept callbacks carrying `Async` or `Abort[EventStoreError]`;
  `SqlClient.useIndependentConnection` accepts them. However, if a typed error or panic escapes
  `useIndependentConnection`, `SqlConnectionPool` discards the connection and opens a fresh one —
  which wipes an `:memory:` database! Carrying domain/panic outcomes as `Result` values inside
  `useIndependentConnection` (after rolling back any open transaction) preserves the sole
  `:memory:` session across every error.
- `kyo.internal.sqlite.SqliteConnectionFactory` executes `PRAGMA journal_mode = WAL` whenever
  opening any non-`:memory:` path and ignores the return code. Opening an existing legacy file
  directly would therefore mutate `delete`-mode files or checkpoint `-wal` sidecars on close.
- `kyo.Meter.initMutexUnscoped` defaults to reentrant (`reentrant = true`) and releases permits
  before waking waiters (allowing barging). Kyo RC7's uninterruptible primitive is
  `Async.uninterruptible` (not `Async.mask`).
- On Scala.js (Node.js), `kyo-ffi` RC7 requires **`koffi` `2.x`** (`2.16.4` verified; `3.5.0` is
  rejected with `FfiLoadError.Unsupported` on the panic channel) and loads the extracted shared
  library from `KYO_FFI_KYO_SQLITE_PATH`.
- On Scala Native, `kyo-sql` pulls `kyo-net` transitively, requiring OpenSSL link flags
  (`-lssl`, `-lcrypto`, plus Homebrew OpenSSL library path detection on macOS).

## Goals / Non-Goals

### Goals

- Port all 6 requirements of `sqlite-connection-schema` into `modules/sqlite` (`eventing-sqlite`,
  package `moonrockz.eventing.sqlite`) across JVM, Scala.js (Node.js), and Scala Native.
- Preserve exact SQLite DDL compatibility with MoonBit `v0.5.0` (`PRAGMA user_version = 1`,
  `eventing_events`, `idx_eventing_events_stream_type_global_pos`, `eventing_checkpoints`,
  `eventing_snapshots`, all `STRICT` and `CHECK` constraints) so MoonBit and Scala SQLite files are
  mutually interoperable.
- Provide an authoritative, read-only SQLite file + WAL + rollback-journal preflight inspection
  (`SqliteHeaderGuard`) that rejects unsupported `user_version` (`< 0` or `> 1`) without opening
  SQLite or mutating the main file, `-wal`, or `-shm`, while falling through to SQLite `DriverError`
  for corrupt/non-SQLite files or directories.
- Preserve the single `:memory:` connection and its connection pragmas across all domain errors,
  panics, and cancellations, with explicit terminal failure if an `:memory:` session ID is ever
  lost.
- Provide a strict non-reentrant FIFO gate with direct ownership handoff (`FifoGate`) and
  supervised uninterruptible cleanup.
- Follow `CODING_STANDARDS.md`: `opaque type` single-value wrappers (`SqliteFilePath`,
  `BusyTimeout`), smart constructors returning `Either[SqliteConfigError, A]`, typed Kyo
  `Abort[SqliteOpenError]` / `Abort[EventStoreError]`, zero `var`/`null`/`while`/`return`/`throw`/
  `asInstanceOf`/`AllowUnsafe` in library code, and zero `org.openjdk.jmh` via `kyo(...)`.

### Non-Goals

- Implementing `SqliteEventStore`, `SqliteCheckpointStore`, `SqliteSnapshotStore`, or row codecs
  (covered by `port-sqlite-event-store`).
- Implementing `SqliteTransaction` or `SqliteInlineProjection` (covered by
  `port-sqlite-inline-projections`).
- Forking `kyo-sql-sqlite` or adding a browser WASM SQLite VFS provider.

## Decisions

### D1 (`Owner`): Use `kyo-sql-sqlite` `1.0.0-RC7` across JVM, Scala.js (Node.js), and Scala Native with zero JDBC

- Recorded in `PORTING.md` (`Answered Owner decisions`, 2026-12-11).
- All three targets support both `SqliteStorage.Memory` and `SqliteStorage.File` (`Wal` and
  `Delete`). `SqliteOpenError.UnsupportedTargetStorage` is preserved for runtimes without native
  FFI/filesystem support (e.g., browser JS) and verified via an injectable `SqliteBackendPort` for
  both WAL and DELETE configurations.

### D2 (`Call`): Public `SqliteBackendFactory.open` owned by a supervised `Scope` fiber + `SqliteDatabase.scoped`

- `SqliteDatabase.open(config)` spawns an unscoped owner fiber running `Scope.run`:
  1. Opens `client <- backend.open(url, sqlConfig)` (defaulting to
     `new kyo.internal.sqlite.SqliteBackendFactory().open(url, sqlConfig)`, catching
     `FfiLoadError.Unsupported` from the panic channel and mapping it to
     `SqliteOpenError.UnsupportedTargetStorage("js", reason)`).
  2. Applies connection pragmas and bootstraps the `STRICT` schema inside `BEGIN IMMEDIATE`,
     capturing the initial `conn.id` as `expectedSessionId`.
  3. Completes `ready: Promise[SqliteOpenError, OpenedHandle]` and parks on
     `closeRequested: Promise[Nothing, Unit]`.
  4. When `closeRequested` completes (or if open fails/cancels), `Scope.run` exits and closes
     `client` cleanly.
- If the caller awaiting `ready` is interrupted before `open` returns, an `Async.uninterruptible`
  cancellation handler completes `closeRequested` and awaits owner teardown so no SQLite handle or
  fiber ever leaks.
- Also provide `SqliteDatabase.scoped(config): SqliteDatabase < (Async & Scope & Abort[SqliteOpenError])`
  wrapping `Scope.acquireRelease(open(config))(_.close)` for callers using Kyo `Scope` directly.
- `SqlConfig` always uses a positive pool acquire timeout (`30.seconds`), `maxConnections(1)`,
  `minConnections(1)`, and `idleTimeout(Duration.Infinity)`. SQLite's `BusyTimeout` (including
  `0`) is set exclusively via `PRAGMA busy_timeout = <millis>`.

### D3 (`Call`): Authoritative read-only SQLite + WAL + rollback-journal preflight (`SqliteHeaderGuard`)

- Before calling `backend.open` on `SqliteStorage.File(path, _)`, inspect the path read-only (never
  opening SQLite or writing any bytes):
  1. Check filesystem availability first (on JS, if Node `fs` is unavailable, fail with
     `SqliteOpenError.UnsupportedTargetStorage("js", ...)`).
  2. Stat the path:
     - Absent file or zero-byte file: fresh database -> proceed to open.
     - Non-regular path (e.g., directory) or permission error: proceed to open (or fail cleanly
       with `SqliteOpenError.DriverError`).
     - Regular file with `size < 100`: invalid/truncated file -> proceed to open so SQLite reports
       `DriverError` (`SQLITE_NOTADB`).
  3. Validate the 100-byte main SQLite header:
     - Bytes `0..15` equal `"SQLite format 3\u0000"`.
     - Bytes `16..17` decode a valid SQLite page size (`1` => `65536`, else power of two in
       `512..32768`) AND `fileSize >= pageSize` (so a fake 100-byte file with magic + `2` at
       offset 60 is rejected by SQLite as `DriverError`, never falsely classified as
       `UnsupportedSchemaVersion`!).
     - Read main-header `user_version` as big-endian signed 32-bit integer at bytes `60..63`.
  4. Inspect `<path>-wal` (if present and `>= 32` bytes) per the official SQLite WAL format:
     - Parse 32-byte WAL header: magic (`0x377F0682` little-endian checksums or `0x377F0683`
       big-endian checksums), format version `3007000`, `walPageSize == pageSize`, `salt1`, `salt2`,
       and verify the cumulative 64-bit SQLite checksum over bytes `0..23`.
     - Walk frames (`24 + walPageSize` bytes each) sequentially via `@tailrec`, verifying each
       frame's `(salt1, salt2)` and cumulative 64-bit checksum over the frame header (`0..7`) +
       frame payload.
     - Track pending page-1 image within the current uncommitted transaction; whenever a valid
       frame has `dbSizeAfterCommit > 0`, promote any pending page-1 image to
       `latestCommittedPage1`.
     - If `latestCommittedPage1` is present, its bytes `60..63` override the main-header
       `user_version`! (Thus `(main=0, wal=2)` is rejected read-only WITHOUT touching `-wal` or
       creating `-shm`, AND `(main=2, wal=1)` is properly admitted!)
  5. Inspect `<path>-journal` (if present and `>= 512` bytes) for a valid hot rollback journal
     (magic `0xD9D505F920A163D7` with non-zero page count and matching `pageSize`): if page 1 is
     backed up in the hot journal, its bytes `60..63` supply the effective rolled-back
     `user_version`.
  6. If effective `user_version < 0 || user_version > 1`, abort immediately with
     `SqliteOpenError.UnsupportedSchemaVersion(found = effectiveVersion, maxSupported = 1)` without
     ever opening SQLite or mutating any file or sidecar.
- After opening via `backend.open`, still execute `PRAGMA user_version` before `bootstrapSchema`
  and verify `0 <= v <= 1` as a defense-in-depth guard.
- Note on `FileJournalMode.Delete` with stock `kyo-sql-sqlite` RC7: `SqliteConnectionFactory`
  attempts `PRAGMA journal_mode = WAL` during open; `SqliteDatabase.open` then immediately applies
  `PRAGMA journal_mode = DELETE` and verifies active mode equals `"delete"` (cleaning up transient
  WAL sidecars in quiescent opens, or failing with `SqliteOpenError.DriverError` if an external
  reader locks WAL). Recorded in `## Differences from the source`.

### D4 (`Call`): Session preservation across errors (`Result` inside `useIndependentConnection`)

- Every operation executes inside `gate.withPermit { ... }` -> `client.useIndependentConnection { conn => ... }`:
  - First verify `conn.id == expectedSessionId` on `SqliteStorage.Memory`. If the session ID ever
    changed (indicating the pool discarded the original `:memory:` connection), mark the database
    closed and return `Result.fail(EventStoreError.StorageError("in-memory SQLite session was lost"))`.
    On `SqliteStorage.File`, if `conn.id` changed after a driver error, re-apply
    `PRAGMA foreign_keys = ON` and `PRAGMA busy_timeout = <ms>` and update `expectedSessionId`.
  - Wrap the body inside `Abort.run[EventStoreError]` (and capture non-fatal panics via
    `Abort.run[Throwable]` / `Result` inside `withImmediateTransaction` AFTER rolling back cleanly!)
    so `useIndependentConnection` ALWAYS returns cleanly to `SqlConnectionPool` after ordinary
    domain errors (`ConcurrencyConflict`, `DuplicateEventId`, `InvalidStream`, `CodecError`,
    `StorageError`) or hook panics, preserving the sole `:memory:` connection and its tables!
  - Re-raise the captured `Result` (`Abort.get(outcome)`) ONLY AFTER `useIndependentConnection` has
    returned the healthy connection to the pool!
- On `SqliteDatabase.close`:
  - Runs inside `Async.uninterruptible`: acquires `FifoGate` (waiting behind any active holder in
    FIFO order), atomically flips `closed` (`false -> true`), completes `closeRequested` and awaits
    owner-fiber teardown (closing `client` cleanly), and releases `FifoGate`. Calling `close`
    twice is a fast idempotent no-op.

### D5 (`Call`): Strict non-reentrant `FifoGate` with direct ownership handoff

- Implemented as a pure-functional-state Kyo primitive (`FifoGate`):
  - `private final case class GateState(locked: Boolean, waiters: Queue[Waiter])` in an
    `AtomicRef[GateState]` (each `Waiter` pairs a `Promise[Nothing, Unit]` with an
    `AtomicBoolean` cancelled/claimed state).
  - `acquire`: atomically either transitions `locked: false -> true` (immediate acquisition) or
    appends a fresh `Waiter` to `waiters` and awaits `waiter.ready.get`.
  - If an awaiting fiber is interrupted before being granted ownership, its `Async.uninterruptible`
    cancellation handler marks the waiter cancelled and removes it from `waiters`; if ownership was
    concurrently handed to that waiter, it immediately calls `release` to pass ownership to the
    next live waiter (zero lost permits).
  - `release`: atomically pops the oldest non-cancelled waiter from `waiters` and completes its
    `ready` promise **while keeping `locked = true`** (direct ownership handoff — no late arrival
    can barge ahead of queued waiters!). If `waiters` is empty, transitions `locked: true -> false`.
- `withImmediateTransaction` wraps rollback and handle teardown in `Async.uninterruptible` inside
  `FifoGate.withPermit`, guaranteeing rollback completes BEFORE releasing `FifoGate`.

### D6 (`Call`): Immutable `SqliteValue` ADT, `opaque type` wrappers, and build/CI wiring

- `opaque type SqliteFilePath = String` and `opaque type BusyTimeout = Int` (per
  `CODING_STANDARDS.md` §3).
- `SqliteFilePath.parse` uses MoonBit's exact Unicode whitespace predicate (including ASCII
  whitespace plus `U+0085`, `U+00A0`, `U+1680`, `U+2000..U+200A`, `U+2028`, `U+2029`, `U+202F`,
  `U+205F`, `U+3000`, etc.) and rejects lone UTF-16 surrogates with
  `SqliteConfigError.InvalidPathSurrogate(input)` (precedence: `EmptyPath` ->
  `InvalidPathControlChar` -> `InvalidPathSurrogate` -> `InvalidPathWhitespace` ->
  `ReservedMemoryPath`).
- `enum SqliteValue`: `Null`, `Integer(Long)`, `Real(Double)`, `Text(String)`, `Blob(Chunk[Byte])`.
  - Rejects `Double.NaN` up front with `EventStoreError.StorageError`.
  - Converts `Blob(chunk)` to `kyo.Span.from(chunk.toArray)` via `SqlSchema.spanByte` (verified on
    all 3 targets to bind zero-length blobs as SQL `X''`, never `NULL`).
  - Parameter-count semantics: `SqliteDatabase.execute`/`query`/`queryOne` pass the exact bound
    parameter `Chunk[Sql.BoundValue[?]]` to `kyo-sql-sqlite` (which follows SQLite `sqlite3_bind`
    semantics for placeholder binding).
- `build.sbt` & CI:
  - `sqlite` crossProject (`JVMPlatform`, `JSPlatform`, `NativePlatform`, `CrossType.Pure`)
    depending on `core`, `kyo("kyo-sql-sqlite")`, `kyo("kyo-schema-json")`; `% Test` on `testkit`
    and `conformance`.
  - `jvmSettings`: `Test / fork := true`, `Test / javaOptions += "--enable-native-access=ALL-UNNAMED"`.
  - `jsSettings`: root `package.json` + `package-lock.json` pinning `"koffi": "2.16.4"`, `npm ci`
    in `.github/actions/setup/action.yml`, sbt task extracting the Node platform's
    `kyo-ffi/native/<os>-<arch>/libkyo_sqlite.<ext>` (detecting `darwin`/`linux`/`windows`,
    `aarch64`/`x86_64`, and musl vs glibc) and setting `KYO_FFI_KYO_SQLITE_PATH` + `NODE_PATH` in
    `NodeJSEnv`.
  - `nativeSettings`: `nativeLinkingOptions ++= Seq("-lssl", "-lcrypto")` plus automatic macOS
    Homebrew OpenSSL `lib` path detection (`brew --prefix openssl@3` / `/opt/homebrew/opt/openssl@3/lib`
    / `/usr/local/opt/openssl@3/lib`), and verifying `libssl-dev` on Ubuntu CI.

## Differences from the source

| Area | MoonBit `v0.5.0` source | Scala (`eventing-scala`) | Reason | Kind |
| --- | --- | --- | --- | --- |
| Compilation targets & file storage | `native` (memory + file) and `js` (in-memory only, file paths fail with `UnsupportedTargetStorage`); `wasm`/`wasm-gc` excluded | JVM, Scala.js (Node.js via `koffi 2.16.4`), and Scala Native all support both `Memory` and `File` (`Wal` & `Delete`); `UnsupportedTargetStorage` fires when FFI/FS is unavailable | Owner decision to use `kyo-sql-sqlite` `1.0.0-RC7` across all three Scala targets with zero JDBC | `Owner` |
| SQLite driver | `moonbitstack/moondb` (`@moonsqlite.SqliteDriver`) | `io.getkyo:kyo-sql-sqlite` `1.0.0-RC7` via `SqliteBackendFactory.open` | Owner decision (2026-12-11) | `Owner` |
| `open` & `isClosed` effects | `SqliteDatabase::open` is synchronous; `is_closed` is pure | `SqliteDatabase.open` returns `< (Async & Abort[SqliteOpenError])` (plus `SqliteDatabase.scoped` with `Scope`); `isClosed` returns `Boolean < Sync` | `kyo-sql-sqlite` opens asynchronously and `AtomicBoolean` reads require `Sync` | `Call` |
| Clock type | `@eventing.Clock` | `moonrockz.eventing.EventClock` | Wave B `event-store-contract` Scala service port | `Call` |
| Single-value wrappers | `pub struct SqliteFilePath` / `BusyTimeout` | `opaque type SqliteFilePath` / `BusyTimeout` | `CODING_STANDARDS.md` §3 zero-overhead opaque wrappers | `Call` |
| Lone UTF-16 surrogates in paths | Not explicitly checked in `SqliteFilePath` | Rejected with `SqliteConfigError.InvalidPathSurrogate` | Java `Path` throws on lone surrogates and Node/JVM UTF-8 encoders diverge on them | `Call` |
| SQL parameter & row types | `@moondb.Value` / `@moondb.Row` | Immutable `SqliteValue` ADT (`Blob(Chunk[Byte])`) + `kyo.SqlRow` | Zero mutable `Array[Byte]` in public API; reuse Kyo's immutable `SqlRow` | `Call` |
| `UnsupportedSchemaVersion` preflight | Reads `PRAGMA user_version` after `moondb` open (which does not set WAL) | Read-only main-file + `-wal` + `-journal` preflight (`SqliteHeaderGuard`) before opening `kyo-sql-sqlite`, plus post-open `PRAGMA user_version` check | `kyo-sql-sqlite` RC7 runs `PRAGMA journal_mode = WAL` on open; preflight prevents mutating legacy `delete` or uncheckpointed `-wal` files | `Call` |
| `FileJournalMode.Delete` open sequence | Never activates WAL | `kyo-sql-sqlite` RC7 momentarily attempts WAL on open; `SqliteDatabase.open` immediately switches to `PRAGMA journal_mode = DELETE` and verifies `"delete"` | Stock `kyo-sql-sqlite` RC7 driver behavior without forking Kyo | `Call` |
| Schema bootstrap & incompatible pre-existing tables | Uses `CREATE TABLE IF NOT EXISTS ... STRICT` | Same idempotent `CREATE TABLE IF NOT EXISTS ... STRICT`; if an external database has `user_version == 0` with an incompatible existing table of the same name, subsequent queries/inserts surface `EventStoreError.StorageError` | Exact DDL parity with MoonBit `v0.5.0` | `Call` |

## Architecture & Domain Model

- `SqliteConfigError`: `EmptyPath`, `InvalidPathControlChar(input)`, `InvalidPathSurrogate(input)`,
  `InvalidPathWhitespace(input)`, `ReservedMemoryPath`, `NegativeBusyTimeout(millis)`,
  `BusyTimeoutTooLarge(millis, maxMillis)`.
- `SqliteOpenError`: `UnsupportedTargetStorage(target, reason)`,
  `UnsupportedSchemaVersion(found, maxSupported)`, `DriverError(reason)`.
- `opaque type SqliteFilePath = String`, `opaque type BusyTimeout = Int`,
  `enum FileJournalMode { case Wal, Delete }`, `enum SqliteStorage { case Memory; case File(path, journalMode) }`,
  `final case class SqliteConfig private (storage, busyTimeout, clock)`.
- `enum SqliteValue`: `Null`, `Integer(Long)`, `Real(Double)`, `Text(String)`, `Blob(Chunk[Byte])`.
- `SqliteSchema`: exact MoonBit `v0.5.0` `STRICT` DDL (`currentSchemaVersion = 1`).
- `SqliteHeaderGuard`: pure read-only SQLite 3 main header + WAL frame checksum walker + hot
  rollback-journal inspector (platform I/O shim only reads bytes).
- `FifoGate`: strict non-reentrant FIFO queue with direct handoff and cancellation cleanup.
- `SqliteDatabase`: `open`, `scoped`, `isClosed`, `close`, `execute`, `query`, `queryOne`, and
  `private[sqlite]` helpers (`clock`, `closedFlag`, `withConnection`, `withImmediateTransaction`).

## Risks / Trade-offs

- **Concurrent external writer racing between `SqliteHeaderGuard` and `backend.open`**: Read-only
  preflight protects quiescent legacy files and crash-left WAL files; an external process upgrading
  a file concurrently during the microsecond window is still caught by the post-open
  `PRAGMA user_version` check before any DDL runs.
- **Scala Native OpenSSL on macOS/Linux**: Handled in `build.sbt` with `-lssl -lcrypto` plus
  macOS Homebrew library path detection; verified on both local macOS and Linux CI.
- **WAL `synchronous = NORMAL` durability semantics**: Matches MoonBit `v0.5.0` parity (`synchronous = 1`),
  providing full ACID atomicity across process restarts and application crashes (while power-loss
  durability of the last uncheckpointed commit in SQLite requires `synchronous = FULL`).

## Testing Strategy

All tests use `kyo-test` (`Test` and `PropertyTest`) and execute on JVM, Scala.js (Node.js), and
Scala Native:
1. `SqliteConfigTest` + `SqliteConfigLaws`: opaque `SqliteFilePath` (including MoonBit Unicode
   whitespace like `U+0085`, `U+00A0`, `U+3000`, lone UTF-16 surrogates, ASCII controls,
   `":memory:"`, paths with `?`/`#`/`%`/spaces), `BusyTimeout` (`0`, `5000`, `3_600_000`, negative,
   overflow), `SqliteConfig`, and `SqliteValue`.
2. `SqliteDatabaseTest`:
   - Tracer bullet open/query/close on JVM, Scala.js (Node.js), and Scala Native.
   - Pragmas for in-memory (`busy_timeout = 0` and `2000`, including zero-timeout lock contention
     against a second writer), file WAL (`foreign_keys = 1`, `busy_timeout = 5000`, `wal`,
     `synchronous = 1`), and file DELETE (`foreign_keys = 1`, `busy_timeout = 1200`, `delete`).
   - Literal file paths containing `?`, `#`, and `%` open and reopen cleanly.
   - Non-mutating `UnsupportedSchemaVersion` on: (a) `delete`-mode file at `user_version = 2`
     (asserting exact SHA-256 unchanged, zero `-wal`/`-shm` created, legacy rows intact), (b)
     negative `user_version = -1`, (c) crash-left uncheckpointed WAL `(main=0, wal=2)` (asserting
     exact main + `-wal` bytes unchanged and no `-shm` mutation), and (d) admission of `(main=2,
     wal=1)`.
   - Corrupt 100-byte fake-header file, truncated file, non-SQLite file, and directory path fail
     with `SqliteOpenError.DriverError` (never `UnsupportedSchemaVersion`).
   - Session survival: after a failed SQL statement / typed `EventStoreError` on `:memory:`,
     pre-existing tables, rows, and pragmas (`foreign_keys = 1`, `busy_timeout`) remain intact.
   - Strict FIFO gate barrier test: active holder A, queued waiter B, cancelled waiter C, queued
     `close`, and late arrival D verify direct FIFO handoff without barging, zero permit loss on
     cancellation, uninterruptible `close` draining A and B, and D aborting with `StorageError`.
   - Public `SqliteDatabase.open` with injected unsupported backend rejects both WAL and DELETE
     configs with `SqliteOpenError.UnsupportedTargetStorage("js", _)`.
   - Reopening a MoonBit `v0.5.0` schema v1 database fixture with events, checkpoints, and
     snapshots preserves all rows cleanly.
