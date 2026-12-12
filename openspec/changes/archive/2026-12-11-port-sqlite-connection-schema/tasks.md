# Tasks

Bead: `eventing-scala-9gj.4.1`

## 1. Tracer bullet: build wiring, Node `koffi 2.16.4`, Native OpenSSL, and live open/query/close

- [x] 1.1 Add `sqlite` (`modules/sqlite`, `eventing-sqlite`) cross-project (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` depending on `core`,
  `kyo("kyo-sql-sqlite")`, and `kyo("kyo-schema-json")` (and `% Test` on `testkit` and
  `conformance`), configure JVM `--enable-native-access=ALL-UNNAMED` (`Test / fork := true`),
  Scala.js `libkyo_sqlite` platform extraction (`KYO_FFI_KYO_SQLITE_PATH` + `NODE_PATH`), and
  Scala Native OpenSSL link options (`-lssl`, `-lcrypto` + macOS Homebrew OpenSSL lib path),
  aggregate all three targets in `root`, and add `sqliteJVM`, `sqliteJS`, and `sqliteNative` to
  `test:jvm`, `test:js`, and `test:native` in `.config/mise/config.toml`.
- [x] 1.2 Add root `package.json` and `package-lock.json` pinning `"koffi": "2.16.4"`, ignore
  `node_modules/` in `.gitignore`, and wire `npm ci` (with npm cache) into
  `.github/actions/setup/action.yml` so `sqliteJS` runs real `kyo-sql-sqlite` locally and in CI.
- [x] 1.3 Implement `opaque type SqliteFilePath`, `opaque type BusyTimeout`, `SqliteConfigError`,
  `SqliteOpenError`, `FileJournalMode`, `SqliteStorage`, `SqliteConfig`, `SqliteValue`, and
  `SqliteSchema` in `modules/sqlite/src/main/scala/moonrockz/eventing/sqlite/`.
- [x] 1.4 Implement minimal tracer-bullet `SqliteDatabase.open` / `query` / `close` via
  `SqliteBackendFactory.open` inside a supervised `Scope` fiber and verify a live smoke test opens,
  queries `PRAGMA user_version`, and closes SQLite on JVM, Scala.js (Node.js), and Scala Native.

## 2. Read-only header/WAL preflight, strict `FifoGate`, and full `SqliteDatabase` lifecycle

- [x] 2.1 Implement pure read-only `SqliteHeaderGuard` (main SQLite 3 header validation, WAL 32-byte
  header + cumulative checksum frame walker for effective committed page-1 `user_version`, hot
  rollback-journal check) with minimal platform byte-reading shims (`scala-jvm`, `scala-js`,
  `scala-native`) and `FfiErrorMapper` catching `FfiLoadError.Unsupported` from the panic channel.
- [x] 2.2 Implement strict non-reentrant `FifoGate` (direct ownership handoff, cancellation-safe
  waiter removal without permit loss) and complete `SqliteDatabase` (`open`, `scoped`, `isClosed`,
  uninterruptible draining idempotent `close`, `execute`, `query`, `queryOne`, `withConnection`,
  `withImmediateTransaction` keeping domain/panic outcomes as `Result` inside
  `useIndependentConnection` to preserve `:memory:` sessions, session-ID check, independent Kyo
  pool timeout vs `PRAGMA busy_timeout`, WAL + `synchronous = NORMAL` vs DELETE pragma verification).
- [x] 2.3 Add `SqliteConfigTest.scala`, `SqliteConfigLaws.scala`, and `SqliteDatabaseTest.scala`
  covering: opaque path rules (MoonBit Unicode whitespace, lone surrogates, ASCII controls,
  `":memory:"`, literal `?`/`#`/`%` paths), `BusyTimeout` (`0` including real lock contention,
  `5000`, `3_600_000`, bounds), WAL & DELETE pragmas, non-mutating `UnsupportedSchemaVersion` for
  `delete`-mode `2`, `-1`, uncheckpointed WAL `(main=0, wal=2)` byte-hash equality, admission of
  `(main=2, wal=1)`, corrupt/fake-header/directory `DriverError`, `:memory:` survival across domain
  errors, FIFO gate barrier + cancellation + draining `close`, `UnsupportedTargetStorage` via
  public `open` for WAL & DELETE, and reopening a MoonBit v1 fixture on JVM, Scala.js, and Scala
  Native.

## 3. Verification and review

- [x] 3.1 Run `mise run check` (`Strict`), confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`, and verify zero `org.openjdk.jmh` on
  resolved compile/test classpaths and published POM exclusions.
- [x] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-sqlite-connection-schema`, and fix all confirmed findings before merging into
  `campaign/wave-d-sqlite`.
