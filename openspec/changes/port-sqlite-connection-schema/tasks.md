# Tasks

Bead: `eventing-scala-9gj.4.1`

## 1. Tracer bullet: build wiring, Node.js `koffi` setup, and configuration types

- [ ] 1.1 Add `sqlite` (`modules/sqlite`, `eventing-sqlite`) cross-project (`JVMPlatform`,
  `JSPlatform`, `NativePlatform`, `CrossType.Pure`) to `build.sbt` depending on `core`,
  `kyo("kyo-sql-sqlite")`, and `kyo("kyo-schema-json")` (and `% Test` on `testkit` and
  `conformance`), configure JVM `--enable-native-access=ALL-UNNAMED` (`Test / fork := true`) and
  Scala.js `libkyo_sqlite` extraction into `KYO_FFI_KYO_SQLITE_PATH`, aggregate all three targets
  in `root`, and add `sqliteJVM`, `sqliteJS`, and `sqliteNative` to `test:jvm`, `test:js`, and
  `test:native` in `.config/mise/config.toml`.
- [ ] 1.2 Add root `package.json` and `package-lock.json` pinning devDependency `koffi`, ignore
  `node_modules/` in `.gitignore`, and wire `npm ci` (with npm cache) into
  `.github/actions/setup/action.yml` so `sqliteJS` runs real `kyo-sql-sqlite` in local dev and CI.
- [ ] 1.3 Implement `SqliteConfigError`, `SqliteOpenError`, `SqliteFilePath`, `FileJournalMode`,
  `SqliteStorage`, `BusyTimeout`, `SqliteConfig`, and `SqliteValue` in
  `modules/sqlite/src/main/scala/moonrockz/eventing/sqlite/SqliteConfig.scala` and
  `SqliteValue.scala`.
- [ ] 1.4 Add `SqliteConfigTest.scala` and `SqliteConfigLaws.scala` verifying path validation
  precedence, `BusyTimeout` bounds, immutable `SqliteConfig` constructors, and `SqliteValue`
  invariants across JVM, Scala.js, and Scala Native.

## 2. Schema DDL, non-mutating header guard, and `SqliteDatabase`

- [ ] 2.1 Implement `SqliteSchema.scala` with the exact MoonBit `v0.5.0` `STRICT` DDL
  (`currentSchemaVersion = 1`, `eventing_events`, `idx_eventing_events_stream_type_global_pos`,
  `eventing_checkpoints`, `eventing_snapshots`).
- [ ] 2.2 Implement platform `SqliteHeaderGuard` (`scala-jvm`, `scala-js`, `scala-native`) to
  inspect bytes `0..99` of an existing SQLite file read-only for magic `"SQLite format 3\u0000"`
  and big-endian `user_version` at bytes `60..63` before opening `SqliteClient`, plus platform
  `FfiErrorMapper` mapping `kyo.ffi.FfiLoadError.Unsupported` to
  `SqliteOpenError.UnsupportedTargetStorage("js", _)`.
- [ ] 2.3 Implement `SqliteDatabase.scala` with `SqliteDatabase.open` (direct `SqlConfig.Url` with
  `Address.Local`, single persistent connection pool, `foreign_keys = ON`, `busy_timeout`,
  `WAL`+`synchronous = NORMAL` vs `DELETE`, `BEGIN IMMEDIATE` `STRICT` DDL bootstrap, post-open
  `user_version` verification, error cleanup), `Meter.initMutexUnscoped` FIFO gate, uninterruptible
  draining idempotent `close`, `isClosed`, public `execute`/`query`/`queryOne`, and internal
  `withConnection`/`withImmediateTransaction` helpers.
- [ ] 2.4 Add `SqliteDatabaseTest.scala` covering in-memory pragmas, file-backed WAL and DELETE
  pragmas, idempotent reopen preserving data, non-mutating `UnsupportedSchemaVersion` (both `2` and
  `-1` on legacy `delete`-mode files preserving `journal_mode = "delete"` and legacy rows),
  `SqliteValue` binding (including `Blob`, `Null`, `Double.NaN` rejection), idempotent double
  `close` + post-close `StorageError`, FIFO serialization under concurrent fibers, and
  `UnsupportedTargetStorage` error mapping across JVM, Scala.js, and Scala Native.

## 3. Verification and review

- [ ] 3.1 Run `mise run check` (`Strict`) and confirm non-zero `kyo-test` counts on JVM, Scala.js,
  and Scala Native for all modules including `sqlite`, and confirm zero `org.openjdk.jmh` on
  `sqliteJVM`, `sqliteJS`, and `sqliteNative` compile classpaths.
- [ ] 3.2 Run read-only `code-review` against `CODING_STANDARDS.md` and
  `port-sqlite-connection-schema`, and fix all confirmed findings before merging into
  `campaign/wave-d-sqlite`.
