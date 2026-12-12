# Tasks: `port-indexeddb-schema-and-config`

Bead: eventing-scala-9gj.7.1

## 1. Module scaffolding and tracer bullet

- [ ] 1.1 Register `indexeddbCore` (`modules/indexeddb-core`, JVM/JS/Native) and `indexeddb` (`modules/indexeddb`, JS-only) in `build.sbt` with `kyo(...)` dependencies, add them to `.config/mise/config.toml` (`test:jvm`, `test:js`, `test:native`), and pin `"fake-indexeddb": "6.2.9"` in `package.json` / `package-lock.json`.
- [ ] 1.2 Implement `IdbConfig.scala` (constants, `IndexedDbConfigError`, `IndexedDbOpenError`, `IndexedDbCloseReason`, `IdbDurability`, `IndexedDbName`, `ObjectStoreName`, `IndexedDbSchemaVersion`, `BroadcastChannelName`, `ProjectionStoreSpec`, `IndexedDbConfig`) and `IdbKeys.scala` (`IndexedDbCodecError`, `IdbKeys` 8-byte unsigned big-endian `Long` key encoder/decoder and byte comparator).

## 2. Wire record DTOs, transaction program, and `InMemoryIdbBackend`

- [ ] 2.1 Implement `IdbRecords.scala` (`IdbPayloadDto`, `IdbMetadataDto`, `IdbEventRecord`, `IdbCheckpointRecord`, `IdbSnapshotRecord`, `IdbProjectionValue`, `IdbProjectionKey`, `IdbProjectionSnapshot`, `IdbProjectionOp`, `IndexedDbInlineProjection`, `CommitNotification` with `toJsonString` and `parseUntrusted`).
- [ ] 2.2 Implement `IdbTransaction.scala` (`IdbTxMode`, `IdbCursorDirection`, `IdbTxKey` with W3C IndexedDB ordering, `IdbKeyRange`, `IdbRecord`, `IdbTxRequest`, `IdbTxResponse`, `IdbTxStep[+A]`, `IdbBackend`) and `InMemoryIdbBackend.scala` (atomic snapshot rollback, unique index enforcement, sparse `by_stream_type_pos` index, `closeWithReason`).

## 3. Scala.js `IdbEnvironment` and `BrowserIdbBackend` open/transaction runtime

- [ ] 3.1 Implement `IdbEnvironment.scala` (`global`, `unavailable`, `fromDynamic`) and `BrowserIdbBackend.scala` in `modules/indexeddb` with minimal private W3C JS facades, full `onupgradeneeded` / non-upgrade format and drift guards, `VersionTooLow` probe, `Blocked` handling, `onversionchange` / `onclose` hooks, and synchronous `IdbTxStep[A]` transaction interpreter.
- [ ] 3.2 Add package re-exports in `modules/indexeddb` for pure `moonrockz.eventing.indexeddb.core` types.

## 4. Unit tests, property laws, and `fake-indexeddb` open-guard tests

- [ ] 4.1 Port all config, key, record DTO, `CommitNotification`, `IdbKeyRange`, and `InMemoryIdbBackend` unit tests in `modules/indexeddb-core/src/test/scala/` (`IdbCoreTest.scala`).
- [ ] 4.2 Port all 4 property laws (`IdbKeysAndRecordsLaws.scala`) in `modules/indexeddb-core/src/test/scala/`: `encodeInt64Key`/`decodeInt64Key` bijection, strict unsigned lexicographical order preservation, `IndexedDbSchemaVersion` bounds round-trip, and `IdbEventRecord` + `CommitNotification` lossless 64-bit round-trip.
- [ ] 4.3 Add `fake-indexeddb` JS test support (`FakeIdbTestSupport.scala`) and open-guard / transaction-interpreter tests (`BrowserIdbBackendTest.scala`) in `modules/indexeddb/src/test/scala/` covering all 7 `IndexedDbOpenError` variants (including future `schema_format_version = 2` aborting before store creation, malformed schema meta, foreign DB, `VersionTooLow`, `MissingProjectionStore`, `Blocked`, `Unavailable`), `versionchange` / `Abnormal` close, and atomic rollback.
- [ ] 4.4 Run focused verification across `indexeddbCoreJVM`, `indexeddbCoreJS`, `indexeddbCoreNative`, and `indexeddb`, then run Code Review and fix all findings before merging into `campaign/wave-e-indexeddb`.
