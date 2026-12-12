# Tasks: `port-indexeddb-schema-and-config`

Bead: eventing-scala-9gj.7.1

## 1. Module scaffolding and tracer bullet

- [x] 1.1 Register `indexeddbCore` (`modules/indexeddb-core`, JVM/JS/Native) and `indexeddb` (`modules/indexeddb`, JS-only) in `build.sbt` with `kyo(...)` dependencies, add them to `.config/mise/config.toml` (`test:jvm`, `test:js`, `test:native`), and pin `"fake-indexeddb": "6.2.9"` in `package.json` / `package-lock.json`.
- [x] 1.2 Implement `IdbConfig.scala` (constants, `IndexedDbConfigError`, all 8 `IndexedDbOpenError` variants with `VersionTooLow(requested: Long, existing: Maybe[Long])`, `IndexedDbCloseReason`, `IdbDurability`, `IndexedDbName`, `ObjectStoreName`, `IndexedDbSchemaVersion`, `BroadcastChannelName`, `ProjectionStoreSpec`, `IndexedDbConfig`) and `IdbKeys.scala` (`IndexedDbCodecError`, `IdbKeys` 8-byte unsigned big-endian `Long` key encoder/decoder and byte comparator).

## 2. Strict JSON codec, wire record DTOs, transaction program, and `InMemoryIdbBackend`

- [x] 2.1 Implement `IdbJsonCodec.scala` (strict RFC 8259 text validator, recursive `Structure.Value` persistable validator rejecting `Bytes`/`MapEntries`/`VariantCase`/`Instant`/`Duration`, `NaN`/`Infinity`, extreme exponents, duplicate keys, lone surrogates, excessive depth/size, plus canonical round-trip encoder) and `IdbRecords.scala` (`IdbPayloadDto`, `IdbMetadataDto`, `IdbEventRecord`, `IdbCheckpointRecord`, `IdbSnapshotRecord`, `IdbProjectionValue`, `IdbProjectionKey`, `IdbProjectionSnapshot`, `IdbProjectionOp`, `IndexedDbInlineProjection`, `CommitNotification` with `toJsonString` and `parseUntrusted`).
- [x] 2.2 Implement `IdbTransaction.scala` (`IdbTxMode`, `IdbCursorDirection`, `IdbTxKey` with W3C UTF-16 `Ordering`, validated `IdbKeyRange.bound`, `IdbRecord`, `IdbTxRequest` with insert-only `Add` and upsert `Put`, `IdbTxResponse`, `IdbTxStep[+A]` with `Batch`, `SampleClock`, `Complete`, `Abort`, `IdbBackend`) and `InMemoryIdbBackend.scala` (`AtomicRef[InMemoryBackendState]` + `Meter.initMutexUnscoped` serialization gate, atomic rollback, `Add` vs `Put` collision classification, sparse `by_stream_type_pos`, first-close-reason preservation, `closeWithReason`).

## 3. Scala.js `IdbEnvironment` and `BrowserIdbBackend` open/transaction runtime

- [x] 3.1 Implement `IdbEnvironment.scala` (`global`, `unavailable`, `fromDynamic`) and `BrowserIdbBackend.scala` (`open`, `scoped`) in `modules/indexeddb` with minimal private W3C JS facades, `oldVersion == 0` bootstrap guard, shared `parseSchemaFormatVersion` validator, internal store/keyPath/index structural drift checks, abandoned-`Blocked` late-`onupgradeneeded` abort & late-handle close, read-only `databases()` `VersionTooLow` lookup (no unversioned `open`), `onversionchange`/`onclose` lifecycle hooks, sequential `Batch` chaining inside `onsuccess`, `ArrayBuffer(0)` empty binary keys, `Add` + `event.preventDefault()` `by_event_id` constraint classification, and `Clock.get`/`Clock.let`-preserving `SampleClock`.
- [x] 3.2 Add package re-exports in `modules/indexeddb` for pure `moonrockz.eventing.indexeddb.core` types.

## 4. Unit tests, property laws, and `fake-indexeddb` open-guard / parity tests

- [x] 4.1 Port all config, key, hostile JSON/record DTO vectors (all non-JSON `Structure.Value` variants, `01`/`+1`/`1.`, duplicate keys, lone surrogates, `BigNum` canonicalization), `CommitNotification`, validated `IdbKeyRange`, UTF-16 `IdbTxKey` ordering, and `InMemoryIdbBackend` concurrency/close/cancellation unit tests in `modules/indexeddb-core/src/test/scala/` (`IdbCoreTest.scala`).
- [x] 4.2 Port all 4 property laws (`IdbKeysAndRecordsLaws.scala`) in `modules/indexeddb-core/src/test/scala/`: `encodeInt64Key`/`decodeInt64Key` bijection, strict unsigned lexicographical order preservation, `IndexedDbSchemaVersion` bounds round-trip, and `IdbEventRecord` + `CommitNotification` lossless 64-bit round-trip.
- [x] 4.3 Add `fake-indexeddb` JS test support (`FakeIdbTestSupport.scala`) and open-guard / interpreter-parity tests (`BrowserIdbBackendTest.scala`) in `modules/indexeddb/src/test/scala/` covering all 8 `IndexedDbOpenError` variants, future `schema_format_version = 2` abort, malformed metadata (`NaN`, `0`, `0.5`, string, missing), empty pre-existing `oldVersion > 0` DB, lookalike store, drifted keyPath/index definitions, `Blocked` with late `onupgradeneeded` abort, `VersionError` deletion and queued-upgrade races without DB recreation, `Scope` release/cancellation, and identical interpreter parity against `InMemoryIdbBackend` (primary-key / `by_stream_version` / `by_event_id` collisions, mixed cursor+write batches, empty binary keys, invalid ranges, rollback, read-after-write ordering).
- [x] 4.4 Run focused verification across `indexeddbCoreJVM`, `indexeddbCoreJS`, `indexeddbCoreNative`, and `indexeddb`, run Code Review and fix all findings, merge into `campaign/wave-e-indexeddb` (graduating to full `Strict` `mise run check` before PR / marking Wave E ported).
