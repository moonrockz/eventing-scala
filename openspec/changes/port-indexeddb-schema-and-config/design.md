# Design: `port-indexeddb-schema-and-config`

## Context

`moonrockz/eventing` (`v0.5.0`, commit `1b9a565a75929469951b1a0e41ad7e5273023b37`) splits
`eventing-indexeddb` into a pure multi-target `core` package (`pkgs/eventing-indexeddb/core`) and a
JS-only Web Platform shell (`pkgs/eventing-indexeddb`). This matches `CODING_STANDARDS.md` §4
(three-target pure core on JVM, Scala.js, and Scala Native; target-restricted browser adapter in its
own Scala.js-only module).

## Architecture

### Module Split

1. **`modules/indexeddb-core` (`indexeddbCore`, artifact `eventing-indexeddb-core`)**:
   - `crossProject(JVMPlatform, JSPlatform, NativePlatform)` (`CrossType.Pure`), aggregated in `root`.
   - Package: `moonrockz.eventing.indexeddb.core`.
   - Dependencies: `core`, `kyo("kyo-schema-json")`, plus `testkit % Test`, `conformance % Test`.
   - Contains:
     - `IdbConfig.scala`: constants (`metaStoreName = "eventing_meta"`,
       `eventsStoreName = "eventing_events"`, `checkpointsStoreName = "eventing_checkpoints"`,
       `snapshotsStoreName = "eventing_snapshots"`, `currentSchemaFormatVersion = 1`,
       `maxIndexedDbSchemaVersion = 9_007_199_254_740_991L`), `IndexedDbConfigError`,
       `IndexedDbOpenError`, `IndexedDbCloseReason`, `IdbDurability`, `IndexedDbName`,
       `ObjectStoreName`, `IndexedDbSchemaVersion`, `BroadcastChannelName`, `ProjectionStoreSpec`,
       `IndexedDbConfig`.
     - `IdbKeys.scala`: `IndexedDbCodecError`, `IdbKeys.encodeInt64Key`, `decodeInt64Key`,
       `minInt64Key`, `maxInt64Key`, `compareKeyBytes`, `globalPositionKey`, `streamVersionKey`.
     - `IdbRecords.scala`: `IdbPayloadDto`, `IdbMetadataDto`, `IdbEventRecord`,
       `IdbCheckpointRecord`, `IdbSnapshotRecord`, `IdbProjectionValue`, `IdbProjectionKey`,
       `IdbProjectionSnapshot`, `IdbProjectionOp`, `IndexedDbInlineProjection`, `CommitNotification`.
     - `IdbTransaction.scala`: index constants (`byStreamVersionIndex = "by_stream_version"`,
       `byEventIdIndex = "by_event_id"`, `byStreamTypePosIndex = "by_stream_type_pos"`),
       `IdbTxMode`, `IdbCursorDirection`, `IdbTxKey` (with W3C IndexedDB `Ordering[IdbTxKey]`:
       `Str < Bin < StrBin`, UTF-16 code-unit `String` comparison, unsigned lexicographical byte
       comparison), `IdbKeyRange` (`All`, `Only`, `LowerBound`, `UpperBound`, `Bound`, `contains`),
       `IdbRecord`, `IdbTxRequest`, `IdbTxResponse`, `IdbTxStep[+A]`, `IdbBackend`.
     - `InMemoryIdbBackend.scala`: pure immutable `InMemoryDbState` stored in Kyo
       `AtomicRef[InMemoryBackendState]` with atomic `readwrite` rollback, `by_event_id` and
       `by_stream_version` uniqueness enforcement, `by_stream_type_pos` sparse indexing (omitting
       absent `streamType`), and `closeWithReason` for lifecycle tests.

2. **`modules/indexeddb` (`indexeddb`, artifact `eventing-indexeddb`)**:
   - Scala.js-only sbt project (`.enablePlugins(ScalaJSPlugin)`), aggregated in `root`, added to
     `test:js`.
   - Package: `moonrockz.eventing.indexeddb`.
   - Dependencies: `indexeddbCore.js`, plus `testkit.js % Test`, `conformance.js % Test`. Zero
     external Scala.js DOM library dependencies (uses minimal private `scala.scalajs.js` facades for
     W3C `IDBFactory`, `IDBOpenDBRequest`, `IDBDatabase`, `IDBTransaction`, `IDBObjectStore`,
     `IDBIndex`, `IDBKeyRange`, `IDBCursorWithValue`).
   - Contains in this change:
     - `IdbEnvironment.scala`: `IdbEnvironment.global`, `IdbEnvironment.unavailable`,
       `IdbEnvironment.fromDynamic(indexedDB, idbKeyRange)` (for clean `fake-indexeddb` injection in
       tests without Node globals in production code).
     - `BrowserIdbBackend.scala`: `BrowserIdbBackend.open(config, env, onExternalClose)` enforcing
       all open-time schema, upgrade, drift, and versionchange guards, plus `IdbBackend` transaction
       interpreter driving `IdbTxStep[A]` synchronously inside JS `IDBRequest.onsuccess` callbacks
       with zero mid-transaction async suspension.
     - Re-exports of pure `moonrockz.eventing.indexeddb.core` domain types.

## Key Invariants

- **On-disk IndexedDB schema interoperability with `moonrockz/eventing` `v0.5.0`**:
  - Internal object stores: `eventing_meta` (out-of-line string key `"schema"` ->
    `{ schema_format_version: 1 }`), `eventing_events` (`keyPath: "global_pos_key"`, indexes
    `by_stream_version` on `["stream_id", "stream_version_key"]` unique, `by_event_id` on
    `"event_id"` unique, `by_stream_type_pos` on `["stream_type", "global_pos_key"]` non-unique),
    `eventing_checkpoints` (out-of-line string key `projectionName` -> `{ position: "<decimal>" }`),
    `eventing_snapshots` (out-of-line string key `streamId` ->
    `{ stream_version, schema_version, recorded_at, payload }`), and declared custom projection
    stores (out-of-line string keys -> `{ json: "<json-string>" }` or `{ binary: Uint8Array }`).
  - All 64-bit integer coordinates stored as decimal strings alongside 8-byte unsigned big-endian
    `Uint8Array` index keys (`0x00..0x7F` leading byte) so IndexedDB comparisons stay exact above
    `2^53 - 1`.
  - JSON payloads and JSON projection values are serialized through strict `kyo-schema-json` into
    JSON strings (rejecting non-JSON `Structure.Value` variants such as `Bytes`, `Optional`,
    `Tagged`, `NaN`, or `Infinity`) so arbitrary-precision numbers survive JS structured clone.
  - Binary bytes are always copied into standalone `Uint8Array` instances on write and copied out
    into fresh `Chunk[Byte]` on read so no mutable backing buffer aliases escape.
- **Upgrade-time fail-closed format guard**:
  - Inside `onupgradeneeded`, when `eventing_meta` already exists, read `eventing_meta.get("schema")`
    FIRST and validate `schema_format_version` is an integer in `1..=currentSchemaFormatVersion`
    BEFORE creating any missing stores; abort `req.transaction` immediately on violation or
    malformed metadata.
  - When `eventing_meta` does not exist and `event.oldVersion > 0` with existing non-eventing object
    stores, abort `req.transaction` with `MissingEventingStores`.
  - On non-upgrade open, check all 4 internal stores and all declared projection stores exist in
    `db.objectStoreNames`, then read `eventing_meta["schema"]` in a `readonly` transaction to verify
    `schema_format_version <= 1`.
  - If `req.onblocked` fires, settle the open promise immediately with `IndexedDbOpenError.Blocked`,
    and if `req.onsuccess` later fires after the blocker releases, close the late `IDBDatabase`
    handle immediately to prevent connection leaks.
- **Functional Scala (`CODING_STANDARDS.md` §1)**:
  - Zero `var`, `while`, `return`, `null`, `throw`, `asInstanceOf`, `.eval`, or `AllowUnsafe` in
    `modules/indexeddb-core`.
  - `IdbTxStep[+A]` returns `Complete(value: A)` directly so transaction programs never capture
    mutable result cells.
  - `InMemoryIdbBackend` stores immutable `InMemoryDbState` in `AtomicRef` and executes `IdbTxStep`
    with a `@tailrec` interpreter loop, committing `nextState` atomically only on `Complete(a)`
    (serializing `readwrite` transactions through a Kyo `Semaphore` / CAS loop so concurrent
    in-memory transactions cannot lose updates).
  - Strict JS interop boundary in `modules/indexeddb`: raw JS facades and `scala.scalajs.js`
    conversions are isolated inside private helpers in `BrowserIdbBackend.scala` and
    `IdbEnvironment.scala`, converting all JS errors to typed `IndexedDbOpenError` /
    `EventStoreError`.

## Differences from the Source

| Area | MoonBit `v0.5.0` (`1b9a565a`) | Scala 3 + Kyo (`eventing-scala`) | Label |
| --- | --- | --- | --- |
| Target set | 4 targets (`wasm`, `wasm-gc`, `js`, `native`) for `core`; `js` only for shell | 3 targets (`jvm`, `js`, `native`) for `indexeddb-core`; `js` only for `indexeddb` | `Owner` — matches repo cross-target policy and `CODING_STANDARDS.md` §4 |
| Smart constructors & errors | `fn Foo::Foo(...) -> Foo raise Err` (`suberror`) | `def parse(...): Either[Err, Foo]` (`enum` ADT); `BrowserIdbBackend.open` uses `A < (Async & Abort[IndexedDbOpenError])` | `Owner` — matches Waves A–D functional Scala + Kyo convention |
| JSON value representation | MoonBit `@json.Json` | `kyo.Structure.Value` encoded/decoded via `kyo-schema-json` (rejecting non-JSON variants like `NaN`/`Infinity`/`Bytes`/`Tagged`) | `Owner` — matches `Payload.Json(Structure.Value)` policy (`PORTING.md`) |
| Binary representation | MoonBit `Bytes` | Immutable `kyo.Chunk[Byte]` (copied to/from standalone `js.typedarray.Uint8Array` on JS) | `Owner` — matches `Payload.Binary(Chunk[Byte], ContentType)` |
| Transaction step result type | `IdbTxStep` (`Complete` without value; callers mutate captured `mut result`) | Parameterized `IdbTxStep[+A]` with `Complete(value: A)` and `IdbBackend.runTx[A](...): A < (Async & Abort[EventStoreError])` | `Call` — eliminates all mutable `var` cells from pure core per `CODING_STANDARDS.md` §1 |
| `IdbPayloadDto.fromPayload` | Infallible (`@json.Json.stringify` never fails) | Returns `Either[IndexedDbCodecError, IdbPayloadDto]` because `Structure.Value` can contain non-JSON variants (`Bytes`, `Optional`, `Tagged`, non-finite `Decimal`) | `Call` — fail-closed validation on non-JSON `Structure.Value` |
| `IdbEventRecord` / `IdbSnapshotRecord` factory | `from_stored_event` / `from_snapshot` infallible | Returns `Either[IndexedDbCodecError, ...]` propagating `IdbPayloadDto.fromPayload` | `Call` — preserves total pure functions without throwing |
| `InMemoryIdbBackend.open` | Synchronous constructor returning mutable struct | `InMemoryIdbBackend.init(config): InMemoryIdbBackend < Sync` allocating Kyo `AtomicRef` + write serialization lock | `Call` — pure Kyo effectful initialization without mutable `var` |
| `fake-indexeddb` test dependency | Loaded via `EVENTING_FAKE_IDB` env var | Pinned `"fake-indexeddb": "6.2.9"` in root `package.json` (`npm ci` already runs in CI) loaded directly in `indexeddb` JS tests | `Call` — zero manual env-var setup for local and CI `mise run test:js` |
| Clock type | `@eventing.Clock` (`() -> Timestamp`) | `moonrockz.eventing.EventClock` (`now: Timestamp < Sync`) | `Owner` — matches `eventing-core` `EventClock` |

## Risks & Mitigations

- **IndexedDB auto-commit on JS microtask boundaries**: In W3C IndexedDB and `fake-indexeddb`, any
  async suspension (`Promise.then` / Kyo fiber yield) between requests inside an `IDBTransaction`
  causes the transaction to auto-commit (`TransactionInactiveError`). Mitigation: `BrowserIdbBackend`
  executes `start()` and every `next(responses)` continuation synchronously inside `onsuccess`
  callbacks, matching MoonBit's `js_run_tx` callback loop, and resolves the Kyo `Promise` only on
  `tx.oncomplete` or `tx.onabort`.
- **`fake-indexeddb` vs Chromium `onupgradeneeded` / `VersionError` subtleties**: Both `fake-indexeddb`
  and Chromium handle `VersionError` and `tx.abort()` during `onupgradeneeded`; open-guard tests in
  `modules/indexeddb` will exercise all 7 `IndexedDbOpenError` variants directly against
  `fake-indexeddb` in this change, and Change 3 will verify real Chromium as well.
