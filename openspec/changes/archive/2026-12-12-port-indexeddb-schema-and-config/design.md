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
       `IndexedDbOpenError` (all 8 variants: `Unavailable`, `UnsupportedSchemaVersion`,
       `VersionTooLow(requested: Long, existing: Maybe[Long])`, `Blocked`, `UpgradeAborted`,
       `MissingProjectionStore`, `MissingEventingStores`, `StorageError`), `IndexedDbCloseReason`,
       `IdbDurability`, `IndexedDbName`, `ObjectStoreName`, `IndexedDbSchemaVersion`,
       `BroadcastChannelName`, `ProjectionStoreSpec`, `IndexedDbConfig`.
     - `IdbKeys.scala`: `IndexedDbCodecError`, `IdbKeys.encodeInt64Key`, `decodeInt64Key`,
       `minInt64Key`, `maxInt64Key`, `compareKeyBytes`, `globalPositionKey`, `streamVersionKey`.
     - `IdbJsonCodec.scala`: strict RFC 8259 persistable JSON domain shared by event, snapshot, and
       projection codecs (aligned with `SqliteRowCodec` / `JsonlCodec`):
       - Recursive `validatePersistableJson(value: Structure.Value)` rejecting non-JSON RC7
         variants (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`), non-finite
         `Decimal` (`NaN`, `Infinity`, `-Infinity`), extreme `BigNum` exponents (`|exp| > 308` or
         `|scale| > 308`), duplicate object keys, lone UTF-16 surrogates, nesting depth `> 512`,
         and collection entries `> 1_000_000`.
       - Strict RFC 8259 lexical/structural `validateStrictJsonText(text: String)` rejecting
         non-standard syntax (`01`, `+1`, `1.`, trailing commas, unescaped controls, lone
         surrogates, duplicate decoded object keys including Unicode escapes like `{"x":1,"\u0078":2}`).
       - `encodeCanonicalJson(value: Structure.Value): Either[IndexedDbCodecError, (String, Structure.Value)]`
         validating, encoding via `kyo.Json.encode`, and decoding via `decodeStrictJson` so
         canonical numeric representations (e.g., `BigNum(1)` -> `Integer(1L)`, `BigNum(1.25)` ->
         `Decimal(1.25)`) are identical across first append, reads, and positional retries.
     - `IdbRecords.scala`: `IdbPayloadDto`, `IdbMetadataDto`, `IdbEventRecord`,
       `IdbCheckpointRecord`, `IdbSnapshotRecord`, `IdbProjectionValue`, `IdbProjectionKey`,
       `IdbProjectionSnapshot`, `IdbProjectionOp`, `IndexedDbInlineProjection`, `CommitNotification`.
       All string fields checked for lone UTF-16 surrogates on encode.
     - `IdbTransaction.scala`: index constants (`byStreamVersionIndex = "by_stream_version"`,
       `byEventIdIndex = "by_event_id"`, `byStreamTypePosIndex = "by_stream_type_pos"`),
       `IdbTxMode`, `IdbCursorDirection`, `IdbTxKey` (with W3C IndexedDB `Ordering[IdbTxKey]`:
       `Str < Bin < StrBin`, UTF-16 code-unit `String.compareTo`, unsigned lexicographical byte
       comparison), `IdbKeyRange` (`All`, `Only`, `LowerBound`, `UpperBound`, and validated
       `IdbKeyRange.bound(lower, upper, lowerOpen, upperOpen): Either[IndexedDbCodecError, IdbKeyRange]`
       making reversed bounds and equal-with-open bounds unrepresentable), `IdbRecord`,
       `IdbTxRequest` (`Get`, `GetByIndex`, `Add` for insert-only events, `Put` for mutable
       upserts, `Delete`, `ReadCursor`), `IdbTxResponse`, `IdbTxStep[+A]` (`Batch`,
       `SampleClock(clock: EventClock, next: Timestamp => IdbTxStep[A])`, `Complete(value: A)`,
       `Abort(error: EventStoreError)`), `IdbBackend`.
     - `InMemoryIdbBackend.scala`: pure immutable `InMemoryDbState` stored in Kyo
       `AtomicRef[InMemoryBackendState]` serialized across both `ReadOnly` and `ReadWrite`
       transactions via a database-wide Kyo `Meter.initMutexUnscoped` gate. Inside the gate,
       re-checks `closed` before starting and before committing, executes `Batch` requests
       sequentially, enforces insert-only `Add` semantics on `eventing_events` (classifying
       `by_event_id` collisions as `DuplicateEventId` and primary-key/`by_stream_version`
       collisions as `StorageError`), executes `SampleClock` in Kyo `Sync` with nonfatal panic
       capture mapped to `StorageError`, enforces `by_stream_type_pos` sparse indexing, rolls back
       atomically on any `Abort` or failure, preserves the first `IndexedDbCloseReason`, and
       exposes `closeWithReason` for lifecycle tests.

2. **`modules/indexeddb` (`indexeddb`, artifact `eventing-indexeddb`)**:
   - Scala.js-only sbt project (`.enablePlugins(ScalaJSPlugin)`), aggregated in `root`, added to
     `test:js`.
   - Package: `moonrockz.eventing.indexeddb`.
   - Dependencies: `indexeddbCore.js`, plus `testkit.js % Test`, `conformance.js % Test`. Zero
     external Scala.js DOM library dependencies (minimal private `scala.scalajs.js` facades for W3C
     `IDBFactory`, `IDBOpenDBRequest`, `IDBDatabase`, `IDBTransaction`, `IDBObjectStore`,
     `IDBIndex`, `IDBKeyRange`, `IDBCursorWithValue`).
   - Contains in this change:
     - `IdbEnvironment.scala`: `IdbEnvironment.global`, `IdbEnvironment.unavailable`,
       `IdbEnvironment.fromDynamic(indexedDB, idbKeyRange)` (for clean `fake-indexeddb` injection in
       tests without Node globals in production code).
     - `BrowserIdbBackend.scala`: `BrowserIdbBackend.open(config, env, onExternalClose)` and
       `BrowserIdbBackend.scoped(config, env, onExternalClose)` (managing handle acquisition,
       cancellation, and release behind Kyo `Scope`), enforcing all open-time schema, upgrade,
       drift, `Blocked`, `VersionTooLow`, and `versionchange`/`Abnormal` guards, plus the
       `IdbBackend` transaction interpreter.
     - Re-exports of pure `moonrockz.eventing.indexeddb.core` domain types.

## Key Invariants

- **On-disk IndexedDB schema interoperability with `moonrockz/eventing` `v0.5.0`**:
  - Internal object stores: `eventing_meta` (out-of-line string key `"schema"` ->
    `{ schema_format_version: 1 }`), `eventing_events` (`keyPath: "global_pos_key"`, indexes
    `by_stream_version` on `["stream_id", "stream_version_key"]` unique `multiEntry = false`,
    `by_event_id` on `"event_id"` unique `multiEntry = false`, `by_stream_type_pos` on
    `["stream_type", "global_pos_key"]` non-unique `multiEntry = false`), `eventing_checkpoints`
    (out-of-line string key `projectionName` -> `{ position: "<decimal>" }`), `eventing_snapshots`
    (out-of-line string key `streamId` -> `{ stream_version, schema_version, recorded_at, payload }`),
    and declared custom projection stores (out-of-line string keys -> `{ json: "<json-string>" }`
    or `{ binary: Uint8Array }`).
  - All 64-bit integer coordinates stored as decimal strings alongside 8-byte unsigned big-endian
    `Uint8Array` index keys (`0x00..0x7F` leading byte) so IndexedDB comparisons stay exact above
    `2^53 - 1`.
  - Empty binary keys (`IdbTxKey.Bin(Chunk.empty)`) convert to a standalone 0-byte
    `js.typedarray.ArrayBuffer(0)` on JS so both `fake-indexeddb 6.2.9` and Chromium accept them
    uniformly; non-empty binary keys and binary payloads/snapshots/projections are always copied
    into standalone `Uint8Array` instances on write and fresh `Chunk[Byte]` on read.
  - JSON payloads and JSON projection values pass through `IdbJsonCodec` (strict RFC 8259 grammar,
    persistable `Structure.Value` domain, canonical round-trip). Shared MoonBit ↔ Scala JSON
    interop domain is RFC 8259 JSON with unique object keys, valid UTF-8 (no lone surrogates), and
    finite IEEE-754 double numbers (`±1.79e308`), with 64-bit coordinates represented as decimal
    strings in wire DTOs.
- **Fail-closed schema ownership, upgrade, drift, and `Blocked`/`VersionTooLow` guards**:
  - One shared `parseSchemaFormatVersion(raw)` parser is used on both upgrade and non-upgrade
    paths: accepts ONLY finite integer numbers in `1..=currentSchemaFormatVersion`; integer
    `> currentSchemaFormatVersion` maps to `UnsupportedSchemaVersion(found, 1)`; missing, `NaN`,
    `0`, `0.5`, negative, string, or non-object metadata maps to `StorageError` (aborting
    `onupgradeneeded` before modifying stores).
  - Fresh bootstrap occurs ONLY when `event.oldVersion == 0`.
  - For any existing database (`event.oldVersion > 0` on upgrade, or non-upgrade open):
    - All 4 internal stores (`eventing_meta`, `eventing_events`, `eventing_checkpoints`,
      `eventing_snapshots`) MUST exist; otherwise fail with `MissingEventingStores` (including
      empty pre-existing `oldVersion > 0` DBs and lookalike DBs lacking `eventing_meta`), aborting
      `onupgradeneeded` before any DDL.
    - `eventing_meta["schema"]` MUST pass `parseSchemaFormatVersion`.
    - Structural schema validation inspects `keyPath` on all 4 internal stores and checks
      `eventing_events`'s three indexes (`by_stream_version`, `by_event_id`, `by_stream_type_pos`)
      for exact `keyPath`, `unique`, and `multiEntry` flags; any structural drift fails closed with
      `IndexedDbOpenError.StorageError` (aborting `onupgradeneeded` before any DDL, or closing the
      handle on non-upgrade open).
    - Supported upgrades (`oldVersion > 0`, `schema_format_version == 1`, valid internal stores
      and indexes) create ONLY missing declared custom projection stores (`keyPath == null`).
  - On `req.onblocked`: mark the request `abandoned = true` and settle immediately with
    `IndexedDbOpenError.Blocked`. If a late `req.onupgradeneeded` subsequently fires while
    `abandoned == true`, call `req.transaction.abort()` IMMEDIATELY before reading metadata or
    creating stores so the database version and schema remain untouched. If a late `req.onsuccess`
    fires while `abandoned == true`, close the late handle immediately.
  - On `VersionError`: report `IndexedDbOpenError.VersionTooLow(requested, existing)` directly
    without issuing a second unversioned `indexedDB.open(name)` (which could recreate a deleted
    database or block behind a queued upgrade). When `typeof indexedDB.databases === "function"`,
    perform a read-only `indexedDB.databases()` lookup to populate `existing: Maybe[Long]`
    (`Maybe.empty` if unavailable or deleted in flight).
- **Unified transaction semantics & synchronous callback chaining**:
  - `Batch` executes requests strictly sequentially on BOTH `InMemoryIdbBackend` and
    `BrowserIdbBackend` (`BrowserIdbBackend` chains request `i + 1` inside request `i`'s `onsuccess`
    callback), so mixed cursor + write batches observe identical request-by-request order.
  - `IdbTxRequest.Add` enforces insert-only semantics on `eventing_events` on both backends;
    `IdbTxRequest.Put` is reserved for mutable upserts. When `Add` on `eventing_events` raises
    `ConstraintError` in `BrowserIdbBackend`, the error handler calls `event.preventDefault()`,
    probes `by_event_id.get(eventId)` inside the same transaction to classify `DuplicateEventId` vs
    `StorageError`, and then calls `tx.abort()`.
  - W3C IndexedDB auto-commits a transaction when control returns to the event loop task queue with
    no pending requests (not on every microtask, though Kyo `Async` fiber rescheduling can cross a
    task boundary and trigger `TransactionInactiveError`). `BrowserIdbBackend` therefore drives
    `IdbTxStep[A]` synchronously inside `IDBRequest.onsuccess` callbacks and completes the bridged
    `scala.concurrent.Promise` (lifted via `Async.fromFuture`) only on `tx.oncomplete` /
    `tx.onabort` / `tx.onerror`.
  - `IdbTxStep.SampleClock` executes `EventClock.now: Timestamp < Sync` inside Kyo `Sync` in
    `InMemoryIdbBackend` (zero `AllowUnsafe`) and at the single private `BrowserIdbBackend` JS
    callback boundary restoring the captured `Clock.get` via `Clock.let(scopedClock)` (preserving
    caller's scoped `Clock.let(...)` for `EventClock.fromKyoClock`, documented per
    `CODING_STANDARDS.md` §2 lines 85–87).
  - Close and interruption lifecycle: explicit or external close preserves the first
    `IndexedDbCloseReason`, rejects subsequent transactions with `EventStoreError.StorageError`,
    and treats fiber interruption after `IDBTransaction` submission as an unknown-outcome boundary
    recoverable via positional idempotent retry.
- **Functional Scala (`CODING_STANDARDS.md` §1)**:
  - Zero `var`, `while`, `return`, `null`, `throw`, `asInstanceOf`, `.eval`, or `AllowUnsafe` in
    `modules/indexeddb-core`.

## Differences from the Source

| Area | MoonBit `v0.5.0` (`1b9a565a`) | Scala 3 + Kyo (`eventing-scala`) | Label |
| --- | --- | --- | --- |
| Target set | 4 targets (`wasm`, `wasm-gc`, `js`, `native`) for `core`; `js` only for shell | 3 targets (`jvm`, `js`, `native`) for `indexeddb-core`; `js` only for `indexeddb` | `Owner` — matches repo cross-target policy and `CODING_STANDARDS.md` §4 |
| Requirement 5 change split | Requirement 5 includes engine algorithms & conformance in `indexeddb-schema-and-config` | `port-indexeddb-schema-and-config` delivers the 3-target pure core, transaction protocol, `InMemoryIdbBackend`, and `BrowserIdbBackend` open guards; engine algorithms and shared conformance complete in `port-indexeddb-event-store` before `PORTING.md` marks Wave E complete | `Call` — keeps each OpenSpec change story-sized and independently reviewable |
| Smart constructors & errors | `fn Foo::Foo(...) -> Foo raise Err` (`suberror`) | `def parse(...): Either[Err, Foo]` (`enum` ADT); `BrowserIdbBackend.open`/`scoped` use `A < (Async & Abort[IndexedDbOpenError])` / `Scope` | `Owner` — matches Waves A–D functional Scala + Kyo convention |
| JSON value domain & interop | MoonBit `@json.Json` (IEEE-754 `Double` numbers, last-write-wins duplicate keys) | `kyo.Structure.Value` via `IdbJsonCodec` (strict RFC 8259, rejecting `Bytes`/`MapEntries`/`VariantCase`/`Instant`/`Duration`, non-finite `Decimal`, extreme `BigNum` exponents, duplicate keys, lone surrogates; canonical round-trip). Shared MoonBit↔Scala domain is RFC 8259 with unique keys and finite IEEE-754 numbers; Scala additionally preserves arbitrary-precision `BigNum` | `Call` — aligns with `SqliteRowCodec`/`JsonlCodec` and prevents silent JSON loss |
| `IdbTxKey` string ordering | `String.compare` (Unicode code-point order; places `😀` after `U+E000`) | `String.compareTo` (UTF-16 code-unit order; places `😀` before `U+E000`, matching W3C IndexedDB and Chromium) | `Call` — deliberate source correction matching W3C IndexedDB key ordering |
| `IdbKeyRange.Bound` validation | Runtime `Bound.contains` returns `false` for reversed/empty-open bounds | Smart constructor `IdbKeyRange.bound(...)` rejects reversed bounds and equal bounds with open endpoints before interpretation | `Call` — makes invalid W3C `IDBKeyRange` states unrepresentable |
| `VersionTooLow.existing` | `existing: Int64` probed via second unversioned `indexedDB.open` | `existing: Maybe[Long]` via read-only `indexedDB.databases()` lookup (no unversioned `open`) | `Call` — prevents recreating deleted databases or blocking on queued upgrades |
| Open-time structural drift checks | Checks store names and upgrade-only format guard | Shared format parser on both paths + `oldVersion == 0` bootstrap guard + keyPath and index (`by_stream_version`, `by_event_id`, `by_stream_type_pos`) structural validation + abandoned-`Blocked` late-upgrade abort | `Call` — fail-closed schema ownership preventing silent corruption or late DDL |
| Transaction write semantics & step ADT | `IdbTxStep` (`Complete` without value + `Put` for events + parallel batch) | Parameterized `IdbTxStep[+A]` (`Batch` sequential, `SampleClock`, `Complete(value: A)`, `Abort`), insert-only `Add` for events, `Put` for mutable records, evidence-based `by_event_id` constraint classification, `ArrayBuffer(0)` for empty binary keys | `Call` — eliminates mutable cells and guarantees identical browser and in-memory semantics |
| `InMemoryIdbBackend` init & concurrency | Synchronous mutable struct | `InMemoryIdbBackend.init(config): InMemoryIdbBackend < Sync` with `AtomicRef[InMemoryBackendState]` + `Meter.initMutexUnscoped` serialization gate | `Call` — pure Kyo effectful concurrency without lost updates |
| `fake-indexeddb` test dependency | Loaded via `EVENTING_FAKE_IDB` env var | Pinned `"fake-indexeddb": "6.2.9"` in root `package.json` (`npm ci` already runs in CI) | `Call` — zero manual env-var setup for local and CI `mise run test:js` |
| Clock type | `@eventing.Clock` (`() -> Timestamp`) | `moonrockz.eventing.EventClock` (`now: Timestamp < Sync`) | `Owner` — matches `eventing-core` `EventClock` |

## Risks & Mitigations

- **IndexedDB auto-commit across Kyo fiber suspension**: Because Kyo `Async` scheduling can cross a
  JS task boundary, suspending a fiber mid-transaction triggers `TransactionInactiveError`.
  Mitigation: `BrowserIdbBackend` chains `IdbTxStep` requests and `SampleClock` synchronously
  inside `IDBRequest.onsuccess` callbacks and settles the Kyo `Async.fromFuture` bridge only on
  `tx.oncomplete` / `tx.onabort` / `tx.onerror`.
- **Cross-engine differences (`fake-indexeddb 6.2.9` vs Chromium)**: Empty `Uint8Array(0)` keys fail
  in `fake-indexeddb` (mitigated via `ArrayBuffer(0)`), and `ConstraintError` messages differ across
  engines (mitigated via in-transaction `by_event_id` probe after `event.preventDefault()`). All
  guards and interpreter parity cases are verified on `fake-indexeddb` in this change and on real
  Chromium in Change 3.
