# Proposal: Port `indexeddb-schema-and-config` to `eventing-indexeddb-core` and `eventing-indexeddb`

## Why

Wave E of the `moonrockz/eventing` (`v0.5.0`, commit `1b9a565a75929469951b1a0e41ad7e5273023b37`) port
brings durable browser IndexedDB Event Sourcing to `eventing-scala` (Owner decision, 2026-12-11).
Before implementing the IndexedDB `EventStore`, `CheckpointStore`, `SnapshotStore`, inline
projections, or `BroadcastChannel` sync, the repository needs the pure cross-target IndexedDB core
module (`modules/indexeddb-core`) and the Scala.js Web Platform open/guard contract: validated
configuration and schema domain types, lossless 8-byte unsigned big-endian `Int64` keys, externally
tagged wire record DTOs, open-time schema/format guards and typed error taxonomy, pure synchronous
`IdbTxStep[A]` transaction programs, the pluggable `IdbBackend` port, and the deterministic
`InMemoryIdbBackend`.

## What Changes

- Add cross-target module `modules/indexeddb-core` (`indexeddbCore`, artifact
  `eventing-indexeddb-core`, package `moonrockz.eventing.indexeddb.core`) building and testing on
  JVM, Scala.js, and Scala Native (aggregated in `root` and added to `test:jvm`, `test:js`, and
  `test:native` in `.config/mise/config.toml`).
- Port all 5 source requirements of `indexeddb-schema-and-config` from `moonrockz/eventing`
  `v0.5.0` (`1b9a565a`):
  1. Validated IndexedDB configuration and schema domain types (`IndexedDbName`, `ObjectStoreName`,
     `IndexedDbSchemaVersion`, `BroadcastChannelName`, `IdbDurability`, `ProjectionStoreSpec`,
     `IndexedDbConfig`, `IndexedDbConfigError`, `IndexedDbCloseReason`, `IndexedDbOpenError`).
  2. Lossless 8-byte unsigned big-endian `Int64` IndexedDB key encoding (`IdbKeys.encodeInt64Key`,
     `decodeInt64Key`, `minInt64Key`, `maxInt64Key`, `compareKeyBytes`, `globalPositionKey`,
     `streamVersionKey`, `IndexedDbCodecError`).
  3. Externally tagged record wire DTOs (`IdbPayloadDto`, `IdbMetadataDto`, `IdbEventRecord`,
     `IdbCheckpointRecord`, `IdbSnapshotRecord`, `IdbProjectionValue`, `IdbProjectionKey`,
     `IdbProjectionSnapshot`, `IdbProjectionOp`, `IdbRecord`, `CommitNotification`).
  4. Schema bootstrap, upgrade-time format guard (`schema_format_version <= 1`), read-only drift
     checks, and typed `IndexedDbOpenError` taxonomy (with Scala.js `IdbEnvironment` and
     `BrowserIdbBackend.open` scaffolded in `modules/indexeddb`).
  5. Three-target pure core isolation, pure synchronous `IdbTxStep[A]` transaction program,
     pluggable `IdbBackend` port, and deterministic `InMemoryIdbBackend` with atomic rollback.
- Add `modules/indexeddb` (`indexeddb`, artifact `eventing-indexeddb`, Scala.js only per
  `CODING_STANDARDS.md` §4, aggregated in `root` and added to `test:js`) with pinned
  `"fake-indexeddb": "6.2.9"` in `package.json` for open-guard and Web Platform verification.
- Keep `modules/core` (`eventing-core`) completely untouched with zero new dependencies.

## Capabilities

### New Capabilities

- `indexeddb-schema-and-config`: Validated IndexedDB configuration and schema domain types,
  lossless 64-bit `Long` IndexedDB key encoding, externally tagged record wire DTOs, open-time
  schema/format guards and error taxonomy, pure synchronous `IdbTxStep[A]` transaction program,
  pluggable `IdbBackend` port, and deterministic `InMemoryIdbBackend`.

### Modified Capabilities

None.

## Out of Scope

- `IndexedDbEngine`, `IndexedDbEventStore`, `IndexedDbCheckpointStore`, `IndexedDbSnapshotStore`,
  and shared `EventStore` conformance (owned by `port-indexeddb-event-store`).
- Sequential inline projection execution during `append`, `BroadcastChannel` pub/sub notifications,
  and real Chromium Playwright E2E verification (owned by
  `port-indexeddb-inline-projections-and-sync`).
- Any changes to `modules/core` (`eventing-core`).

## Impact

- New sbt projects: `indexeddbCore` (`modules/indexeddb-core`, JVM/JS/Native) and `indexeddb`
  (`modules/indexeddb`, JS-only) in `build.sbt`.
- New devDependency `"fake-indexeddb": "6.2.9"` in `package.json` / `package-lock.json`.
- `.config/mise/config.toml` updated to include `indexeddbCore{JVM,JS,Native}` and `indexeddb` in
  `test:jvm`, `test:js`, and `test:native`.
- `PORTING.md` updated to track `indexeddb-schema-and-config`.
