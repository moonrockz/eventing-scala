# indexeddb-schema-and-config Specification

## Purpose

Define the cross-target IndexedDB configuration domain types, lossless 8-byte unsigned big-endian `Int64` keys, strict RFC 8259 JSON and wire record DTOs, pure `IdbTxStep` transaction interpreter (`InMemoryIdbBackend`), and Scala.js `BrowserIdbBackend` open and schema-ownership guards compatible with MoonBit `v0.5.0` schema format 1.

## Requirements

### Requirement: Validated IndexedDB configuration and schema domain types
The system SHALL parse database names (`IndexedDbName`), projection store names (`ObjectStoreName`), schema versions (`IndexedDbSchemaVersion`, `1L..=9_007_199_254_740_991L`), broadcast channel names (`BroadcastChannelName`), durability modes (`IdbDurability`), and `IndexedDbConfig` (with explicit `EventClock`) via smart constructors returning `Result[IndexedDbConfigError, A]`.

#### Scenario: Smart constructors enforce bounds and reject reserved or duplicate store names
- **WHEN** a caller parses `IndexedDbName.parse("")`, `ObjectStoreName.parse("eventing_events")`, `IndexedDbSchemaVersion.parse(0L)`, `IndexedDbSchemaVersion.parse(9_007_199_254_740_992L)`, or `IndexedDbConfig.parse(...)` registering `"account_balances"` twice
- **THEN** parsing returns `Result.Failure` with typed `IndexedDbConfigError` variants (`EmptyName`, `ControlCharacter`, `ReservedStoreName`, `InvalidSchemaVersion`, `DuplicateStoreName`) across JVM, Scala.js, and Scala Native

#### Scenario: Valid configuration defaults durability and carries an explicit Clock
- **WHEN** a caller builds `IndexedDbConfig.parse(database = ..., clock = ...)` without overriding optional fields
- **THEN** `IndexedDbConfig` uses `IndexedDbSchemaVersion.first`, `IdbDurability.Strict`, empty `projectionStores`, `Maybe.empty` `broadcastChannel`, and the supplied `EventClock`

### Requirement: Lossless 64-bit Int64 IndexedDB key encoding
The system SHALL encode non-negative `Long` coordinates (`GlobalPosition` and `StreamVersion`) into fixed 8-byte unsigned big-endian `Chunk[Byte]` keys (`IdbKeys.encodeInt64Key` / `IdbKeys.decodeInt64Key`) so IndexedDB unsigned byte-order comparisons preserve exact 64-bit ordering beyond JS `Number.MAX_SAFE_INTEGER`.

#### Scenario: Encoded 64-bit keys preserve strict monotonic order beyond 2^53 - 1
- **WHEN** `IdbKeys.encodeInt64Key` encodes `1L`, `9_007_199_254_740_992L`, `9_007_199_254_740_993L`, and `Long.MaxValue`
- **THEN** `IdbKeys.compareKeyBytes` orders all four keys identically to `Long` ordering and `IdbKeys.decodeInt64Key` round-trips every value losslessly

#### Scenario: Decoding malformed key byte lengths or negative sign bits fails cleanly
- **WHEN** `IdbKeys.decodeInt64Key` receives a `Chunk[Byte]` whose length is not 8 or whose top bit (`0x80`) is set
- **THEN** decoding returns `Result.Failure(IndexedDbCodecError.InvalidKeyLength(...))` or `Result.Failure(IndexedDbCodecError.NegativeKeyBytes)` without throwing

### Requirement: Externally tagged record wire DTOs and full metadata fidelity
The system SHALL validate persistable `Structure.Value` JSON via strict RFC 8259 rules and canonical round-trip (`IdbJsonCodec`), SHALL encode payloads as externally tagged wire variants (`{"json": ...}` and `{"binary": ...}`) with decimal-string `Long` fields, and SHALL preserve all coordinates, optional `StreamType`, `EventMetadata`, and standalone binary bytes losslessly.

#### Scenario: Event and snapshot records round-trip canonical JSON and Binary payloads with full metadata
- **WHEN** a `StoredEvent[Payload]` or `Snapshot` carrying canonical `Payload.Json` or `Payload.Binary` (with `0x00` and `0xFF` bytes) and `EventMetadata` (`correlationId`, `causationId`, `custom`) is encoded to an `IdbEventRecord` or `IdbSnapshotRecord` DTO and decoded back
- **THEN** every field equals the canonical domain value without precision loss or buffer aliasing, and non-persistable `Structure.Value` variants (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`, `NaN`, `Infinity`, duplicate keys, lone surrogates) or non-RFC-8259 text (`01`, `+1`, `1.`) fail with typed `IndexedDbCodecError`

### Requirement: Schema bootstrap, upgrade-time format guard, and open-error taxonomy
When opening an IndexedDB database on Scala.js (`BrowserIdbBackend.open` / `scoped`), the system SHALL bootstrap internal stores only at `oldVersion == 0`, SHALL validate `schema_format_version == 1` and internal store/index structure on both upgrade and read-only paths before any DDL, SHALL abort late upgrades after `Blocked`, and SHALL report every fault through the 8 typed `IndexedDbOpenError` variants via `Abort[IndexedDbOpenError]`.

#### Scenario: Opening a newer unsupported schema version or drifted schema aborts without modifying stores
- **WHEN** a database records `schema_format_version = 2`, malformed metadata (`NaN`, `0`, `0.5`, string, missing), an empty pre-existing `oldVersion > 0` schema, a lookalike store lacking `eventing_meta`, or drifted keyPath/index definitions on `eventing_events`
- **THEN** opening aborts without creating or modifying any store, leaves the existing database version and sentinel data intact, and fails with `UnsupportedSchemaVersion(found = 2, maxSupported = 1)`, `MissingEventingStores`, or `StorageError`

#### Scenario: All 8 open-error variants have distinct triggers and leave schemas unchanged
- **WHEN** opening encounters (1) missing `indexedDB`, (2) `schema_format_version > 1`, (3) a requested version lower than existing (`VersionError`), (4) an active blocker (`onblocked`, including a late `onupgradeneeded`), (5) an aborted upgrade transaction, (6) an undeclared new projection store without a schema bump, (7) a pre-existing DB missing internal eventing stores, or (8) a storage/drift/malformed-metadata fault
- **THEN** opening fails with (1) `Unavailable`, (2) `UnsupportedSchemaVersion`, (3) `VersionTooLow(requested, existing)` without recreating deleted databases, (4) `Blocked` while aborting any late upgrade and closing any late handle, (5) `UpgradeAborted`, (6) `MissingProjectionStore`, (7) `MissingEventingStores`, or (8) `StorageError`

### Requirement: Four-target core isolation, pure transaction program, and pluggable IdbBackend
The `eventing-indexeddb-core` cross-target module (`modules/indexeddb-core`) SHALL implement a pure synchronous `IdbTxStep[A]` protocol (`Add`, `Put`, sequential `Batch`, validated `IdbKeyRange`, admitted `SampleClock`) interpreted identically by `BrowserIdbBackend` and serialized `InMemoryIdbBackend`, SHALL pass unit and law suites on JVM, Scala.js, and Scala Native, and SHALL keep `modules/core` untouched.

#### Scenario: Pure core and interpreter parity pass across JVM, Scala.js, and Scala Native
- **WHEN** unit, property-law, and transaction-parity suites run on `indexeddbCoreJVM`, `indexeddbCoreJS`, `indexeddbCoreNative`, and `indexeddb` (`fake-indexeddb`)
- **THEN** both interpreters agree on UTF-16 `IdbTxKey` ordering, insert-only `Add` vs `Put` collisions (`DuplicateEventId` vs `StorageError`), sequential mixed cursor/write batches, empty binary keys, validated key ranges, rollback, and serialized read-after-write order with zero warnings and non-zero `[test-counts]`
