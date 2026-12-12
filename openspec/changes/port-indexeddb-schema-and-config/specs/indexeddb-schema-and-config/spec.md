## ADDED Requirements

### Requirement: Validated IndexedDB configuration and schema domain types
The system SHALL parse database names (`IndexedDbName`), projection object store names (`ObjectStoreName`), schema versions (`IndexedDbSchemaVersion`, `1L..=9_007_199_254_740_991L`), broadcast channel names (`BroadcastChannelName`), durability modes (`IdbDurability`), and `IndexedDbConfig` (with explicit `EventClock`) via smart constructors returning `Either[IndexedDbConfigError, A]`.

#### Scenario: Smart constructors enforce bounds and reject reserved or duplicate store names
- **WHEN** a caller parses `IndexedDbName.parse("")`, `ObjectStoreName.parse("eventing_events")`, `IndexedDbSchemaVersion.parse(0L)`, `IndexedDbSchemaVersion.parse(9_007_199_254_740_992L)`, or `IndexedDbConfig.parse(...)` registering `"account_balances"` twice
- **THEN** parsing returns `Left` with typed `IndexedDbConfigError` variants (`EmptyName`, `ControlCharacter`, `ReservedStoreName`, `InvalidSchemaVersion`, `DuplicateStoreName`) across JVM, Scala.js, and Scala Native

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
- **THEN** decoding returns `Left(IndexedDbCodecError.InvalidKeyLength(...))` or `Left(IndexedDbCodecError.NegativeKeyBytes)` without throwing

### Requirement: Externally tagged record wire DTOs and full metadata fidelity
The system SHALL encode persisted event, snapshot, and projection payloads using externally tagged wire variants (`{"json": ...}` and `{"binary": ...}`) and decimal-string `Long` fields, preserving `StreamVersion`, `GlobalPosition`, `SchemaVersion`, `Timestamp`, optional `StreamType`, `EventMetadata` (including `custom`), and exact binary bytes losslessly.

#### Scenario: Event and snapshot records round-trip JSON and Binary payloads with full metadata
- **WHEN** a `StoredEvent[Payload]` or `Snapshot` carrying `Payload.Json` or `Payload.Binary` (with `0x00` and `0xFF` bytes) and `EventMetadata` (`correlationId`, `causationId`, `custom`) is encoded to an `IdbEventRecord` or `IdbSnapshotRecord` DTO and decoded back
- **THEN** every field equals the original domain value without precision loss or mutation

### Requirement: Schema bootstrap, upgrade-time format guard, and open-error taxonomy
When opening an IndexedDB database on Scala.js (`BrowserIdbBackend.open`), the system SHALL verify `schema_format_version <= 1` inside `onupgradeneeded` before creating or modifying stores, SHALL reject foreign databases lacking internal eventing stores, SHALL verify all internal and declared projection stores exist on open, and SHALL report open faults with typed `IndexedDbOpenError` variants via `Abort[IndexedDbOpenError]`.

#### Scenario: Opening a newer unsupported internal schema version aborts without modifying stores
- **WHEN** a database records `schema_format_version = 2` and a caller opens it with a higher `IndexedDbSchemaVersion`
- **THEN** the upgrade transaction aborts without creating or altering any store and opening fails with `IndexedDbOpenError.UnsupportedSchemaVersion(found = 2, maxSupported = 1)`

#### Scenario: Open-time schema drift and browser lifecycle errors map to typed variants
- **WHEN** opening fails due to missing `indexedDB`, a lower requested version (`VersionError`), a blocked upgrade (`onblocked`), an undeclared new projection store without a schema version bump, or a non-eventing database lacking eventing stores
- **THEN** opening fails with `Unavailable`, `VersionTooLow`, `Blocked`, `MissingProjectionStore`, `MissingEventingStores`, `UpgradeAborted`, or `StorageError` respectively without leaking raw JS exceptions

### Requirement: Four-target core isolation, pure transaction program, and pluggable IdbBackend
The `eventing-indexeddb-core` cross-target module (`modules/indexeddb-core`) SHALL implement the IndexedDB transaction wire protocol as a pure synchronous `IdbTxStep[A]` state machine interpreted by an open `IdbBackend` port and deterministic `InMemoryIdbBackend`, SHALL pass unit, property-law, and in-memory tests on JVM, Scala.js, and Scala Native, and SHALL keep `modules/core` (`eventing-core`) untouched with zero new dependencies.

#### Scenario: Pure core and in-memory backend pass on JVM, Scala.js, and Scala Native
- **WHEN** `mise run test` runs on `jvm`, `js`, and `native`
- **THEN** `indexeddbCoreJVM`, `indexeddbCoreJS`, and `indexeddbCoreNative` compile and pass all unit and property-law tests with zero warnings and non-zero `[test-counts]`
