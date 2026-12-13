# Spec Delta

## MODIFIED Requirements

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
