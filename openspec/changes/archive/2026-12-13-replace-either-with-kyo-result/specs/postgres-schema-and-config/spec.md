# Spec Delta

## MODIFIED Requirements

### Requirement: Validated PostgreSQL configuration primitives
When callers supply PostgreSQL schema names, table prefixes, notification channel names, pool bounds, advisory lock keys, or connection settings, the system SHALL parse each value into an immutable domain type via a smart constructor returning `kyo.Result` and SHALL return a typed parse error on invalid input.

#### Scenario: Unsafe or invalid SQL identifier is rejected
- **WHEN** a caller constructs a `PgSchemaName`, `TablePrefix`, or `PgChannelName` from an empty string, a string exceeding its byte limit (`63` bytes for schema/channel, `45` bytes for prefix), a string starting with a digit, or text containing quotes, spaces, semicolons, non-ASCII text, or ASCII control characters
- **THEN** parsing fails with a typed `PgConfigError` naming the identifier field, input, and violated rule

#### Scenario: Invalid pool, duration, or connection bounds are rejected
- **WHEN** a caller constructs `DurationMillis`, `PoolConfig`, or `PgConnectionConfig` with a non-positive or out-of-range finite duration, negative `minConnections`, non-positive `maxConnections`, `minConnections > maxConnections`, empty/whitespace-padded/control-character host/user/database, or port outside `1..65535`
- **THEN** parsing fails with a typed `PgConfigError` or `PgConnectionConfigError` and prevents construction of an invalid configuration

#### Scenario: Valid PostgreSQL configuration preserves immutability and FNV-1a lock-key parity
- **WHEN** a caller constructs a `PgStoreConfig` from validated primitives and derives `AdvisoryLockKey` values via `forProjection` or `forSchemaBootstrap`
- **THEN** all fields remain private behind immutable accessors, builder methods return new `PgStoreConfig` instances without mutating the original, `PgConnectionConfig.toString` redacts the password, and `AdvisoryLockKey` produces exact 64-bit FNV-1a hashes matching `moonrockz/eventing` `v0.5.0`
