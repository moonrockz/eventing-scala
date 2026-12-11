# event-primitives Specification

## Purpose

Defines the immutable domain value types of `eventing-core`: identifiers, versions, positions,
timestamps, payloads, metadata and the event typestate, with smart constructors and typed parse
errors. Ported from `event-primitives` of moonrockz/eventing at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Validated identifier primitives
When raw text is parsed into an identifier primitive (`StreamId`, `StreamType`, `EventId`, `EventType`, `CorrelationId`, `CausationId`, `ProjectionName` or `ContentType`), the system SHALL return the immutable domain value only when the input satisfies the syntax rules of that type, and SHALL return a typed parse error that names the identifier kind, the input and the broken rule otherwise.

#### Scenario: Empty or whitespace-only identifier is rejected
- **WHEN** a caller parses a `StreamId`, `EventId`, `EventType`, `ProjectionName` or `ContentType` from an empty or whitespace-only string
- **THEN** the parse returns a typed parse error for the empty input rule

#### Scenario: Leading or trailing whitespace or control characters are rejected
- **WHEN** a caller gives an identifier parser a string that is not empty or whitespace-only and has leading whitespace, trailing whitespace, or an ASCII control character (U+0000 to U+001F, or U+007F)
- **THEN** the parse returns a typed parse error for the broken character rule, and does not change the value to make it valid

#### Scenario: Whitespace has the same definition as the source
- **WHEN** an identifier that has at least one non-whitespace character starts or ends with U+0085, U+00A0, U+1680, U+2000 to U+200A, U+2028, U+2029, U+202F, U+205F or U+3000, or with U+0009 to U+000D or U+0020
- **THEN** the parse returns the surrounding whitespace error on the JVM, Scala.js and Scala Native

#### Scenario: Overlong identifier is rejected
- **WHEN** a caller parses an identifier whose length is more than 256 UTF-16 code units
- **THEN** the parse returns a typed parse error that gives the maximum length 256 and the actual length

#### Scenario: Rules apply in a fixed order
- **WHEN** an input breaks more than one rule
- **THEN** the error names the first broken rule in this order: empty, surrounding whitespace, control character, length, and (for `ContentType` only) format

#### Scenario: ContentType requires a type and a subtype
- **WHEN** a caller parses a `ContentType` that passes the earlier rules and has no `/`, more than one `/`, an empty part before or after the `/`, or whitespace inside it (for example `text/ plain`)
- **THEN** the parse returns a typed parse error for the format rule, and `application/json` parses

#### Scenario: Valid identifier round-trips to its canonical text
- **WHEN** a caller parses a `StreamId` or `EventType` from a valid non-empty string within the length limit
- **THEN** the parse returns the value, and its text accessor returns the exact accepted string

#### Scenario: Identifiers order as in the source
- **WHEN** two identifiers of the same kind are compared
- **THEN** the shorter text (in UTF-16 code units) comes first, and texts of equal length compare by UTF-16 code units, so `"z"` comes before `"aa"` on the JVM, Scala.js and Scala Native

### Requirement: Monotonic version, position, and limit primitives
When a raw integer is parsed into `StreamVersion`, `GlobalPosition`, `SchemaVersion`, `SnapshotVersion` or `BatchSize`, the system SHALL accept only values of 1 or more, SHALL return a typed parse error for zero or negative values, and SHALL give total constructors for known-valid initial values.

#### Scenario: Zero or negative version is rejected
- **WHEN** a caller parses a `StreamVersion`, `GlobalPosition`, `SchemaVersion`, `SnapshotVersion` or `BatchSize` from `0` or `-1`
- **THEN** the parse returns a typed parse error that names the kind and the non-positive value

#### Scenario: Valid initial and stepped versions preserve strict order
- **WHEN** a caller takes `StreamVersion.first` and advances it with `next`
- **THEN** `first` equals version `1`, `next` gives version `2`, and the ordering puts `1` before `2`

#### Scenario: Stepping past the maximum value is a typed error
- **WHEN** a caller advances a primitive that holds the maximum value of its width (64 bits for `StreamVersion`, `GlobalPosition` and `SnapshotVersion`; 32 bits for `SchemaVersion` and `BatchSize`)
- **THEN** `next` returns a typed overflow error that names the kind, and does not wrap to a negative value

#### Scenario: Timestamp represents a non-negative instant
- **WHEN** a caller parses a `Timestamp` from a negative epoch millisecond value
- **THEN** the parse returns a typed parse error, and `0` and positive epoch millisecond values parse

#### Scenario: Timestamp round-trips and orders by epoch milliseconds
- **WHEN** a caller parses a `Timestamp` from a value of `0` or more and reads it back, or compares two timestamps
- **THEN** the accessor returns the same epoch milliseconds, and the ordering is the ordering of the epoch milliseconds

#### Scenario: Timestamp addition stays in range
- **WHEN** a caller adds milliseconds to a `Timestamp` and the result is more than the 64-bit maximum or less than `0`
- **THEN** the addition returns a typed overflow error or a typed negative error, and otherwise returns the sum

### Requirement: ExpectedVersion algebraic preconditions
The system SHALL represent optimistic concurrency preconditions only as the sum type `ExpectedVersion` with the cases `Any`, `NoStream`, `StreamExists` and `Exact(StreamVersion)`.

#### Scenario: Exact version requires a validated StreamVersion
- **WHEN** a caller makes `ExpectedVersion.Exact(v)`
- **THEN** `v` is a parsed `StreamVersion` (1 or more), so a zero or negative expected version cannot be represented

#### Scenario: Preconditions cover all stream states exhaustively
- **WHEN** the system matches an `ExpectedVersion` against an absent stream or an existing stream at version `N`
- **THEN** `Any` matches each stream state, `NoStream` matches only an absent stream, `StreamExists` matches each version of 1 or more, and `Exact(V)` matches only a stream that exists at version `V`

### Requirement: Typed event payloads
The system SHALL represent a serialized event payload as the sum type `Payload` with the cases `Json` (an immutable `kyo.Structure.Value` from `kyo-schema`) and `Binary` (immutable bytes and a `ContentType`), and SHALL give the `PayloadKind` of each payload.

#### Scenario: Binary payload always carries a validated ContentType
- **WHEN** a caller makes a binary `Payload`
- **THEN** the caller gives a parsed `ContentType`, so a binary payload with no type cannot be represented

#### Scenario: JSON payload preserves structured JSON data
- **WHEN** a caller makes a `Payload.Json(value)` from a `kyo.Structure.Value` (null, boolean, integer, decimal, big number, string, sequence or record) and reads it back
- **THEN** the payload gives the exact structured `Structure.Value`, and `kyo.Json` encodes and decodes it on the JVM, Scala.js and Scala Native

#### Scenario: JSON integers and big numbers keep exact precision
- **WHEN** a caller stores exact integer or arbitrary-precision decimal values in `Payload.Json` using `Structure.Value.Integer` or `Structure.Value.BigNum` (for example `9007199254740992L` and `9007199254740993L`)
- **THEN** the numeric values stay distinct without `Double` precision loss on the JVM, Scala.js and Scala Native

#### Scenario: Payload cannot change after construction
- **WHEN** a caller makes a payload from bytes or nested `kyo.Structure.Value` trees
- **THEN** no operation can change the payload, and two payloads with equal contents are equal

### Requirement: Immutable EventMetadata without alias leakage
The system SHALL store tracing identifiers (`CorrelationId`, `CausationId`) and custom string attributes in an immutable `EventMetadata` value that exposes no mutable collection.

#### Scenario: Updating metadata returns a new value
- **WHEN** a caller adds, updates or removes a custom entry, or sets a tracing identifier, on an `EventMetadata` value
- **THEN** the original value does not change, and the returned value has the change

#### Scenario: Mutating caller-owned collections cannot alter EventMetadata
- **WHEN** a caller makes `EventMetadata` from a map, or reads its entries, and then changes the caller's own collection
- **THEN** the contents of the `EventMetadata` value do not change

#### Scenario: Entries do not depend on insertion order
- **WHEN** two `EventMetadata` values get the same custom entries in different orders
- **THEN** the values are equal, and each gives its entries in key order, with the identifier order of the source (shorter key first, then UTF-16 code units)

### Requirement: ProposedEvent and StoredEvent typestate separation
The system SHALL keep unrecorded events (`ProposedEvent`) and persisted events (`StoredEvent[E]`) as separate immutable types, so that the store coordinates (`StreamId`, optional `StreamType`, `StreamVersion`, `GlobalPosition` and recorded `Timestamp`) exist only on `StoredEvent[E]`.

#### Scenario: ProposedEvent carries only caller-authored fields
- **WHEN** a caller makes a `ProposedEvent`
- **THEN** it holds `EventId`, `EventType`, `SchemaVersion` (the first version when the caller gives none), `Payload` and `EventMetadata`, and has no `StreamVersion` or `GlobalPosition` field

#### Scenario: StoredEvent carries complete persistence coordinates
- **WHEN** an event store records or loads an event as `StoredEvent[E]`
- **THEN** the value gives the parsed `EventId`, `StreamId`, optional `StreamType`, `StreamVersion`, `GlobalPosition`, `EventType`, `SchemaVersion`, recorded `Timestamp`, `EventMetadata` and event data `E`, with no `StreamType`, the first `SchemaVersion` and empty metadata when the store gives none

#### Scenario: Mapping StoredEvent data keeps the coordinates
- **WHEN** a caller maps the data of a `StoredEvent[E]` with a function
- **THEN** each other field stays the same, mapping with the identity function gives an equal value, and mapping with `f` then `g` equals mapping with `f` and then `g` composed

### Requirement: Explicit Clock and IdGenerator dependencies
The core SHALL NOT read system time, random state or any other ambient source. Each core operation that needs a current timestamp or a new `EventId` SHALL take a `Timestamp` or an `EventId` value from its caller.

#### Scenario: Deterministic execution with caller-supplied time and identifiers
- **WHEN** two executions of a core operation get the same `Timestamp` and `EventId` values and the same other inputs
- **THEN** both executions give equal results on the JVM, Scala.js and Scala Native
