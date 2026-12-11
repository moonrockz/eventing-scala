# jsonl-format-and-config Specification

## Purpose

Defines the pure three-target JSONL wire format (with externally tagged JSON unions, lossless 64-bit
integer numbers, and multi-event batch framing), cross-platform safe filename encoding, torn-tail
vs. mid-file corruption classification, validated JSONL store configuration types, and the open
filesystem port with an in-memory test backend. Ported from `jsonl-format-and-config` of
`moonrockz/eventing` at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Validated JSONL store configuration
When a caller constructs a JSONL store configuration, the system SHALL require a validated storage root directory path (`JsonlRootDir`), an explicit `EventClock`, and an explicit storage layout (`JsonlLayout.SingleLog` or `JsonlLayout.PerStream`), and SHALL bound `LockTimeout` and `StaleLockTtl` values through smart constructors that return typed `JsonlConfigError` values on invalid input.

#### Scenario: Empty or malformed root directory path is rejected
- **WHEN** a caller constructs a `JsonlRootDir` from an empty string, a string with leading or trailing whitespace, or a string containing an ASCII control character
- **THEN** construction fails with a typed `JsonlConfigError` naming the violated path rule

#### Scenario: Out-of-range lock timeout or stale lock TTL is rejected
- **WHEN** a caller constructs a `LockTimeout` below `0` milliseconds or above `3_600_000` milliseconds, or constructs a `StaleLockTtl` below `1_000` milliseconds or above `3_600_000` milliseconds
- **THEN** construction fails with a typed `JsonlConfigError` naming the invalid duration value

#### Scenario: Explicit layout selection is required
- **WHEN** a caller builds a `JsonlConfig` for a storage root directory
- **THEN** the caller must explicitly select either `JsonlLayout.SingleLog` or `JsonlLayout.PerStream`, with no silent layout fallback

### Requirement: Externally tagged JSONL event and snapshot wire format
The JSONL format layer SHALL encode and decode event lines, snapshots, checkpoints, and manifests across JVM, Scala.js, and Scala Native using `kyo-schema-json`, strict RFC 8259 syntax validation, externally tagged `Payload` unions, single-line UTF-8 `\n` framing, and lossless 64-bit integer numbers.

#### Scenario: JSON and binary payloads round-trip losslessly as externally tagged unions
- **WHEN** an event or snapshot carrying persistable RFC 8259 `Payload.Json` (including strings containing `U+0000`, newlines, or valid Unicode) or `Payload.Binary` (with arbitrary bytes and a validated `ContentType`) is encoded to JSONL and decoded back
- **THEN** the encoded JSON uses `"payload":{"json":...}` or `"payload":{"binary":{"content_type":...,"data_base64":...}}`, contains no unescaped newline characters, and decodes to a semantically identical domain value

#### Scenario: Non-persistable JSON payloads and non-RFC-8259 spellings are rejected
- **WHEN** the encoder receives non-JSON `Structure.Value` leaves (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`), non-finite `Decimal`, or lone UTF-16 surrogates, or the decoder receives malformed JSON syntax (`01`, `1.`, `"\q"`, raw NUL/LF in strings, or duplicate envelope/union keys)
- **THEN** encoding or decoding fails with a typed `JsonlFormatError` identically across JVM, Scala.js, and Scala Native

#### Scenario: Ambiguous or empty externally tagged payload union is rejected
- **WHEN** the decoder receives a record whose `payload` object is empty, carries an unknown variant key, or contains both `"json"` and `"binary"` keys
- **THEN** decoding fails with a typed `JsonlFormatError.InvalidPayloadUnion` rather than accepting an invalid union

#### Scenario: Full 64-bit integer coordinates round-trip without precision loss
- **WHEN** an event record carries `GlobalPosition`, `StreamVersion`, or `Timestamp` values above `2^53 - 1` up to `Long.MaxValue`
- **THEN** encoding emits exact JSON integer tokens and decoding restores the exact `Long` values with zero floating-point rounding loss

#### Scenario: Optional empty metadata and single-event batch fields are omitted
- **WHEN** an event with empty `EventMetadata`, `streamType = Maybe.Absent`, and batch size `1` is encoded
- **THEN** the emitted JSON line omits `metadata`, `stream_type`, and `batch` fields, and decodes back with empty metadata and `Maybe.Absent` stream type

### Requirement: Multi-event batch framing and torn-tail classification
When a batch contains more than one event, the encoder SHALL verify same-stream membership and attach `"batch":{"index":<i>,"size":<n>}` to each line, and the scanner SHALL classify raw bytes as `Complete`, recoverable `TornTail`, fatal `MidFileCorruption`, or fatal `OffsetOverflow`.

#### Scenario: Incomplete trailing line at EOF is classified as TornTail
- **WHEN** a log file contains valid `\n`-terminated event lines followed by an unterminated trailing line, invalid UTF-8 at EOF, malformed JSON syntax at EOF, or a trailing empty line
- **THEN** the scanner classifies the file as `LogScanOutcome.TornTail` reporting the exact byte offset immediately after the last committed batch

#### Scenario: Incomplete multi-event batch at EOF is classified as TornTail
- **WHEN** a log file ends after writing `batch: {"index": 0, "size": 2}` without the matching `batch: {"index": 1, "size": 2}` record at EOF
- **THEN** the scanner classifies the trailing incomplete batch as `LogScanOutcome.TornTail` with `validPrefixBytes` pointing before `index: 0` so partial batches are never exposed as committed

#### Scenario: Complete LF-terminated unsupported-version or semantic-error line at EOF is fatal
- **WHEN** a log file ends with a complete `\n`-terminated JSON record carrying an unsupported record version (`v > 1`), duplicate envelope/union keys, invalid domain fields, or a broken batch sequence
- **THEN** the scanner classifies the file as `LogScanOutcome.MidFileCorruption` rather than `TornTail` so recovery never truncates future-version or corrupt complete records

#### Scenario: Corrupt line followed by subsequent lines is classified as MidFileCorruption
- **WHEN** a log file contains a malformed line or invalid record followed by additional bytes or valid lines
- **THEN** the scanner classifies the file as `LogScanOutcome.MidFileCorruption` rather than `TornTail` so committed history is never silently dropped

#### Scenario: Byte-offset overflow is classified as fatal OffsetOverflow
- **WHEN** scanning raw log bytes at a `baseOffset` whose line or next offset would exceed `Long.MaxValue`
- **THEN** the scanner returns `LogScanOutcome.OffsetOverflow` without wrapping offsets or authorizing repair

### Requirement: Cross-platform collision-free filename stem encoding
The JSONL format layer SHALL map any scalar-valid `StreamId` or `ProjectionName` deterministically into an ASCII cross-platform collision-resistant filename stem (`SafeFileStem`) in `<slug>--<16-hex-hash>` form that avoids path separators, illegal characters, Windows reserved names, and case-insensitive collisions.

#### Scenario: Unsafe characters and Windows reserved names produce valid stems
- **WHEN** `SafeFileStem` encodes scalar-valid identifiers such as `"session/Agent:42"`, `"../CON"`, `"A_B"`, `"a*b?c<d>e|f"`, or a 256-character Unicode string
- **THEN** every produced stem contains only lowercase ASCII letters, digits, hyphens, and underscores, caps the slug to 48 characters before trimming trailing hyphens, is at most 66 ASCII characters long, and never matches a bare Windows reserved device name

#### Scenario: Lone UTF-16 surrogates are rejected before stem derivation
- **WHEN** `SafeFileStem` receives an identifier containing a standalone UTF-16 surrogate (`U+D800..U+DFFF`)
- **THEN** derivation fails with a typed `JsonlFormatError.InvalidField` rather than collapsing distinct surrogate strings to identical replacement-character hashes

#### Scenario: Case-only identifier differences never collide on case-insensitive filesystems
- **WHEN** `SafeFileStem` encodes `"Session-A"` and `"session-a"`
- **THEN** the two stems produce distinct 16-hex hash suffixes so their files never collide on macOS APFS or Windows NTFS

### Requirement: Three-target open filesystem port and in-memory test backend
The `eventing-jsonl` module SHALL compile and test on JVM, Scala.js, and Scala Native with direct dependencies limited to `eventing-core`, `kyo-schema-json`, and `kyo-system`, SHALL define an open `JsonlFileSystem` trait (including `fileStat`), and SHALL provide a deterministic `InMemoryFileSystem` supporting fault injection.

#### Scenario: Format, config, scanner, and in-memory filesystem build and pass tests on all three targets
- **WHEN** the workspace checks and tests `eventing-jsonl` across JVM, Scala.js, and Scala Native
- **THEN** every target compiles with zero warnings, excludes `org.openjdk.jmh` on all three target classpaths, and executes non-zero tests
