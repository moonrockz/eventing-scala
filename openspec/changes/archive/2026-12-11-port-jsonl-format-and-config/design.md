# Design

## Context

`port-jsonl-format-and-config` ports `moonrockz/eventing` `openspec/specs/jsonl-format-and-config`
at pinned commit `1b9a565a75929469951b1a0e41ad7e5273023b37` (`v0.5.0`) into `modules/jsonl`
(`eventing-jsonl`, package `moonrockz.eventing.jsonl`). Per the 2026-12-11 Owner decisions,
`eventing-jsonl` targets all three Scala platforms (JVM, Scala.js on Node.js, and Scala Native)
and uses pinned Kyo modules (`kyo-schema-json` and `kyo-system`) rather than reimplementing JSON
parsing or filesystem bindings.

## Goals / Non-Goals

**Goals:**

- Keep configuration parsing, `SafeFileStem` derivation, JSONL encoding/decoding, UTF-8/Base64
  validation, and raw log scanning 100% pure (no Kyo effects, no `var`, no `while`, no `throw`,
  total functions with `@tailrec` loops).
- Preserve semantic wire compatibility with `moonrockz/eventing` JSONL v1 event lines,
  manifests, checkpoints, snapshots, and FNV-1a-64 `SafeFileStem` digests so files written by
  MoonBit and Scala implementations are mutually readable.
- Validate the persistable RFC 8259 `Payload.Json` subset, scalar-valid UTF-16 text (no lone
  surrogates), and strict RFC 8259 JSON syntax before encoding or decoding so JVM, Scala.js,
  and Scala Native behave identically on every edge case.
- Model `JsonlFileSystem` as a Kyo-effectful port (`A < (Async & Abort[JsonlFsError])`) with
  `fileStat` metadata and generic `withLock[A]` / `withInProcessGate[A]` so callers return values
  directly without mutable accumulator cells.
- Implement `InMemoryFileSystem` with Kyo `AtomicRef` and `Meter.initMutexUnscoped` for fiber-safe,
  deterministic fault injection across all three targets.

**Non-Goals:**

- Implementing `JsonlStore` / `JsonlEventStore` / `JsonlCheckpointStore` / `JsonlSnapshotStore`
  (done in `port-jsonl-event-store`).
- Implementing `OsFileSystem` (done in `port-jsonl-runtime-and-recovery`).

## Domain Types (ADTs) and Workflow Signatures

All public types live in package `moonrockz.eventing.jsonl` under
`modules/jsonl/src/main/scala/moonrockz/eventing/jsonl/`.

### Configuration (`JsonlConfig.scala`)

```scala
val currentFormatVersion: Int = 1

enum JsonlConfigError:
  case EmptyRootDir
  case InvalidRootDirWhitespace(input: String)
  case InvalidRootDirControlChar(input: String)
  case NegativeLockTimeout(millis: Int)
  case LockTimeoutTooLarge(millis: Int, maxMillis: Int)
  case StaleLockTtlTooSmall(millis: Int, minMillis: Int)
  case StaleLockTtlTooLarge(millis: Int, maxMillis: Int)

enum JsonlOpenError:
  case LayoutMismatch(expected: JsonlLayout, found: JsonlLayout)
  case UnsupportedFormatVersion(found: Int, maxSupported: Int)
  case CorruptManifest(reason: String)
  case CorruptLog(path: FsPath, reason: String)
  case LockTimeoutExceeded(lockPath: FsPath, timeout: LockTimeout)
  case IoError(reason: String)

opaque type JsonlRootDir = String
object JsonlRootDir:
  def parse(raw: String): Either[JsonlConfigError, JsonlRootDir]
  extension (dir: JsonlRootDir) def value: String

enum JsonlLayout:
  case SingleLog
  case PerStream
object JsonlLayout:
  def parse(raw: String): Maybe[JsonlLayout]
  extension (layout: JsonlLayout) def asString: String // "single_log" | "per_stream"

enum SyncPolicy:
  case Data, Full, NoSync

enum RecoveryPolicy:
  case RepairTornTail, Strict

opaque type LockTimeout = Int
object LockTimeout:
  val maxMillis: Int = 3_600_000
  val default: LockTimeout = 5_000
  def parse(millis: Int): Either[JsonlConfigError, LockTimeout]
  extension (t: LockTimeout) def millis: Int

opaque type StaleLockTtl = Int
object StaleLockTtl:
  val minMillis: Int = 1_000
  val maxMillis: Int = 3_600_000
  val default: StaleLockTtl = 30_000
  def parse(millis: Int): Either[JsonlConfigError, StaleLockTtl]
  extension (t: StaleLockTtl) def millis: Int

final case class JsonlConfig private (
  rootDir: JsonlRootDir,
  clock: EventClock,
  layout: JsonlLayout,
  syncPolicy: SyncPolicy,
  recoveryPolicy: RecoveryPolicy,
  lockTimeout: LockTimeout,
  staleLockTtl: StaleLockTtl
):
  def withSyncPolicy(policy: SyncPolicy): JsonlConfig
  def withRecoveryPolicy(policy: RecoveryPolicy): JsonlConfig
  def withLockTimeout(timeout: LockTimeout): JsonlConfig
  def withStaleLockTtl(ttl: StaleLockTtl): JsonlConfig

object JsonlConfig:
  def directory(rootDir: JsonlRootDir, clock: EventClock, layout: JsonlLayout): JsonlConfig
```

`JsonlRootDir.parse` preserves MoonBit's exact validation rule order:
1. Empty string -> `EmptyRootDir`
2. ASCII control character (`< 0x20` or `0x7F`) -> `InvalidRootDirControlChar`
3. Leading or trailing whitespace (full source whitespace set: U+0009..U+000D, U+0020, U+0085,
   U+00A0, U+1680, U+2000..U+200A, U+2028, U+2029, U+202F, U+205F, U+3000) ->
   `InvalidRootDirWhitespace`

### Safe Filename Stem (`SafeFileStem.scala`)

```scala
opaque type SafeFileStem = String
object SafeFileStem:
  def forStream(streamId: StreamId): Either[JsonlFormatError, SafeFileStem]
  def forProjection(projection: ProjectionName): Either[JsonlFormatError, SafeFileStem]
  extension (stem: SafeFileStem) def value: String
```

Derived identically to `safe_stem.mbt` for all scalar-valid identifiers (P1.4, P3.2):
- First validate that the UTF-16 string contains zero standalone surrogates (`0xD800..0xDFFF`
  unpaired); lone surrogates fail with `Left(JsonlFormatError.InvalidField(...))` instead of
  colliding through `U+FFFD` UTF-8 replacement bytes.
- Build the lowercase ASCII slug preserving `[a-z0-9_]` (converting uppercase `A-Z` to `a-z`,
  preserving `_`), collapsing runs of other characters into a single `-` (ignoring leading `-`),
  **capping the slug to 48 characters BEFORE trimming any trailing `-`** (so 47 `a` chars followed
  by `.b` yields exactly 47 `a` chars), and falling back to `"id"` if empty.
- Compute the 64-bit FNV-1a digest over the identifier's UTF-8 bytes (`offset = 0xcbf29ce484222325L`,
  `prime = 0x100000001b3L`) formatted as 16 zero-padded lowercase hex digits.
- Combine as `<slug>--<16hex>` (length `<= 66`, never matching a bare Windows reserved device name).
- Because a 64-bit suffix is **collision-resistant** rather than mathematically injective across
  arbitrary Unicode identifiers, `JsonlStore` additionally verifies full decoded `StreamId` /
  `ProjectionName` identity before reading, appending to, or replacing an occupied file.

### Wire Codec (`JsonlCodec.scala`)

```scala
val currentRecordVersion: Int = 1

enum JsonlFormatError:
  case InvalidUtf8(reason: String)
  case InvalidJson(reason: String)
  case ExpectedObject(context: String)
  case MissingField(field: String)
  case InvalidField(field: String, reason: String)
  case UnsupportedRecordVersion(found: Int, maxSupported: Int)
  case InvalidPayloadUnion(reason: String)
  case InvalidBatchFraming(reason: String)

final case class BatchPosition private (index: Int, size: Int)
object BatchPosition:
  def parse(index: Int, size: Int): Either[JsonlFormatError, BatchPosition] // size >= 2, 0 <= index < size

final case class DecodedEventLine private (
  event: StoredEvent[Payload],
  batch: Maybe[BatchPosition]
)

final case class StoreManifest private (formatVersion: Int, layout: JsonlLayout)
object StoreManifest:
  def parse(layout: JsonlLayout, formatVersion: Int = currentFormatVersion): Either[JsonlFormatError, StoreManifest]

final case class CheckpointRecord(
  projectionName: ProjectionName,
  globalPosition: GlobalPosition,
  updatedAt: Timestamp
)

object JsonlCodec:
  val maxJsonDepth: Int = 512
  val maxJsonCollectionEntries: Int = 1_000_000
  def validatePersistableJson(value: Structure.Value): Either[JsonlFormatError, Unit]
  def encodeEventLine(
    event: StoredEvent[Payload],
    batch: Maybe[BatchPosition] = Maybe.empty
  ): Either[JsonlFormatError, String]
  def encodeEventBatch(
    events: Chunk[StoredEvent[Payload]]
  ): Either[JsonlFormatError, Chunk[Byte]]
  def decodeEventLine(line: String): Either[JsonlFormatError, DecodedEventLine]
  def encodeManifest(manifest: StoreManifest): String
  def decodeManifest(text: String): Either[JsonlFormatError, StoreManifest]
  def encodeCheckpoint(record: CheckpointRecord): Either[JsonlFormatError, String]
  def decodeCheckpoint(text: String): Either[JsonlFormatError, CheckpointRecord]
  def encodeSnapshot(snapshot: Snapshot): Either[JsonlFormatError, String]
  def decodeSnapshot(text: String): Either[JsonlFormatError, Snapshot]
  def decodeUtf8Strict(bytes: Chunk[Byte]): Either[JsonlFormatError, String]
```

`encodeEventBatch` validates that `events` share a single `StreamId` (returning
`Left(JsonlFormatError.InvalidBatchFraming(...))` on mixed streams), validates every event's
persistable payload and scalar-valid text before producing bytes, and returns `Right(Chunk.empty)`
for an empty chunk. `decodeManifest` checks `format_version` BEFORE parsing version-specific
`layout` values (so future manifest versions carrying an unknown layout token return
`UnsupportedRecordVersion` / `UnsupportedFormatVersion` cleanly).

### Pure Log Scanner (`LogScanner.scala`)

```scala
final case class ScannedEventRecord private[jsonl] (
  event: StoredEvent[Payload],
  byteOffset: ByteOffset,
  byteLength: ByteLength
)

enum LogScanOutcome:
  case Complete(records: Chunk[ScannedEventRecord], nextOffset: ByteOffset)
  case TornTail(records: Chunk[ScannedEventRecord], validPrefixBytes: ByteOffset, reason: String)
  case MidFileCorruption(lineNumber: Int, byteOffset: ByteOffset, reason: String)
  case OffsetOverflow(lineNumber: Int, reason: String)

object LogScanner:
  def scanLogBytes(bytes: Chunk[Byte], baseOffset: ByteOffset = ByteOffset.zero): LogScanOutcome
```

Scanner classification rules (P1.1, P2.4):
- Before creating any `ByteOffset` or `validPrefixBytes`, checked 64-bit arithmetic verifies
  `baseOffset.value <= Long.MaxValue - delta`. Any overflow returns `LogScanOutcome.OffsetOverflow`
  (fatal; never wraps negative and never authorizes repair).
- `LogScanOutcome.TornTail` applies **only** at EOF for:
  1. an unterminated final line (no trailing `\n`),
  2. an `\n`-terminated final line at EOF that is empty, fails `InvalidUtf8`, or fails strict JSON
     syntax (`InvalidJson`), or
  3. an incomplete trailing multi-event batch (`batch.index < batch.size - 1` at EOF).
- A complete `\n`-terminated syntactically valid JSON line at EOF that fails
  `UnsupportedRecordVersion` (`v != 1`), duplicate envelope/union keys, invalid/missing domain
  fields, or batch-order/stream-mismatch integrity is classified as **`MidFileCorruption`** (NEVER
  `TornTail`) so `RepairTornTail` can never truncate future-version data or corrupt complete
  records.
- Any error on a non-final line (followed by even a single byte) is always `MidFileCorruption`.

### Open Filesystem Port and In-Memory Backend (`JsonlFileSystem.scala`, `InMemoryFileSystem.scala`)

```scala
opaque type FsPath = String
object FsPath:
  def parse(raw: String): Either[JsonlFsError, FsPath]
  def fromRootDir(root: JsonlRootDir): FsPath
  extension (path: FsPath)
    def value: String
    def join(segment: String): Either[JsonlFsError, FsPath]

final case class FileStat(
  size: ByteOffset,
  identity: Maybe[String],
  lastModifiedMs: Maybe[Long]
)

opaque type ByteOffset = Long
object ByteOffset:
  val zero: ByteOffset = 0L
  def parse(value: Long): Either[JsonlFsError, ByteOffset]
  extension (offset: ByteOffset)
    def value: Long
    def advance(delta: ByteLength): Either[JsonlFsError, ByteOffset]
    def advanceLong(delta: Long): Either[JsonlFsError, ByteOffset]

opaque type ByteLength = Int
object ByteLength:
  def parse(value: Int): Either[JsonlFsError, ByteLength]
  extension (length: ByteLength) def value: Int

enum LockMode:
  case Shared, Exclusive

enum JsonlFsError:
  case NotFound(path: FsPath)
  case InvalidPath(raw: String, reason: String)
  case InvalidOffset(value: Long)
  case InvalidLength(value: Int)
  case LockTimeoutExceeded(lockPath: FsPath, timeout: LockTimeout)
  case IoFailure(operation: String, path: FsPath, reason: String)

trait JsonlFileSystem:
  def mkdirAll(dir: FsPath): Unit < (Async & Abort[JsonlFsError])
  def fileStat(path: FsPath): Maybe[FileStat] < (Async & Abort[JsonlFsError])
  def fileSize(path: FsPath): Maybe[ByteOffset] < (Async & Abort[JsonlFsError])
  def readRange(
    path: FsPath,
    offset: ByteOffset,
    length: Maybe[ByteLength]
  ): Chunk[Byte] < (Async & Abort[JsonlFsError])
  def appendBytes(path: FsPath, data: Chunk[Byte], sync: SyncPolicy): Unit < (Async & Abort[JsonlFsError])
  def repairPrefix(path: FsPath, validLength: ByteOffset, sync: SyncPolicy): Unit < (Async & Abort[JsonlFsError])
  def writeAtomic(path: FsPath, data: Chunk[Byte], sync: SyncPolicy): Unit < (Async & Abort[JsonlFsError])
  def listFiles(dir: FsPath): Chunk[String] < (Async & Abort[JsonlFsError])
  def withLock[A](
    lockPath: FsPath,
    mode: LockMode,
    timeout: LockTimeout,
    staleTtl: StaleLockTtl
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError])
  def withInProcessGate[A](
    body: => A < (Async & Abort[JsonlFsError])
  ): A < (Async & Abort[JsonlFsError])
```

`FsPath` and `JsonlFileSystem` contract rules (P2.3, P2.6):
- `FsPath.parse(raw)` applies the same precedence as `JsonlRootDir.parse` (empty -> ASCII control
  char -> leading/trailing whitespace in the full source whitespace set), normalizes `\` to `/`,
  and trims trailing redundant `/` (keeping `"/"` intact).
- `FsPath.join(segment)` guarantees lexical child containment: rejects empty segments, ASCII
  control characters, leading or trailing whitespace, path separators (`/` or `\`), `.` and `..`
  dot segments, and drive-letter (`C:...`) or UNC (`\\...`) forms with `JsonlFsError.InvalidPath`.
  OS symlink containment is owned by `OsFileSystem` (documented in `port-jsonl-runtime-and-recovery`).
- `mkdirAll(dir)` creates `dir` and all missing parent directories idempotently.
- `fileStat(path)` returns `Maybe.Absent` if absent, or `Maybe.Present(FileStat(size, identity, lastModifiedMs))`;
  `fileSize(path)` returns `fileStat(path).map(_.map(_.size))`.
- `readRange(path, offset, length)` aborts with `NotFound` if `path` does not exist, returns
  `Chunk.empty` when `offset == fileSize`, aborts with `IoFailure` when `offset > fileSize`, and
  aborts with `IoFailure` when `length` is `Maybe.Absent` and the remaining byte count exceeds
  `Int.MaxValue` (cannot fit in a single `Chunk[Byte]`).
- `repairPrefix(path, validLength, sync)` aborts with `NotFound` on missing `path` and `IoFailure`
  when `validLength > fileSize`.
- `listFiles(dir)` returns lexicographically sorted direct child entry names excluding hidden names
  starting with `.`, and returns `Chunk.empty` when `dir` is absent.

`InMemoryFileSystem` stores an immutable `InMemoryFsState` (with a monotonic `generation: Long` per
file bumped on `writeAtomic`/`repairPrefix`/replacement so `fileStat` reports replacement identity)
in `AtomicRef`, serializes `withLock` and `withInProcessGate` on a single per-instance
`Meter.initMutexUnscoped` (mapping `Abort[Closed]` explicitly to `JsonlFsError.IoFailure`), and
exposes `init: InMemoryFileSystem < Sync` plus test-inspection/fault-injection methods
(`setForceLockTimeout`, `injectRawFile`, `injectRawAppend`, `rawFile`, `allFilePaths`, `hasDir`,
`readRangeCalls`, `repairCalls`) all returning `A < Sync`. In `InMemoryFileSystem`, both `Shared`
and `Exclusive` acquire the per-instance gate; forced timeout aborts before running `body`; and
cancellation releases the gate cleanly for immediate reacquisition.

## Decisions

### JSONL-FMT-1. Strict RFC 8259 validation + `kyo-schema-json` (`kyo.Json` + `kyo.Structure.Value`) (Owner / Call)

Per the 2026-12-11 Owner decision, `JsonlCodec` uses `kyo.Json.encode` and `kyo.Json.decode[Structure.Value]` rather than hand-writing a JSON tree serializer/parser, paired with a small pure RFC 8259 lexical validator and persistable-value validator (P1.2, P1.3):
- **Strict RFC 8259 pre-scan before `kyo.Json.decode`:** because Kyo RC7's JSON reader accepts
  non-RFC-8259 spellings (`01`, `1.`, `"\q"`, raw NUL/LF in strings) and exhibits platform
  differences on huge exponents (`1e2147483648`), a pure `@tailrec` RFC 8259 lexical/depth/size
  validator runs before `kyo.Json.decode[Structure.Value]` (with configured `Json.Config` depth
  aligned to `maxJsonDepth = 512`, matching Kyo's cross-platform default so recursive encode/decode
  stays safely within JVM, Node.js/V8, and Scala Native call stacks), rejecting malformed numbers, illegal escapes, raw control
  characters `U+0000..U+001F`, unpaired `\uXXXX` escapes, excessive nesting depth (`> maxJsonDepth`),
  excessive collection entry counts (`> maxJsonCollectionEntries`), and out-of-range exponents
  uniformly with `JsonlFormatError.InvalidJson` across JVM, Scala.js, and Scala Native.
- **Persistable `Payload.Json` value domain (validated BEFORE encoding):** allowed `Structure.Value`
  nodes are `Null`, `Bool`, finite `Decimal` (rejecting `NaN` and `±Infinity`), `Integer`, `BigNum`
  (noting that integer-valued `BigNum` within `Long` range decodes back as `Integer`, and numeric
  spellings like `1e2` canonicalize semantically to `100.0` — cross-runtime interoperability
  guarantees **semantic JSON value equality**, not byte-identical numeric spelling), scalar-valid
  `Str` (rejecting lone UTF-16 surrogates `0xD800..0xDFFF`), `Sequence`, and `Record`. Non-JSON
  `Structure.Value` variants (`Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`),
  non-finite `Decimal`, and lone UTF-16 surrogates fail BEFORE encoding with
  `JsonlFormatError.InvalidField("payload.json", ...)`. Binary payloads MUST use `Payload.Binary`.
- **Exact 64-bit integer coordinates:** `global_position`, `stream_version`, `recorded_at`, and
  `updated_at` (and 32-bit fields `v`, `schema_version`, `batch.index`, `batch.size`,
  `format_version`) encode as `Structure.Value.Integer(Long)` and decode strictly from
  `Structure.Value.Integer`.
- **Duplicate JSON keys:** envelope objects and `payload` unions check for duplicate keys on
  `Structure.Value.Record(fields: Chunk[(String, Value)])` and reject duplicates with typed
  `JsonlFormatError` (recorded departure from MoonBit's last-write-wins JSON object decoding).
- **Single-line framing:** `kyo.Json` escapes `U+0000`, `\n`, `\r`, and control characters,
  guaranteeing single-line JSONL records.

### JSONL-FMT-2. Strict RFC 3629 UTF-8 validator and `java.util.Base64` with strict RFC 4648 checks (Call)

`new String(bytes, UTF_8)` silently replaces malformed UTF-8 with `U+FFFD`, and both
`java.util.Base64` (available on JVM, Scala.js 1.22.0, and Scala Native 0.5.12) and `kyo.Base64`
accept non-zero unused trailing bits (and `kyo.Base64` accepts malformed padding like `AA=A`). Two
pure `@tailrec` validators give identical strict behavior across all three targets (P2.2):
- `decodeUtf8Strict` validates UTF-8 lead/continuation bytes, overlong encodings, UTF-16 surrogates
  (`U+D800..U+DFFF`), and `> U+10FFFF` before decoding, returning `Left(JsonlFormatError.InvalidUtf8)`
  on any invalid byte sequence.
- `Base64Codec` validates strict RFC 4648 standard Base64 alphabet (`A-Z`, `a-z`, `0-9`, `+`, `/`),
  rejects whitespace, URL-safe characters (`-`, `_`), malformed padding (`AA=A`, `AAA=AAAA`),
  impossible length `mod 4 == 1`, and non-zero unused trailing bits (`AB==`, `AAB=`), while
  **matching MoonBit v1 reader compatibility** by accepting unpadded 2-char and 3-char final groups
  (`AA` -> `[0]`, `AAA` -> `[0, 0]`) and delegating encoding/decoding to `java.util.Base64` (always
  emitting canonical padded output `AA==`, `AAA=`). Invalid input returns
  `Left(JsonlFormatError.InvalidField("payload.binary.data_base64", ...))`.

### JSONL-FMT-3. Checked `ByteOffset` arithmetic and typed `OffsetOverflow` (Call)

MoonBit's `ByteOffset::advance` adds `Int32` to `Int64` without an overflow check and wraps at
`Long.MaxValue + 1`. In Scala, `ByteOffset.advance` / `advanceLong` check overflow and return
`Left(JsonlFsError.InvalidOffset(...))`, and `LogScanner` checks every absolute offset before
constructing `ByteOffset` or `validPrefixBytes`, returning fatal `LogScanOutcome.OffsetOverflow`
(never authorizing repair) when an offset would exceed `Long.MaxValue` (P2.4).

### JSONL-FMT-4. Generic `withLock[A]` / `withInProcessGate[A]` on `JsonlFileSystem` (Call)

MoonBit's `JsonlFileSystem::with_lock` takes `body: async () -> Unit` and callers shuttle results
through `let mut result: R? = None`. In functional Scala + Kyo, `withLock[A]` and
`withInProcessGate[A]` return `A < (Async & Abort[JsonlFsError])` directly, eliminating all
mutable result cells in `JsonlStore`.

### JSONL-FMT-5. `InMemoryFileSystem` uses `AtomicRef` + `Meter.initMutexUnscoped` (Call)

All state mutations in `InMemoryFileSystem` live in an immutable `InMemoryFsState` held in Kyo
`AtomicRef` (tracking a per-file monotonic `generation: Long` for `fileStat` replacement detection,
zero `var`), serialized by a per-instance `Meter.initMutexUnscoped` (explicitly translating
`Abort[Closed]` to `JsonlFsError.IoFailure`) so `InMemoryFileSystem.init` has signature
`InMemoryFileSystem < Sync` without requiring `Scope` (P2.5).

## Laws

To be verified in `ConfigAndStemLaws` and `CodecAndScannerLaws` under
`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/` (P3.3):

1. **Config bounds & path validation laws:** `JsonlRootDir.parse` rejects every empty, control-char,
   or whitespace-padded input in fixed precedence; `LockTimeout` accepts `0..3_600_000` and rejects
   outside; `StaleLockTtl` accepts `1_000..3_600_000` and rejects outside.
2. **`SafeFileStem` safety and collision-resistance laws:** for any scalar-valid `StreamId` or
   `ProjectionName`, `SafeFileStem` matches `^[a-z0-9_-]{1,48}--[0-9a-f]{16}$`, length `<= 66`,
   preserves `_`, caps slug to 48 chars before trimming trailing `-`, never matches a bare Windows
   reserved name, is deterministic, rejects lone UTF-16 surrogates, and distinguishes case-only
   variants.
3. **JSONL wire round-trip law:** any `StoredEvent[Payload]` with persistable RFC 8259 JSON or
   Binary payload (arbitrary `Long` coordinates up to `Long.MaxValue`, arbitrary scalar-valid
   Unicode/`U+0000`/`\n` strings, optional `StreamType` and `EventMetadata`), `StoreManifest`,
   `CheckpointRecord`, and `Snapshot` encodes to a single newline-free line and decodes back to a
   semantically equal value.
4. **Batch framing and scanner prefix laws:** encoding any validated non-empty same-stream batch
   produces `\n`-terminated bytes that `scanLogBytes` classifies as `Complete` with exact
   offsets/lengths; truncating the final bytes by `1..len-1` bytes (or dropping the final line of a
   multi-event batch) classifies as `TornTail` with `validPrefixBytes` immediately before the torn
   batch; injecting corrupt bytes followed by another line or a complete `\n`-terminated `v: 2`
   record at EOF classifies as `MidFileCorruption`; exceeding `Long.MaxValue` classifies as
   `OffsetOverflow`.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Separate `pkgs/eventing-jsonl/core` (4-target) and `pkgs/eventing-jsonl` (3-target) packages | Single 3-target cross-project `modules/jsonl` (`eventing-jsonl`) with direct dependencies `eventing-core`, `kyo-schema-json`, and `kyo-system` (plus Kyo's declared platform transitives, zero JMH on all 3 targets) | All three Scala targets (JVM, Scala.js on Node.js, Scala Native) support `kyo-system` and `kyo-schema-json` (Owner decision, 2026-12-11; P3.1) | Owner |
| Custom `@json.Json` manipulation + `@base64` (last-write-wins duplicate keys) | `kyo.Json` + `kyo.Structure.Value` (`kyo-schema-json`) + strict RFC 8259 pre-scan + duplicate-key rejection + persistable JSON subset validation + `java.util.Base64` with strict RFC 4648 checks (accepting legacy unpadded `AA`/`AAA` on read) | Reuses standard Kyo JSON & stdlib Base64 while guaranteeing strict, identical RFC 8259/4648/3629 behavior across JVM, JS, and Native (JSONL-FMT-1, JSONL-FMT-2) | Call |
| Complete `\n`-terminated `v: 2` record at EOF classified as `TornTail` (`scanner.mbt:136`) | Complete `\n`-terminated `UnsupportedRecordVersion` / semantic-error record at EOF classified as fatal `MidFileCorruption` | Prevents `RepairTornTail` from silently truncating and deleting future-version records (P1.1) | Call |
| `encode_event_batch` accepts mixed-stream arrays | `encodeEventBatch` validates same-stream membership and persistable payloads, returning `Either[JsonlFormatError, Chunk[Byte]]` | Prevents emitting corrupt multi-stream batches that `scanLogBytes` rejects (P2.1) | Call |
| `SafeFileStem` accepts lone UTF-16 surrogates (which collapse to `U+FFFD`) | `SafeFileStem.forStream`/`forProjection` return `Either[JsonlFormatError, SafeFileStem]` rejecting lone UTF-16 surrogates | Prevents silent stem collision between distinct surrogate strings (P1.4) | Call |
| `ByteOffset::advance` unchecked `Int64` addition | Checked `ByteOffset.advance` + fatal `LogScanOutcome.OffsetOverflow` | Prevents 64-bit wraparound at `Long.MaxValue` and never authorizes repair on overflow (JSONL-FMT-3) | Call |
| `JsonlFileSystem` exposes only `file_size` and `with_lock` returning `Unit` | `JsonlFileSystem` adds `fileStat` (size + identity + mtime) and generic `withLock[A]` / `withInProcessGate[A]` | Enables equal-size/larger replacement detection without extra reads and eliminates mutable result cells (JSONL-FMT-4) | Call |
| `InMemoryFileSystem` with `priv mut` fields | `InMemoryFileSystem.init` with `AtomicRef` + `Meter.initMutexUnscoped` under `Sync`/`Async` | Functional Scala + Kyo explicit effects, fiber-safe without requiring `Scope` (JSONL-FMT-5) | Call |
| Four targets (`wasm`, `wasm-gc`, `js`, `native`) | Three targets (`jvm`, `js`, `native`) | Scala cross-platform targets (Owner decision, 2026-12-10 & 2026-12-11) | Owner |

## Test Mapping

| Source test suite | Scala test suite (`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`) |
| --- | --- |
| `pkgs/eventing-jsonl/core/config_test.mbt` + `safe_stem_test.mbt` | `JsonlConfigAndStemTest.scala` |
| `pkgs/eventing-jsonl/core/codec_test.mbt` + `scanner_test.mbt` | `JsonlCodecAndScannerTest.scala` |
| `tests/jsonl-laws/config_and_stem_laws_test.mbt` | `ConfigAndStemLaws.scala` |
| `tests/jsonl-laws/codec_and_scanner_laws_test.mbt` | `CodecAndScannerLaws.scala` |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `kyo.Json.decode[Structure.Value]` could parse integer tokens like `1e2` or `1.0` differently than strict integers | Match `Structure.Value.Integer(n)` exclusively for coordinate/version fields and verify fractional/scientific tokens fail with `InvalidField` across JVM, JS, and Native |
| `kyo-schema-json` or `kyo-system` could bring JMH transitively | Wrap both in `kyo(...)` in `build.sbt` and verify `checkKyoDependencies` and `jsonlJVM/Compile/fullClasspath` |
| `Structure.Value.Record` preserves duplicate JSON keys in a `Chunk` | Check key counts and distinctness on decoded envelope objects and externally tagged `payload` unions |
