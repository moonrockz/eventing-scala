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
- Preserve byte-for-byte wire compatibility with `moonrockz/eventing` JSONL v1 event lines,
  manifests, checkpoints, snapshots, and FNV-1a-64 `SafeFileStem` digests so files written by
  MoonBit and Scala implementations are mutually readable.
- Model `JsonlFileSystem` as a Kyo-effectful port (`A < (Async & Abort[JsonlFsError])`) with
  generic `withLock[A]` / `withInProcessGate[A]` so callers return values directly without mutable
  accumulator cells.
- Implement `InMemoryFileSystem` with Kyo `AtomicRef` and `Meter` mutex gating for fiber-safe,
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
  def forStream(streamId: StreamId): SafeFileStem
  def forProjection(projection: ProjectionName): SafeFileStem
  extension (stem: SafeFileStem) def value: String
```

Derived identically to `safe_stem.mbt`:
- Lowercase ASCII slug `[a-z0-9_-]`, max 48 chars, collapsing runs of non-alphanumeric chars into
  single `-`, stripping leading/trailing `-`, falling back to `"id"`.
- 64-bit FNV-1a digest over UTF-8 bytes (`offset = 0xcbf29ce484222325L`, `prime = 0x100000001b3L`)
  formatted as 16 zero-padded lowercase hex digits.
- Combined as `<slug>--<16hex>` (length `<= 66`, never matching a bare Windows reserved device
  name).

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
  def encodeEventLine(event: StoredEvent[Payload], batch: Maybe[BatchPosition] = Maybe.empty): String
  def encodeEventBatch(events: Chunk[StoredEvent[Payload]]): Chunk[Byte]
  def decodeEventLine(line: String): Either[JsonlFormatError, DecodedEventLine]
  def encodeManifest(manifest: StoreManifest): String
  def decodeManifest(text: String): Either[JsonlFormatError, StoreManifest]
  def encodeCheckpoint(record: CheckpointRecord): String
  def decodeCheckpoint(text: String): Either[JsonlFormatError, CheckpointRecord]
  def encodeSnapshot(snapshot: Snapshot): String
  def decodeSnapshot(text: String): Either[JsonlFormatError, Snapshot]
  def decodeUtf8Strict(bytes: Chunk[Byte]): Either[JsonlFormatError, String]
```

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

object LogScanner:
  def scanLogBytes(bytes: Chunk[Byte], baseOffset: ByteOffset = ByteOffset.zero): LogScanOutcome
```

### Open Filesystem Port and In-Memory Backend (`JsonlFileSystem.scala`, `InMemoryFileSystem.scala`)

```scala
opaque type FsPath = String
object FsPath:
  def parse(raw: String): Either[JsonlFsError, FsPath]
  def fromRootDir(root: JsonlRootDir): FsPath
  extension (path: FsPath)
    def value: String
    def join(segment: String): Either[JsonlFsError, FsPath]

opaque type ByteOffset = Long
object ByteOffset:
  val zero: ByteOffset = 0L
  def parse(value: Long): Either[JsonlFsError, ByteOffset]
  extension (offset: ByteOffset)
    def value: Long
    def advance(delta: ByteLength): Either[JsonlFsError, ByteOffset]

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

`InMemoryFileSystem` stores an immutable `InMemoryFsState` in `AtomicRef` and exposes `init: InMemoryFileSystem < Sync` plus test-inspection/fault-injection methods (`setForceLockTimeout`, `injectRawFile`, `injectRawAppend`, `rawFile`, `allFilePaths`, `hasDir`, `readRangeCalls`, `repairCalls`) all returning `A < Sync`.

## Decisions

### JSONL-FMT-1. Use `kyo-schema-json` (`kyo.Json` + `kyo.Structure.Value`) for JSON encoding and decoding (Owner / Call)

Per the 2026-12-11 Owner decision, `JsonlCodec` uses `kyo.Json.encode` and `kyo.Json.decode[Structure.Value]` rather than hand-writing a JSON parser/serializer.
- All 64-bit integer coordinates (`global_position`, `stream_version`, `recorded_at`, `updated_at`)
  and 32-bit integer fields (`v`, `schema_version`, `batch.index`, `batch.size`, `format_version`)
  are encoded as `Structure.Value.Integer(Long)` (which `kyo.Json` writes as exact integer JSON
  tokens without float rounding) and decoded strictly from `Structure.Value.Integer` (rejecting
  fractional `Decimal`, out-of-range `BigNum`, or strings with `JsonlFormatError.InvalidField`).
- `Payload.Json` encodes as `{"json": <value>}` and decodes RFC 8259 JSON trees (`Null`, `Bool`,
  `Integer`, `Decimal`, `BigNum`, `Str`, `Sequence`, `Record`) losslessly; binary payloads MUST use
  `Payload.Binary` (`{"binary":{"content_type":...,"data_base64":...}}`), matching the MoonBit
  `@json.Json` contract.
- Duplicate JSON object keys on envelope fields or `payload` unions are checked explicitly on the
  decoded `Structure.Value.Record(fields: Chunk[(String, Value)])` (rejecting duplicate keys in
  `payload` unions, e.g., `{"json":1,"json":2}` has `fields.size == 2 != 1`).
- `kyo.Json` emits compact single-line JSON escaping `U+0000`, `\n`, `\r`, and control characters,
  guaranteeing single-line JSONL framing.

### JSONL-FMT-2. Pure RFC 3629 UTF-8 validator and pure RFC 4648 Base64 codec across all three targets (Call)

`new String(bytes, UTF_8)` silently replaces malformed UTF-8 with `U+FFFD`, and Scala.js does not
ship `java.util.Base64` in its default javalib. Two small pure `@tailrec` helpers in `JsonlCodec`
give 100% identical strict validation across JVM, Scala.js, and Scala Native with zero exceptions:
- `decodeUtf8Strict` validates UTF-8 lead/continuation bytes, overlong encodings, UTF-16 surrogates
  (`U+D800..U+DFFF`), and `> U+10FFFF` before decoding, returning `Left(JsonlFormatError.InvalidUtf8)`
  on any invalid byte sequence.
- `Base64Codec` implements strict RFC 4648 standard Base64 encoding and decoding (rejecting invalid
  characters, malformed padding, non-multiple-of-4 lengths, and non-zero unused trailing bits),
  returning `Left(JsonlFormatError.InvalidField("payload.binary.data_base64", ...))`.

### JSONL-FMT-3. Checked `ByteOffset.advance` prevents 64-bit wraparound (Call)

MoonBit's `ByteOffset::advance` adds `Int32` to `Int64` without an overflow check. In Scala,
`ByteOffset.advance(delta: ByteLength): Either[JsonlFsError, ByteOffset]` rejects `Long.MaxValue`
overflow cleanly with `Left(JsonlFsError.InvalidOffset(...))`, and `LogScanner` checks offset
addition so scanning at large `baseOffset` values near `Long.MaxValue` never wraps negative.

### JSONL-FMT-4. Generic `withLock[A]` / `withInProcessGate[A]` on `JsonlFileSystem` (Call)

MoonBit's `JsonlFileSystem::with_lock` takes `body: async () -> Unit` and callers shuttle results
through `let mut result: R? = None`. In functional Scala + Kyo, `withLock[A]` and
`withInProcessGate[A]` return `A < (Async & Abort[JsonlFsError])` directly, eliminating all
mutable result cells in `JsonlStore`.

### JSONL-FMT-5. `InMemoryFileSystem` uses `AtomicRef` + `Meter` mutex gate under `Sync`/`Async` (Call)

All state mutations in `InMemoryFileSystem` live in an immutable `InMemoryFsState` held in Kyo
`AtomicRef` (deep-copying `Chunk[Byte]` cleanly, zero `var`), serialized by a `kyo.Meter` mutex in
`withLock` and `withInProcessGate` so concurrent fiber tests behave identically to real locks.

## Laws

Verified in `ConfigAndStemLaws` and `CodecAndScannerLaws` under
`modules/jsonl/src/test/scala/moonrockz/eventing/jsonl/`:

1. **Config bounds & path validation laws:** `JsonlRootDir.parse` rejects every empty, control-char,
   or whitespace-padded input in fixed precedence; `LockTimeout` accepts `0..3_600_000` and rejects
   outside; `StaleLockTtl` accepts `1_000..3_600_000` and rejects outside.
2. **`SafeFileStem` safety and collision-resistance laws:** for any valid `StreamId` or
   `ProjectionName`, `SafeFileStem` matches `^[a-z0-9_-]{1,48}--[0-9a-f]{16}$`, length `<= 66`,
   never matches a bare Windows reserved name, is deterministic, and distinct case-only variants
   produce distinct stems.
3. **JSONL wire round-trip law:** any `StoredEvent[Payload]` (JSON or Binary, arbitrary `Long`
   coordinates up to `Long.MaxValue`, arbitrary Unicode/`U+0000`/`\n` strings, optional `StreamType`
   and `EventMetadata`), `StoreManifest`, `CheckpointRecord`, and `Snapshot` encodes to a single
   newline-free line and decodes back identically.
4. **Batch framing and scanner prefix laws:** encoding any non-empty batch produces `\n`-terminated
   bytes that `scanLogBytes` classifies as `Complete` with exact offsets/lengths; truncating the
   final bytes by `1..len-1` bytes (or dropping the final line of a multi-event batch) classifies as
   `TornTail` with `validPrefixBytes` immediately before the torn batch; injecting corrupt bytes
   followed by another line classifies as `MidFileCorruption`.

## Differences from the source

| Source (`moonrockz/eventing` v0.5.0) | Scala (`eventing-scala`) | Reason | Label |
| --- | --- | --- | --- |
| Separate `pkgs/eventing-jsonl/core` (4-target) and `pkgs/eventing-jsonl` (3-target) packages | Single 3-target cross-project `modules/jsonl` (`eventing-jsonl`) with pure core types and `kyo-system` OS runtime | All three Scala targets (JVM, Scala.js on Node.js, Scala Native) support `kyo-system` and `kyo-schema-json` (Owner decision, 2026-12-11) | Owner |
| Custom `@json.Json` manipulation + `@base64` | `kyo.Json` + `kyo.Structure.Value` (`kyo-schema-json`) + pure RFC 4648 Base64 & RFC 3629 UTF-8 helpers | Uses standard Kyo JSON library per 2026-12-11 Owner decision while keeping strict UTF-8 and Base64 error reporting identical across all 3 targets (JSONL-FMT-1, JSONL-FMT-2) | Call |
| `raise JsonlConfigError` / `JsonlFormatError` / `JsonlFsError` | Pure smart constructors/codecs return `Either[E, A]`; `JsonlFileSystem` returns `A < (Async & Abort[JsonlFsError])` | Functional Scala errors-as-values + Kyo effects | Call |
| `with_lock(..., body: async () -> Unit)` | Generic `withLock[A](...)(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError])` | Eliminates mutable result shuttling (JSONL-FMT-4) | Call |
| `ByteOffset::advance` unchecked `Int64` addition | Checked `ByteOffset.advance: Either[JsonlFsError, ByteOffset]` | Prevents 64-bit wraparound at `Long.MaxValue` (JSONL-FMT-3) | Call |
| `InMemoryFileSystem` with `priv mut` fields | `InMemoryFileSystem.init` with `AtomicRef` + `Meter` mutex under `Sync`/`Async` | Functional Scala + Kyo explicit effects, fiber-safe (JSONL-FMT-5) | Call |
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
