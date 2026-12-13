package moonrockz.eventing.jsonl

import kyo.Maybe
import kyo.Result
import moonrockz.eventing.EventClock
import scala.annotation.tailrec

/** Highest on-disk `manifest.json` format version supported by this adapter. */
val currentFormatVersion: Int = 1

/** Parse failure returned when constructing validated JSONL configuration values. */
enum JsonlConfigError:
  /** The supplied root directory string is empty. */
  case EmptyRootDir

  /** The supplied root directory has leading or trailing whitespace. */
  case InvalidRootDirWhitespace(input: String)

  /** The supplied root directory contains a NUL or ASCII control character (`< 0x20` or `0x7F`). */
  case InvalidRootDirControlChar(input: String)

  /** The supplied lock timeout is negative. */
  case NegativeLockTimeout(millis: Int)

  /** The supplied lock timeout exceeds the configured upper bound. */
  case LockTimeoutTooLarge(millis: Int, maxMillis: Int)

  /** The supplied stale lock TTL is below the configured lower bound. */
  case StaleLockTtlTooSmall(millis: Int, minMillis: Int)

  /** The supplied stale lock TTL exceeds the configured upper bound. */
  case StaleLockTtlTooLarge(millis: Int, maxMillis: Int)

/** Typed failure aborted when opening or bootstrapping a JSONL store directory. */
enum JsonlOpenError:
  /** An existing directory manifest records a different `JsonlLayout` than requested. */
  case LayoutMismatch(expected: JsonlLayout, found: JsonlLayout)

  /** An existing directory manifest records a format version greater than `currentFormatVersion`.
    */
  case UnsupportedFormatVersion(found: Int, maxSupported: Int)

  /** An existing `manifest.json` could not be parsed or violated manifest invariants. */
  case CorruptManifest(reason: String)

  /** An existing log file failed strict torn-tail validation or had fatal corruption during open.
    */
  case CorruptLog(path: FsPath, reason: String)

  /** Directory lock acquisition exceeded `LockTimeout` while opening the store. */
  case LockTimeoutExceeded(lockPath: FsPath, timeout: LockTimeout)

  /** An underlying filesystem or I/O error occurred while opening the store. */
  case IoError(reason: String)

/** Validated non-empty root directory path for a JSONL event store.
  *
  * Rejects empty strings, NUL or ASCII control characters (`< 0x20` or `0x7F`), and leading or
  * trailing whitespace.
  */
opaque type JsonlRootDir = String

object JsonlRootDir:
  private[jsonl] def isAsciiControl(ch: Char): Boolean =
    val code = ch.toInt
    code < 0x20 || code == 0x7f

  private[jsonl] def isSourceWhitespace(ch: Char): Boolean =
    val code = ch.toInt
    (code >= 0x09 && code <= 0x0d) ||
    code == 0x20 ||
    code == 0x85 ||
    code == 0xa0 ||
    code == 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code == 0x2028 ||
    code == 0x2029 ||
    code == 0x202f ||
    code == 0x205f ||
    code == 0x3000

  private[jsonl] def containsAsciiControl(text: String): Boolean =
    @tailrec
    def loop(index: Int): Boolean =
      if index >= text.length then false
      else if isAsciiControl(text.charAt(index)) then true
      else loop(index + 1)
    loop(0)

  private[jsonl] def hasEdgeWhitespace(text: String): Boolean =
    text.nonEmpty && (
      isSourceWhitespace(text.charAt(0)) ||
        isSourceWhitespace(text.charAt(text.length - 1))
    )

  /** Parses raw directory text into a validated `JsonlRootDir`.
    *
    * Precedence matches the source specification: empty -> ASCII control character -> leading or
    * trailing whitespace.
    */
  def parse(raw: String): Result[JsonlConfigError, JsonlRootDir] =
    if raw.isEmpty then Result.fail(JsonlConfigError.EmptyRootDir)
    else if containsAsciiControl(raw) then
      Result.fail(JsonlConfigError.InvalidRootDirControlChar(raw))
    else if hasEdgeWhitespace(raw) then Result.fail(JsonlConfigError.InvalidRootDirWhitespace(raw))
    else Result.succeed(raw)

  extension (dir: JsonlRootDir)
    /** Returns the validated root directory path string. */
    def value: String = dir
end JsonlRootDir

/** Canonical on-disk directory layout persisted in `manifest.json` and verified on every open. */
enum JsonlLayout:
  /** One canonical `events.jsonl` file physically ordered by `GlobalPosition`. */
  case SingleLog

  /** One canonical `streams/<SafeFileStem>.jsonl` file per `StreamId`. */
  case PerStream

object JsonlLayout:
  /** Parses a manifest layout token (`"single_log"` or `"per_stream"`). */
  def parse(raw: String): Maybe[JsonlLayout] =
    raw match
      case "single_log" => Maybe.Present(JsonlLayout.SingleLog)
      case "per_stream" => Maybe.Present(JsonlLayout.PerStream)
      case _            => Maybe.empty

  extension (layout: JsonlLayout)
    /** Returns the canonical manifest JSON token for this `JsonlLayout`. */
    def asString: String =
      layout match
        case JsonlLayout.SingleLog => "single_log"
        case JsonlLayout.PerStream => "per_stream"
end JsonlLayout

/** Durability flush policy applied after appending event batches or replacing files. */
enum SyncPolicy:
  /** Synchronize file data and size (`fdatasync`) after each write (default). */
  case Data

  /** Synchronize full file data and metadata (`fsync`) after each write. */
  case Full

  /** Do not force an OS flush after writes (intended for benchmarks or ephemeral runs). */
  case NoSync

/** Policy governing how a store handles an uncommitted torn EOF line or incomplete trailing batch.
  *
  * Mid-file corruption and complete EOF unsupported-version records always fail under every policy.
  */
enum RecoveryPolicy:
  /** Repair an uncommitted EOF tail atomically under an exclusive lock before continuing (default).
    */
  case RepairTornTail

  /** Refuse to modify files on disk and fail on any torn tail. */
  case Strict

/** Validated non-negative cross-process lock wait timeout in milliseconds (`0..=3_600_000`). */
opaque type LockTimeout = Int

object LockTimeout:
  /** Maximum supported lock wait timeout in milliseconds (1 hour). */
  val maxMillis: Int = 3_600_000

  /** Default lock wait timeout in milliseconds (5 seconds). */
  val default: LockTimeout = 5_000

  /** Parses a raw millisecond count into a bounded `LockTimeout` (`0..=3_600_000`). */
  def parse(millis: Int): Result[JsonlConfigError, LockTimeout] =
    if millis < 0 then Result.fail(JsonlConfigError.NegativeLockTimeout(millis))
    else if millis > maxMillis then
      Result.fail(JsonlConfigError.LockTimeoutTooLarge(millis, maxMillis))
    else Result.succeed(millis)

  extension (timeout: LockTimeout)
    /** Returns the lock wait timeout in milliseconds. */
    def millis: Int = timeout
end LockTimeout

/** Validated stale lockfile TTL in milliseconds (`1_000..=3_600_000`). */
opaque type StaleLockTtl = Int

object StaleLockTtl:
  /** Minimum supported stale lockfile TTL in milliseconds (1 second). */
  val minMillis: Int = 1_000

  /** Maximum supported stale lockfile TTL in milliseconds (1 hour). */
  val maxMillis: Int = 3_600_000

  /** Default stale lockfile TTL in milliseconds (30 seconds). */
  val default: StaleLockTtl = 30_000

  /** Parses a raw millisecond count into a bounded `StaleLockTtl` (`1_000..=3_600_000`). */
  def parse(millis: Int): Result[JsonlConfigError, StaleLockTtl] =
    if millis < minMillis then Result.fail(JsonlConfigError.StaleLockTtlTooSmall(millis, minMillis))
    else if millis > maxMillis then
      Result.fail(JsonlConfigError.StaleLockTtlTooLarge(millis, maxMillis))
    else Result.succeed(millis)

  extension (ttl: StaleLockTtl)
    /** Returns the stale lockfile TTL in milliseconds. */
    def millis: Int = ttl
end StaleLockTtl

/** Immutable configuration for opening a JSONL event store.
  *
  * Requires an explicit `JsonlRootDir`, explicit `EventClock`, and explicit `JsonlLayout`.
  */
final case class JsonlConfig private (
    rootDir: JsonlRootDir,
    clock: EventClock,
    layout: JsonlLayout,
    syncPolicy: SyncPolicy,
    recoveryPolicy: RecoveryPolicy,
    lockTimeout: LockTimeout,
    staleLockTtl: StaleLockTtl
):
  /** Returns a new `JsonlConfig` with `syncPolicy` replaced. */
  def withSyncPolicy(policy: SyncPolicy): JsonlConfig =
    copy(syncPolicy = policy)

  /** Returns a new `JsonlConfig` with `recoveryPolicy` replaced. */
  def withRecoveryPolicy(policy: RecoveryPolicy): JsonlConfig =
    copy(recoveryPolicy = policy)

  /** Returns a new `JsonlConfig` with `lockTimeout` replaced. */
  def withLockTimeout(timeout: LockTimeout): JsonlConfig =
    copy(lockTimeout = timeout)

  /** Returns a new `JsonlConfig` with `staleLockTtl` replaced. */
  def withStaleLockTtl(ttl: StaleLockTtl): JsonlConfig =
    copy(staleLockTtl = ttl)

object JsonlConfig:
  /** Constructs an immutable `JsonlConfig` with explicit `rootDir`, `clock`, and `layout`.
    *
    * Defaults to `SyncPolicy.Data`, `RecoveryPolicy.RepairTornTail`, `LockTimeout.default` (`5_000`
    * ms), and `StaleLockTtl.default` (`30_000` ms).
    */
  def directory(
      rootDir: JsonlRootDir,
      clock: EventClock,
      layout: JsonlLayout
  ): JsonlConfig =
    JsonlConfig(
      rootDir = rootDir,
      clock = clock,
      layout = layout,
      syncPolicy = SyncPolicy.Data,
      recoveryPolicy = RecoveryPolicy.RepairTornTail,
      lockTimeout = LockTimeout.default,
      staleLockTtl = StaleLockTtl.default
    )
end JsonlConfig
