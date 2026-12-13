package moonrockz.eventing.jsonl

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import scala.annotation.tailrec

/** Validated non-empty filesystem path passed to a `JsonlFileSystem`.
  *
  * Rejects empty strings, ASCII control characters (`< 0x20` or `0x7F`), and leading or trailing
  * whitespace. Normalizes `\` separators to `/` and strips redundant trailing slashes (preserving
  * `"/"`).
  */
opaque type FsPath = String

object FsPath:
  private def normalize(raw: String): String =
    val forward = raw.replace('\\', '/')
    @tailrec
    def trimTrailingSlash(end: Int): Int =
      if end > 1 && forward.charAt(end - 1) == '/' then trimTrailingSlash(end - 1)
      else end
    val end = trimTrailingSlash(forward.length)
    if end == forward.length then forward
    else forward.substring(0, end)

  private def hasSeparatorOrControl(segment: String): Boolean =
    @tailrec
    def loop(index: Int): Boolean =
      if index >= segment.length then false
      else
        val ch = segment.charAt(index)
        if ch == '/' || ch == '\\' || JsonlRootDir.isAsciiControl(ch) then true
        else loop(index + 1)
    loop(0)

  private def isDrivePrefix(segment: String): Boolean =
    segment.length >= 2 && {
      val first = segment.charAt(0)
      val isAsciiLetter = (first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z')
      isAsciiLetter && segment.charAt(1) == ':'
    }

  /** Canonical root filesystem path `"/"`. */
  val root: FsPath = "/"

  /** Parses raw path text into a validated, normalized `FsPath`. */
  def parse(raw: String): Result[JsonlFsError, FsPath] =
    if raw.isEmpty then Result.fail(JsonlFsError.InvalidPath(raw, "path cannot be empty"))
    else if JsonlRootDir.containsAsciiControl(raw) then
      Result.fail(JsonlFsError.InvalidPath(raw, "path cannot contain ASCII control characters"))
    else if JsonlRootDir.hasEdgeWhitespace(raw) then
      Result.fail(
        JsonlFsError.InvalidPath(raw, "path cannot have leading or trailing whitespace")
      )
    else Result.succeed(normalize(raw))

  /** Converts a validated `JsonlRootDir` into a normalized `FsPath`. */
  def fromRootDir(root: JsonlRootDir): FsPath =
    normalize(root.value)

  extension (path: FsPath)
    /** Returns the normalized path string. */
    def value: String = path

    /** Joins a single validated child segment onto this `FsPath` using `/`.
      *
      * Enforces lexical child containment by rejecting empty segments, ASCII control characters,
      * leading or trailing whitespace, `/` or `\`, `.` and `..` dot segments, and drive-letter
      * prefixes (`C:...`).
      */
    def join(segment: String): Result[JsonlFsError, FsPath] =
      if segment.isEmpty then
        Result.fail(JsonlFsError.InvalidPath(segment, "path segment cannot be empty"))
      else if hasSeparatorOrControl(segment) then
        Result.fail(
          JsonlFsError.InvalidPath(
            segment,
            "path segment cannot contain separators or control characters"
          )
        )
      else if JsonlRootDir.hasEdgeWhitespace(segment) then
        Result.fail(
          JsonlFsError.InvalidPath(
            segment,
            "path segment cannot have leading or trailing whitespace"
          )
        )
      else if segment == "." || segment == ".." then
        Result.fail(JsonlFsError.InvalidPath(segment, "path segment cannot be '.' or '..'"))
      else if isDrivePrefix(segment) then
        Result.fail(JsonlFsError.InvalidPath(segment, "path segment cannot carry a drive prefix"))
      else if path == "/" then Result.succeed(s"/$segment")
      else Result.succeed(s"$path/$segment")
end FsPath

/** File metadata snapshot used for incremental tailing and replacement detection.
  *
  * @param size
  *   Current byte size of the file.
  * @param identity
  *   Optional stable file identity (monotonic generation in `InMemoryFileSystem`; OS file key /
  *   dev:ino on `OsFileSystem` when supported).
  * @param lastModifiedMs
  *   Optional last-modified timestamp in milliseconds since the Unix epoch.
  */
final case class FileStat(
    size: ByteOffset,
    identity: Maybe[String] = Maybe.empty,
    lastModifiedMs: Maybe[Long] = Maybe.empty
)

/** Validated non-negative 64-bit byte offset or file size (`>= 0L`). */
opaque type ByteOffset = Long

object ByteOffset:
  /** The zero byte offset (`0L`). */
  val zero: ByteOffset = 0L

  /** Parses a non-negative `Long` into a `ByteOffset`. */
  def parse(value: Long): Result[JsonlFsError, ByteOffset] =
    if value < 0L then Result.fail(JsonlFsError.InvalidOffset(value))
    else Result.succeed(value)

  extension (offset: ByteOffset)
    /** Returns the underlying non-negative 64-bit byte offset. */
    def value: Long = offset

    /** Returns a new `ByteOffset` advanced by a non-negative `ByteLength`, rejecting `Long`
      * overflow.
      */
    def advance(delta: ByteLength): Result[JsonlFsError, ByteOffset] =
      advanceLong(delta.value.toLong)

    /** Returns a new `ByteOffset` advanced by a non-negative `Long` delta, rejecting negative
      * deltas or `Long` overflow.
      */
    def advanceLong(delta: Long): Result[JsonlFsError, ByteOffset] =
      if delta < 0L then Result.fail(JsonlFsError.InvalidOffset(delta))
      else if offset > Long.MaxValue - delta then
        Result.fail(JsonlFsError.InvalidOffset(Long.MaxValue))
      else Result.succeed(offset + delta)
end ByteOffset

/** Validated non-negative 32-bit byte count (`>= 0`). */
opaque type ByteLength = Int

object ByteLength:
  /** The zero byte length (`0`). */
  val zero: ByteLength = 0

  /** Bounded chunk size (256 KiB) used when streaming log files into `LogScanner.Incremental`. */
  private[jsonl] val defaultScanChunkSize: ByteLength = 262_144

  /** Parses a non-negative `Int` into a `ByteLength`. */
  def parse(value: Int): Result[JsonlFsError, ByteLength] =
    if value < 0 then Result.fail(JsonlFsError.InvalidLength(value))
    else Result.succeed(value)

  extension (length: ByteLength)
    /** Returns the underlying non-negative 32-bit byte count. */
    def value: Int = length
end ByteLength

/** Lock acquisition mode requested from a `JsonlFileSystem`. */
enum LockMode:
  /** Shared reader lock allowing concurrent cross-process readers while blocking writers. */
  case Shared

  /** Exclusive writer lock serializing appends, manifest writes, checkpoints, snapshots, and
    * recovery.
    */
  case Exclusive

/** Typed failure aborted by a `JsonlFileSystem` implementation or path/offset constructor. */
enum JsonlFsError:
  /** A requested file or directory does not exist. */
  case NotFound(path: FsPath)

  /** A supplied filesystem path or child segment violated `FsPath` rules. */
  case InvalidPath(raw: String, reason: String)

  /** A supplied byte offset or file size was negative or overflowed `Long.MaxValue`. */
  case InvalidOffset(value: Long)

  /** A supplied byte length was negative. */
  case InvalidLength(value: Int)

  /** Lock acquisition did not succeed before the configured `LockTimeout` elapsed. */
  case LockTimeoutExceeded(lockPath: FsPath, timeout: LockTimeout)

  /** An underlying filesystem or I/O operation failed. */
  case IoFailure(operation: String, path: FsPath, reason: String)

/** Open three-target filesystem port abstracting directory management, file metadata, byte-range
  * reads, atomic appends, prefix repair, atomic file replacement, directory listing, and scoped
  * locking.
  */
trait JsonlFileSystem:
  /** Creates `dir` and all missing parent directories idempotently. */
  def mkdirAll(dir: FsPath): Unit < (Async & Abort[JsonlFsError])

  /** Returns `FileStat` metadata for `path`, or `Maybe.Absent` if `path` does not exist. */
  def fileStat(path: FsPath): Maybe[FileStat] < (Async & Abort[JsonlFsError])

  /** Returns the current byte size of `path`, or `Maybe.Absent` if `path` does not exist. */
  def fileSize(path: FsPath): Maybe[ByteOffset] < (Async & Abort[JsonlFsError]) =
    fileStat(path).map(_.map(_.size))

  /** Reads bytes from `path` starting at `offset` (up to `length` bytes when `Present`, or to EOF
    * when `Absent`).
    *
    * Aborts with `NotFound` if `path` is absent, returns `Chunk.empty` when `offset == fileSize`,
    * aborts with `IoFailure` when `offset > fileSize`, and aborts with `IoFailure` when an
    * unbounded read exceeds `Int.MaxValue` bytes.
    */
  def readRange(
      path: FsPath,
      offset: ByteOffset,
      length: Maybe[ByteLength]
  ): Chunk[Byte] < (Async & Abort[JsonlFsError])

  /** Appends `data` to `path` (creating the file if absent) and flushes per `sync`. */
  def appendBytes(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError])

  /** Atomically replaces `path` with its intact `0..<validLength` byte prefix and flushes per
    * `sync`.
    */
  def repairPrefix(
      path: FsPath,
      validLength: ByteOffset,
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError])

  /** Atomically writes `data` to `path` (temp file, sync, and replace rename). */
  def writeAtomic(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError])

  /** Lists lexicographically sorted direct non-hidden child names inside `dir`; returns
    * `Chunk.empty` if `dir` does not exist.
    */
  def listFiles(dir: FsPath): Chunk[String] < (Async & Abort[JsonlFsError])

  /** Executes `body` while holding both the in-process gate and cross-process lock at `lockPath` in
    * `mode` bounded by `timeout`, releasing both locks unconditionally via cancellation-safe
    * cleanup.
    */
  def withLock[A](
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      staleTtl: StaleLockTtl
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError])

  /** Executes `body` while holding only the in-process gate (without acquiring cross-process locks
    * or applying `LockTimeout`), used by `JsonlStore.close` to drain active in-process operations.
    */
  def withInProcessGate[A](
      body: => A < (Async & Abort[JsonlFsError])
  ): A < (Async & Abort[JsonlFsError])
end JsonlFileSystem
