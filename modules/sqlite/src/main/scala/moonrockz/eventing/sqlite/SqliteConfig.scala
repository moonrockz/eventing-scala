package moonrockz.eventing.sqlite

import kyo.Result
import moonrockz.eventing.EventClock
import scala.annotation.tailrec

/** Parse failure raised when constructing validated SQLite configuration values. */
enum SqliteConfigError:
  /** The supplied file path string is empty. */
  case EmptyPath

  /** The supplied file path contains a NUL or ASCII control character (`< 0x20` or `0x7F`). */
  case InvalidPathControlChar(input: String)

  /** The supplied file path contains a lone UTF-16 surrogate code unit. */
  case InvalidPathSurrogate(input: String)

  /** The supplied file path has leading or trailing whitespace. */
  case InvalidPathWhitespace(input: String)

  /** The supplied file path is the reserved literal `":memory:"`; use `SqliteConfig.inMemory`. */
  case ReservedMemoryPath

  /** The supplied busy timeout is negative. */
  case NegativeBusyTimeout(millis: Int)

  /** The supplied busy timeout exceeds the configured upper bound. */
  case BusyTimeoutTooLarge(millis: Int, maxMillis: Int)
end SqliteConfigError

/** Typed failure raised when opening or bootstrapping a SQLite database connection. */
enum SqliteOpenError:
  /** The requested storage mode is not supported on the active runtime target. */
  case UnsupportedTargetStorage(target: String, reason: String)

  /** The database's effective `PRAGMA user_version` is not supported by this adapter. */
  case UnsupportedSchemaVersion(found: Int, maxSupported: Int)

  /** The underlying SQLite driver or filesystem failed during open, pragma setup, or bootstrap. */
  case DriverError(reason: String)
end SqliteOpenError

/** Validated non-empty file path for a file-backed SQLite database.
  *
  * Rejects empty strings, NUL/ASCII control characters (`< 0x20` or `0x7F`), lone UTF-16
  * surrogates, leading or trailing Unicode whitespace (matching MoonBit `Char::is_whitespace`), and
  * the reserved literal `":memory:"` so callers choose `SqliteStorage.Memory` explicitly.
  */
opaque type SqliteFilePath = String

object SqliteFilePath:
  private val reservedMemoryPath: String = ":memory:"

  /** Parses raw path text into a validated `SqliteFilePath`. */
  def parse(raw: String): Result[SqliteConfigError, SqliteFilePath] =
    if raw.isEmpty then Result.fail(SqliteConfigError.EmptyPath)
    else if hasAsciiControl(raw) then Result.fail(SqliteConfigError.InvalidPathControlChar(raw))
    else if hasLoneSurrogate(raw) then Result.fail(SqliteConfigError.InvalidPathSurrogate(raw))
    else if hasEdgeWhitespace(raw) then Result.fail(SqliteConfigError.InvalidPathWhitespace(raw))
    else if raw == reservedMemoryPath then Result.fail(SqliteConfigError.ReservedMemoryPath)
    else Result.succeed(raw)

  extension (path: SqliteFilePath)
    /** Returns the validated file path string. */
    def value: String = path

  given Ordering[SqliteFilePath] = Ordering.String

  private def hasAsciiControl(s: String): Boolean =
    @tailrec
    def loop(i: Int): Boolean =
      if i >= s.length then false
      else
        val c = s.charAt(i)
        if c < 0x20 || c == 0x7f then true
        else loop(i + 1)
    loop(0)

  private[sqlite] def hasLoneSurrogate(s: String): Boolean =
    @tailrec
    def loop(i: Int): Boolean =
      if i >= s.length then false
      else
        val c = s.charAt(i)
        if Character.isHighSurrogate(c) then
          if i + 1 < s.length && Character.isLowSurrogate(s.charAt(i + 1)) then loop(i + 2)
          else true
        else if Character.isLowSurrogate(c) then true
        else loop(i + 1)
    loop(0)

  private def hasEdgeWhitespace(s: String): Boolean =
    val first = s.codePointAt(0)
    val last = s.codePointBefore(s.length)
    isMoonBitWhitespace(first) || isMoonBitWhitespace(last)

  /** Exact Unicode whitespace set matching MoonBit `Char::is_whitespace` (Unicode `White_Space`).
    */
  private def isMoonBitWhitespace(cp: Int): Boolean =
    (cp >= 0x0009 && cp <= 0x000d) ||
      cp == 0x0020 ||
      cp == 0x0085 ||
      cp == 0x00a0 ||
      cp == 0x1680 ||
      (cp >= 0x2000 && cp <= 0x200a) ||
      cp == 0x2028 ||
      cp == 0x2029 ||
      cp == 0x202f ||
      cp == 0x205f ||
      cp == 0x3000
end SqliteFilePath

/** Journal mode applied to file-backed SQLite databases.
  *
  * Carried only inside `SqliteStorage.File` so requesting WAL mode on an in-memory database is
  * unrepresentable at compile time.
  */
enum FileJournalMode:
  /** Write-Ahead Logging (`PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`). */
  case Wal

  /** Rollback journal deleted after each transaction (`PRAGMA journal_mode = DELETE`). */
  case Delete
end FileJournalMode

/** Storage target for a `SqliteDatabase`.
  *
  * Separates ephemeral in-memory storage from file-backed storage paired with a `FileJournalMode`.
  */
enum SqliteStorage:
  /** Ephemeral in-memory SQLite database (`:memory:`). */
  case Memory

  /** File-backed SQLite database at a validated `SqliteFilePath` with an explicit
    * `FileJournalMode`.
    */
  case File(path: SqliteFilePath, journalMode: FileJournalMode)
end SqliteStorage

/** Validated non-negative SQLite busy timeout in milliseconds (`0..3_600_000`). */
opaque type BusyTimeout = Int

object BusyTimeout:
  /** Maximum supported SQLite busy timeout in milliseconds (1 hour). */
  val maxMillis: Int = 3_600_000

  /** Default SQLite busy timeout in milliseconds (5 seconds). */
  val defaultMillis: Int = 5_000

  /** Returns the default `BusyTimeout` (`5000` milliseconds). */
  val default: BusyTimeout = defaultMillis

  /** Parses a raw millisecond count into a bounded `BusyTimeout`. */
  def parse(millis: Int): Result[SqliteConfigError, BusyTimeout] =
    if millis < 0 then Result.fail(SqliteConfigError.NegativeBusyTimeout(millis))
    else if millis > maxMillis then
      Result.fail(SqliteConfigError.BusyTimeoutTooLarge(millis, maxMillis))
    else Result.succeed(millis)

  extension (timeout: BusyTimeout)
    /** Returns the busy timeout duration in milliseconds. */
    def millis: Int = timeout

  given Ordering[BusyTimeout] = Ordering.Int
end BusyTimeout

/** Immutable configuration for opening a `SqliteDatabase`.
  *
  * Requires an explicit `EventClock` so event and checkpoint timestamps remain deterministic and
  * testable.
  */
final case class SqliteConfig private (
    storage: SqliteStorage,
    busyTimeout: BusyTimeout,
    clock: EventClock
):
  /** Returns a new `SqliteConfig` with `busyTimeout` replaced, leaving `this` unchanged. */
  def withBusyTimeout(timeout: BusyTimeout): SqliteConfig =
    new SqliteConfig(storage, timeout, clock)
end SqliteConfig

object SqliteConfig:
  /** Constructs an immutable in-memory SQLite configuration with the default busy timeout (`5000`
    * ms).
    */
  def inMemory(clock: EventClock): SqliteConfig =
    new SqliteConfig(SqliteStorage.Memory, BusyTimeout.default, clock)

  /** Constructs an immutable file-backed SQLite configuration with the default busy timeout (`5000`
    * ms) and `FileJournalMode.Wal` by default.
    */
  def file(
      path: SqliteFilePath,
      clock: EventClock,
      journalMode: FileJournalMode = FileJournalMode.Wal
  ): SqliteConfig =
    new SqliteConfig(SqliteStorage.File(path, journalMode), BusyTimeout.default, clock)
end SqliteConfig
