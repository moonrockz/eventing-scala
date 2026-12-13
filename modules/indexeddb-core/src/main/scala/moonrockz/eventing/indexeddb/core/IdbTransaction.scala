package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Timestamp

/** Index name constants on `eventing_events`. */
object IdbIndexNames:
  /** Unique compound index on `["stream_id", "stream_version_key"]`. */
  val byStreamVersion: String = "by_stream_version"

  /** Unique index on `"event_id"`. */
  val byEventId: String = "by_event_id"

  /** Non-unique compound index on `["stream_type", "global_pos_key"]`. */
  val byStreamTypePos: String = "by_stream_type_pos"
end IdbIndexNames

/** Transaction mode passed to `IdbBackend.runTx`. */
enum IdbTxMode:
  case ReadOnly
  case ReadWrite(durability: IdbDurability)

/** Cursor iteration direction matching W3C IndexedDB `"next"` and `"prev"`. */
enum IdbCursorDirection:
  case Next
  case Prev

  /** Returns the W3C IndexedDB cursor direction string. */
  def asString: String =
    this match
      case IdbCursorDirection.Next => "next"
      case IdbCursorDirection.Prev => "prev"
end IdbCursorDirection

/** Typed IndexedDB key value used in `Get`, `GetByIndex`, `ReadCursor`, `Add`, `Put`, and `Delete`.
  *
  * Ordered by W3C IndexedDB key ordering: `Str < Bin < StrBin`, with strings compared by UTF-16
  * code units (`String.compareTo`) and binary keys compared unsigned lexicographically.
  */
enum IdbTxKey:
  case Str(value: String)
  case Bin(bytes: Chunk[Byte])
  case StrBin(prefix: String, bytes: Chunk[Byte])

object IdbTxKey:
  given Ordering[IdbTxKey] = new Ordering[IdbTxKey]:
    def compare(a: IdbTxKey, b: IdbTxKey): Int =
      (a, b) match
        case (IdbTxKey.Str(x), IdbTxKey.Str(y)) =>
          Integer.signum(x.compareTo(y))
        case (IdbTxKey.Bin(x), IdbTxKey.Bin(y)) =>
          IdbKeys.compareKeyBytes(x, y)
        case (IdbTxKey.StrBin(sx, bx), IdbTxKey.StrBin(sy, by)) =>
          val c = Integer.signum(sx.compareTo(sy))
          if c != 0 then c else IdbKeys.compareKeyBytes(bx, by)
        case (IdbTxKey.Str(_), IdbTxKey.Bin(_)) | (IdbTxKey.Str(_), IdbTxKey.StrBin(_, _)) |
            (IdbTxKey.Bin(_), IdbTxKey.StrBin(_, _)) =>
          -1
        case (IdbTxKey.Bin(_), IdbTxKey.Str(_)) | (IdbTxKey.StrBin(_, _), IdbTxKey.Str(_)) |
            (IdbTxKey.StrBin(_, _), IdbTxKey.Bin(_)) =>
          1
end IdbTxKey

/** Typed IndexedDB key range matching W3C `IDBKeyRange`.
  *
  * Uses `sealed trait` rather than `enum` so `Bound` has a private smart constructor
  * (`IdbKeyRange.bound`) that makes reversed bounds (`lower > upper`) and empty-open bounds (`lower ==
  * upper` with `lowerOpen || upperOpen`) unrepresentable.
  */
sealed trait IdbKeyRange:
  /** Returns whether `key` falls within this range under W3C IndexedDB key ordering. */
  def contains(key: IdbTxKey): Boolean =
    val ord = summon[Ordering[IdbTxKey]]
    this match
      case IdbKeyRange.All              => true
      case IdbKeyRange.Only(target)     => ord.compare(key, target) == 0
      case IdbKeyRange.LowerBound(l, o) =>
        val c = ord.compare(key, l)
        if o then c > 0 else c >= 0
      case IdbKeyRange.UpperBound(u, o) =>
        val c = ord.compare(key, u)
        if o then c < 0 else c <= 0
      case IdbKeyRange.Bound(lower, upper, lowerOpen, upperOpen) =>
        val cl = ord.compare(key, lower)
        val cu = ord.compare(key, upper)
        val okLower = if lowerOpen then cl > 0 else cl >= 0
        val okUpper = if upperOpen then cu < 0 else cu <= 0
        okLower && okUpper
end IdbKeyRange

object IdbKeyRange:
  /** Unbounded range matching all keys. */
  case object All extends IdbKeyRange

  /** Exact-match single-key range. */
  final case class Only(key: IdbTxKey) extends IdbKeyRange

  /** Lower-bounded range (`>= key` when `open = false`, `> key` when `open = true`). */
  final case class LowerBound(key: IdbTxKey, open: Boolean) extends IdbKeyRange

  /** Upper-bounded range (`<= key` when `open = false`, `< key` when `open = true`). */
  final case class UpperBound(key: IdbTxKey, open: Boolean) extends IdbKeyRange

  /** Validated closed or half-open interval range (`lower <= upper`, and if `lower == upper` both
    * endpoints are closed).
    */
  final case class Bound private[IdbKeyRange] (
      lower: IdbTxKey,
      upper: IdbTxKey,
      lowerOpen: Boolean,
      upperOpen: Boolean
  ) extends IdbKeyRange

  /** Parses a validated `IdbKeyRange.Bound`, rejecting reversed bounds or equal bounds with an open
    * endpoint (matching W3C `IDBKeyRange.bound` `DataError` rules).
    */
  def bound(
      lower: IdbTxKey,
      upper: IdbTxKey,
      lowerOpen: Boolean = false,
      upperOpen: Boolean = false
  ): Result[IndexedDbCodecError, IdbKeyRange] =
    val c = summon[Ordering[IdbTxKey]].compare(lower, upper)
    if c > 0 then
      Result.fail(IndexedDbCodecError.InvalidKeyRange("lower bound is greater than upper bound"))
    else if c == 0 && (lowerOpen || upperOpen) then
      Result.fail(IndexedDbCodecError.InvalidKeyRange("equal bounds cannot have an open endpoint"))
    else Result.succeed(new Bound(lower, upper, lowerOpen, upperOpen))
end IdbKeyRange

/** Typed record persisted inside an IndexedDB object store. */
enum IdbRecord:
  case Event(record: IdbEventRecord)
  case Checkpoint(record: IdbCheckpointRecord)
  case Snapshot(record: IdbSnapshotRecord)
  case Projection(value: IdbProjectionValue)
  case SchemaMeta(version: Int)

/** Single primitive IndexedDB request submitted sequentially inside an active transaction step.
  *
  * `Add` enforces insert-only semantics (used for append-only `eventing_events`), whereas `Put`
  * performs upsert semantics (used for checkpoints, snapshots, projection read models, and schema
  * metadata).
  */
enum IdbTxRequest:
  case Get(store: String, key: IdbTxKey)
  case GetByIndex(store: String, index: String, key: IdbTxKey)
  case ReadCursor(
      store: String,
      index: Maybe[String],
      range: IdbKeyRange,
      direction: IdbCursorDirection,
      limit: Maybe[Int]
  )
  case Add(store: String, key: Maybe[IdbTxKey], value: IdbRecord)
  case Put(store: String, key: Maybe[IdbTxKey], value: IdbRecord)
  case Delete(store: String, key: IdbTxKey)

/** Response matching one `IdbTxRequest` in exact sequential order. */
enum IdbTxResponse:
  case Record(value: Maybe[IdbRecord])
  case Records(values: Chunk[IdbRecord])
  case Written

/** Pure synchronous state-machine step for an IndexedDB transaction returning typed result `A`.
  *
  * Requests inside `Batch` execute strictly sequentially on both `InMemoryIdbBackend` and
  * `BrowserIdbBackend`. `SampleClock` evaluates an explicit `EventClock` only after transaction
  * admission. Errors are returned via `Abort(err)` rather than thrown exceptions.
  */
enum IdbTxStep[+A]:
  case Batch(requests: Chunk[IdbTxRequest], next: Chunk[IdbTxResponse] => IdbTxStep[A])
  case SampleClock(clock: EventClock, next: Timestamp => IdbTxStep[A])
  case Complete(value: A)
  case Abort(error: EventStoreError)

/** Low-level IndexedDB transaction interpreter port shared by `InMemoryIdbBackend` (JVM, Scala.js,
  * Scala Native) and `BrowserIdbBackend` (Scala.js).
  */
trait IdbBackend:
  /** Executes one pure `IdbTxStep[A]` program atomically inside a single transaction scoped to
    * `stores` with `mode`.
    */
  def runTx[A](
      stores: Chunk[String],
      mode: IdbTxMode
  )(start: () => IdbTxStep[A]): A < (Async & Abort[EventStoreError])

  /** Returns whether this backend handle is closed. */
  def isClosed: Boolean < Sync

  /** Returns the first close reason recorded for this backend, or `Maybe.empty` while open. */
  def closeReason: Maybe[IndexedDbCloseReason] < Sync

  /** Closes this backend idempotently with `IndexedDbCloseReason.Explicit`. */
  def close: Unit < Sync
end IdbBackend
