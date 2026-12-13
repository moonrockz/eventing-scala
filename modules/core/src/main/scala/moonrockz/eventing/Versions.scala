package moonrockz.eventing

import kyo.Maybe
import kyo.Result

/** Identifies which strictly positive numeric primitive failed parsing or overflowed. */
enum NumericKind:
  case StreamVersion, GlobalPosition, SchemaVersion, SnapshotVersion, BatchSize

/** Typed failure returned when a strictly positive numeric primitive receives zero or a negative
  * integer.
  */
final case class NonPositiveError private[eventing] (kind: NumericKind, value: Long)

/** Typed failure returned when advancing a numeric primitive would exceed its maximum value. */
final case class OverflowError private[eventing] (kind: NumericKind)

/** A strictly positive (1 or more) per-stream event version number. */
opaque type StreamVersion = Long

object StreamVersion:
  /** Returns the first valid stream version (`1`). */
  val first: StreamVersion = 1L

  /** Parses a raw `Long` into a `StreamVersion`, rejecting zero and negative values. */
  def parse(raw: Long): Result[NonPositiveError, StreamVersion] =
    if raw <= 0L then Result.fail(NonPositiveError(NumericKind.StreamVersion, raw))
    else Result.succeed(raw)

  extension (version: StreamVersion)
    /** Returns the underlying strictly positive `Long` value. */
    def toLong: Long = version

    /** Returns the next consecutive `StreamVersion`, or `OverflowError` at `Long.MaxValue`. */
    def next: Result[OverflowError, StreamVersion] =
      if version == Long.MaxValue then Result.fail(OverflowError(NumericKind.StreamVersion))
      else Result.succeed(version + 1L)

  /** Orders `StreamVersion` values in ascending numeric order. */
  given Ordering[StreamVersion] = Ordering.Long
end StreamVersion

/** A strictly positive (1 or more) monotonic position in the global event log. */
opaque type GlobalPosition = Long

object GlobalPosition:
  /** Returns the first valid global log position (`1`). */
  val first: GlobalPosition = 1L

  /** Parses a raw `Long` into a `GlobalPosition`, rejecting zero and negative values. */
  def parse(raw: Long): Result[NonPositiveError, GlobalPosition] =
    if raw <= 0L then Result.fail(NonPositiveError(NumericKind.GlobalPosition, raw))
    else Result.succeed(raw)

  extension (position: GlobalPosition)
    /** Returns the underlying strictly positive `Long` value. */
    def toLong: Long = position

    /** Returns the next consecutive `GlobalPosition`, or `OverflowError` at `Long.MaxValue`. */
    def next: Result[OverflowError, GlobalPosition] =
      if position == Long.MaxValue then Result.fail(OverflowError(NumericKind.GlobalPosition))
      else Result.succeed(position + 1L)

  /** Orders `GlobalPosition` values in ascending numeric order. */
  given Ordering[GlobalPosition] = Ordering.Long
end GlobalPosition

/** A strictly positive (1 or more) schema version number for an event or snapshot payload. */
opaque type SchemaVersion = Int

object SchemaVersion:
  /** Returns the first valid schema version (`1`). */
  val first: SchemaVersion = 1

  /** Parses a raw `Int` into a `SchemaVersion`, rejecting zero and negative values. */
  def parse(raw: Int): Result[NonPositiveError, SchemaVersion] =
    if raw <= 0 then Result.fail(NonPositiveError(NumericKind.SchemaVersion, raw.toLong))
    else Result.succeed(raw)

  extension (version: SchemaVersion)
    /** Returns the underlying strictly positive `Int` value. */
    def toInt: Int = version

    /** Returns the next consecutive `SchemaVersion`, or `OverflowError` at `Int.MaxValue`. */
    def next: Result[OverflowError, SchemaVersion] =
      if version == Int.MaxValue then Result.fail(OverflowError(NumericKind.SchemaVersion))
      else Result.succeed(version + 1)

  /** Orders `SchemaVersion` values in ascending numeric order. */
  given Ordering[SchemaVersion] = Ordering.Int
end SchemaVersion

/** A strictly positive (1 or more) monotonic snapshot version number. */
opaque type SnapshotVersion = Long

object SnapshotVersion:
  /** Returns the first valid snapshot version (`1`). */
  val first: SnapshotVersion = 1L

  /** Parses a raw `Long` into a `SnapshotVersion`, rejecting zero and negative values. */
  def parse(raw: Long): Result[NonPositiveError, SnapshotVersion] =
    if raw <= 0L then Result.fail(NonPositiveError(NumericKind.SnapshotVersion, raw))
    else Result.succeed(raw)

  extension (version: SnapshotVersion)
    /** Returns the underlying strictly positive `Long` value. */
    def toLong: Long = version

    /** Returns the next consecutive `SnapshotVersion`, or `OverflowError` at `Long.MaxValue`. */
    def next: Result[OverflowError, SnapshotVersion] =
      if version == Long.MaxValue then Result.fail(OverflowError(NumericKind.SnapshotVersion))
      else Result.succeed(version + 1L)

  /** Orders `SnapshotVersion` values in ascending numeric order. */
  given Ordering[SnapshotVersion] = Ordering.Long
end SnapshotVersion

/** A strictly positive (1 or more) maximum number of events requested in one read batch. */
opaque type BatchSize = Int

object BatchSize:
  /** Returns the smallest valid batch size (`1`). */
  val first: BatchSize = 1

  /** Parses a raw `Int` into a `BatchSize`, rejecting zero and negative values. */
  def parse(raw: Int): Result[NonPositiveError, BatchSize] =
    if raw <= 0 then Result.fail(NonPositiveError(NumericKind.BatchSize, raw.toLong))
    else Result.succeed(raw)

  extension (size: BatchSize)
    /** Returns the underlying strictly positive `Int` value. */
    def toInt: Int = size

    /** Returns the next consecutive `BatchSize`, or `OverflowError` at `Int.MaxValue`. */
    def next: Result[OverflowError, BatchSize] =
      if size == Int.MaxValue then Result.fail(OverflowError(NumericKind.BatchSize))
      else Result.succeed(size + 1)

  /** Orders `BatchSize` values in ascending numeric order. */
  given Ordering[BatchSize] = Ordering.Int
end BatchSize

/** Optimistic concurrency precondition checked when appending events to a stream. */
enum ExpectedVersion:
  /** Matches any stream state, whether absent or existing at any version. */
  case Any

  /** Matches only a stream that does not exist yet. */
  case NoStream

  /** Matches only a stream that already contains at least one event. */
  case StreamExists

  /** Matches only a stream that exists at this exact `StreamVersion`. */
  case Exact(version: StreamVersion)

object ExpectedVersion:
  extension (expected: ExpectedVersion)
    /** Reports whether this `ExpectedVersion` matches an observed stream version (`Maybe.empty`
      * when the stream is absent).
      */
    def matches(current: Maybe[StreamVersion]): Boolean = expected match
      case ExpectedVersion.Any            => true
      case ExpectedVersion.NoStream       => current.isEmpty
      case ExpectedVersion.StreamExists   => current.isDefined
      case ExpectedVersion.Exact(version) => current.contains(version)
end ExpectedVersion
