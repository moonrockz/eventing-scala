package moonrockz.eventing

import kyo.Result

/** Typed failure returned when constructing or shifting a `Timestamp` goes out of range. */
enum TimestampError:
  /** The resulting epoch milliseconds value is negative. */
  case Negative(epochMillis: Long)

  /** Adding `deltaMillis` to `baseMillis` exceeds `Long.MaxValue`. */
  case Overflow(baseMillis: Long, deltaMillis: Long)

/** A non-negative instant measured in milliseconds since the Unix epoch. */
opaque type Timestamp = Long

object Timestamp:
  /** Returns the Unix epoch timestamp (`0` milliseconds). */
  val zero: Timestamp = 0L

  /** Parses a non-negative `Long` epoch millisecond value into a `Timestamp`. */
  def parse(epochMillis: Long): Result[TimestampError, Timestamp] =
    if epochMillis < 0L then Result.fail(TimestampError.Negative(epochMillis))
    else Result.succeed(epochMillis)

  extension (timestamp: Timestamp)
    /** Returns the epoch millisecond value of this `Timestamp`. */
    def epochMillis: Long = timestamp

    /** Returns a new `Timestamp` shifted by `deltaMillis`, or `TimestampError` on overflow or a
      * negative result.
      */
    def addMillis(deltaMillis: Long): Result[TimestampError, Timestamp] =
      if deltaMillis > 0L && timestamp > Long.MaxValue - deltaMillis then
        Result.fail(TimestampError.Overflow(timestamp, deltaMillis))
      else
        val shifted = timestamp + deltaMillis
        if shifted < 0L then Result.fail(TimestampError.Negative(shifted))
        else Result.succeed(shifted)

  /** Orders `Timestamp` values by ascending epoch milliseconds. */
  given Ordering[Timestamp] = Ordering.Long
end Timestamp
