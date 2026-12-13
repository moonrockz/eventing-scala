package moonrockz.eventing.testing

import kyo.<
import kyo.Abort
import kyo.AtomicLong
import kyo.Result
import kyo.Sync
import moonrockz.eventing.EventClock
import moonrockz.eventing.Timestamp
import moonrockz.eventing.TimestampError

/** Typed failure aborted when stepping a `FakeClock` by an invalid millisecond delta. */
enum FakeClockError:
  /** The supplied millisecond delta is negative; a clock cannot move backward. */
  case NegativeDelta(millis: Long)

  /** Advancing the clock by `deltaMillis` would exceed `Long.MaxValue`. */
  case Overflow(baseMillis: Long, deltaMillis: Long)

/** Deterministic controllable `EventClock` test double backed by Kyo `AtomicLong` that advances
  * only when explicitly stepped.
  */
final case class FakeClock private (private val millisRef: AtomicLong):
  /** Reads the current `Timestamp` held by this `FakeClock`. */
  def now: Timestamp < Sync =
    millisRef.get.map(FakeClock.toTimestamp)

  /** Advances this `FakeClock` forward atomically by `millis` milliseconds and returns the new
    * `Timestamp`.
    *
    * Aborts with `FakeClockError.NegativeDelta` if `millis` is negative, or
    * `FakeClockError.Overflow` if advancing would exceed `Long.MaxValue`.
    */
  def advance(millis: Long): Timestamp < (Sync & Abort[FakeClockError]) =
    if millis < 0L then Abort.fail(FakeClockError.NegativeDelta(millis))
    else
      def loop: Timestamp < (Sync & Abort[FakeClockError]) =
        millisRef.get.flatMap { current =>
          FakeClock.toTimestamp(current).addMillis(millis) match
            case Result.Success(next) =>
              millisRef.compareAndSet(current, next.epochMillis).flatMap { updated =>
                if updated then next
                else loop
              }
            case Result.Failure(TimestampError.Overflow(base, delta)) =>
              Abort.fail(FakeClockError.Overflow(base, delta))
            case Result.Failure(TimestampError.Negative(_)) =>
              Abort.fail(FakeClockError.NegativeDelta(millis))
            case Result.Panic(cause) =>
              Abort.panic(cause)
        }
      loop

  /** Returns an `EventClock` view backed by this `FakeClock`. */
  def clock: EventClock = EventClock(now)
end FakeClock

object FakeClock:
  // Safe total projection: `millisRef` is only initialized from a valid `Timestamp`
  // and only updated with `Timestamp.addMillis` results, so values are always >= 0L.
  private def toTimestamp(ms: Long): Timestamp =
    Timestamp.parse(ms).getOrElse(Timestamp.zero)

  /** Initializes a `FakeClock` starting at `initial`. */
  def init(initial: Timestamp): FakeClock < Sync =
    AtomicLong.init(initial.epochMillis).map(new FakeClock(_))
end FakeClock
