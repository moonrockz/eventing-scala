package moonrockz.eventing

import kyo.<
import kyo.Clock
import kyo.Instant
import kyo.Sync

/** Explicit clock port supplying `Timestamp` values under Kyo `Sync` without reading ambient system
  * time directly.
  *
  * Named `EventClock` to avoid colliding with `kyo.Clock` when callers import both `kyo.*` and
  * `moonrockz.eventing.*`.
  */
trait EventClock:
  /** Reads the current `Timestamp` from this clock. */
  def now: Timestamp < Sync

object EventClock:
  private val maxTimestamp: Timestamp =
    Timestamp.parse(Long.MaxValue).fold(_ => Timestamp.zero, identity)

  private val maxRepresentableInstant: Instant =
    Instant.fromJava(java.time.Instant.ofEpochMilli(Long.MaxValue))

  /** Constructs an `EventClock` backed by an explicit `Timestamp < Sync` computation. */
  def apply(nowFn: => Timestamp < Sync): EventClock =
    new EventClock:
      def now: Timestamp < Sync = nowFn

  /** Constructs a deterministic `EventClock` that always returns `timestamp`. */
  def fixed(timestamp: Timestamp): EventClock =
    new EventClock:
      def now: Timestamp < Sync = timestamp

  /** An `EventClock` backed by Kyo's scoped `kyo.Clock`.
    *
    * Converts `kyo.Instant` totally without overflow: instants at or before `Instant.Epoch` clamp
    * to `Timestamp.zero`, and instants at or above `Long.MaxValue` epoch milliseconds clamp to
    * `Timestamp(Long.MaxValue)`.
    */
  val fromKyoClock: EventClock =
    new EventClock:
      def now: Timestamp < Sync =
        Clock.now.map(fromInstant)

  private[eventing] def fromInstant(instant: Instant): Timestamp =
    if instant <= Instant.Epoch then Timestamp.zero
    else if instant >= maxRepresentableInstant then maxTimestamp
    else
      val millis = instant.toJava.toEpochMilli
      Timestamp.parse(millis).fold(_ => Timestamp.zero, identity)
end EventClock

/** Explicit identifier generator port supplying `EventId` values under Kyo `Sync` without reading
  * ambient randomness or global mutable state.
  */
trait IdGenerator:
  /** Generates the next `EventId`. */
  def next: EventId < Sync

object IdGenerator:
  /** Constructs an `IdGenerator` backed by an explicit `EventId < Sync` computation. */
  def apply(nextFn: => EventId < Sync): IdGenerator =
    new IdGenerator:
      def next: EventId < Sync = nextFn

  /** Constructs a deterministic `IdGenerator` that always returns `eventId`. */
  def fixed(eventId: EventId): IdGenerator =
    new IdGenerator:
      def next: EventId < Sync = eventId
end IdGenerator
