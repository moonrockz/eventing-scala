package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Parse failure returned when constructing `PgXid8` or `PgTxSnapshot`. */
enum PgSnapshotError derives CanEqual:
  case InvalidXid8(input: String)
  case ZeroXid8
  case XminExceedsXmax(xmin: PgXid8, xmax: PgXid8)
end PgSnapshotError

/** An unsigned 64-bit PostgreSQL transaction ID (`xid8`, strictly non-zero `1 .. 2^64 - 1`).
  *
  * Stored as a signed 64-bit bit pattern (`Long`) and compared exclusively with unsigned 64-bit
  * ordering (`java.lang.Long.compareUnsigned`) across JVM, Scala.js, and Scala Native.
  */
final case class PgXid8 private (bits: Long) derives CanEqual:
  /** Returns unsigned decimal text of this `xid8`. */
  def asString: String = java.lang.Long.toUnsignedString(bits)

  /** Unsigned comparison against `other`. */
  def compareTo(other: PgXid8): Int = java.lang.Long.compareUnsigned(bits, other.bits)

  /** Unsigned 64-bit `>=` comparison matching PostgreSQL `xid8`. */
  def >=(other: PgXid8): Boolean = compareTo(other) >= 0

  /** Unsigned 64-bit `>` comparison matching PostgreSQL `xid8`. */
  def >(other: PgXid8): Boolean = compareTo(other) > 0

  /** Unsigned 64-bit `<=` comparison matching PostgreSQL `xid8`. */
  def <=(other: PgXid8): Boolean = compareTo(other) <= 0

  /** Unsigned 64-bit `<` comparison matching PostgreSQL `xid8`. */
  def <(other: PgXid8): Boolean = compareTo(other) < 0

  override def toString: String = asString
end PgXid8

object PgXid8:
  private val maxUnsignedDiv10: Long = java.lang.Long.divideUnsigned(-1L, 10L)
  private val maxUnsignedMod10: Int = java.lang.Long.remainderUnsigned(-1L, 10L).toInt

  /** Constructs a `PgXid8` from a non-zero unsigned 64-bit bit pattern. */
  def fromUnsignedLong(bits: Long): Result[PgSnapshotError, PgXid8] =
    if bits == 0L then Result.fail(PgSnapshotError.ZeroXid8)
    else Result.succeed(new PgXid8(bits))

  /** Parses an unsigned decimal PostgreSQL `xid8::text` string, rejecting `0`, signs, whitespace,
    * non-digits, and overflow past `2^64 - 1` (`18446744073709551615`).
    */
  def parse(raw: String): Result[PgSnapshotError, PgXid8] =
    val len = raw.length
    if len == 0 then Result.fail(PgSnapshotError.InvalidXid8(raw))
    else
      @tailrec
      def loop(idx: Int, acc: Long): Result[PgSnapshotError, Long] =
        if idx >= len then Result.succeed(acc)
        else
          val ch = raw.charAt(idx)
          if ch < '0' || ch > '9' then Result.fail(PgSnapshotError.InvalidXid8(raw))
          else
            val digit = ch - '0'
            val cmp = java.lang.Long.compareUnsigned(acc, maxUnsignedDiv10)
            if cmp > 0 || (cmp == 0 && digit > maxUnsignedMod10) then
              Result.fail(PgSnapshotError.InvalidXid8(raw))
            else loop(idx + 1, acc * 10L + digit.toLong)

      loop(0, 0L).flatMap { bits =>
        if bits == 0L then Result.fail(PgSnapshotError.ZeroXid8)
        else Result.succeed(new PgXid8(bits))
      }

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(raw: String): Result[PgSnapshotError, PgXid8] = parse(raw)

  given Ordering[PgXid8] = (a, b) => a.compareTo(b)
end PgXid8

/** A validated PostgreSQL MVCC transaction snapshot (`xmin <= xmax`, unsigned 64-bit). */
final case class PgTxSnapshot private (xmin: PgXid8, xmax: PgXid8) derives CanEqual:
  /** Returns `true` iff `this.xmin >= fenceXid`, proving that every transaction whose XID was
    * strictly less than `fenceXid` (reserved via `pg_current_xact_id()` AFTER observing a gap) has
    * either committed or rolled back.
    */
  def provesCompleted(fenceXid: PgXid8): Boolean = xmin >= fenceXid
end PgTxSnapshot

object PgTxSnapshot:
  /** Parses `xmin` and `xmax` enforcing `xmin <= xmax` (unsigned 64-bit). */
  def parse(xmin: PgXid8, xmax: PgXid8): Result[PgSnapshotError, PgTxSnapshot] =
    if xmin > xmax then Result.fail(PgSnapshotError.XminExceedsXmax(xmin, xmax))
    else Result.succeed(new PgTxSnapshot(xmin, xmax))

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(xmin: PgXid8, xmax: PgXid8): Result[PgSnapshotError, PgTxSnapshot] =
    parse(xmin, xmax)
end PgTxSnapshot

/** An unresolved `BIGSERIAL` sequence gap currently holding the projection checkpoint.
  *
  * `fenceXid` is `Maybe.Present(xid)` once a fresh reader `pg_current_xact_id()` has been reserved
  * strictly AFTER the gap was observed, or `Maybe.Absent` if the gap was recorded without a fresh
  * reader fence (in which case the tracker holds indefinitely and refuses to prove completion until
  * a fresh fence is supplied and a later snapshot satisfies `pg_snapshot_xmin >= fenceXid`).
  * Because every writer executes `PERFORM pg_current_xact_id()` before allocating a `BIGSERIAL`
  * (`CACHE 1`) sequence value, any writer holding a missing sequence number has `writerXid <
  * fenceXid`, proving the gap permanent even when writer XID order was reversed relative to
  * sequence order.
  */
final case class PendingGap(
    missingFrom: GlobalPosition,
    observedAt: Timestamp,
    fenceXid: Maybe[PgXid8]
) derives CanEqual

/** Summary of a permanent `BIGSERIAL` gap skipped only after PostgreSQL MVCC snapshot completion
  * proof (`pg_snapshot_xmin >= fenceXid`).
  */
final case class SkippedGap(
    fromPosition: GlobalPosition,
    toPosition: GlobalPosition,
    skippedCount: Long,
    provenByXmin: PgXid8
) derives CanEqual

/** Status reported by `SequenceGapTracker.advance` and `GapAwareCatchUp`. */
enum CatchUpStatus derives CanEqual:
  case CaughtUp
  case HoldingGap(pending: PendingGap)
  case WaitingForActiveWriters(pending: PendingGap, elapsedMillis: Long)
  case AdvancedPastPermanentGap(skipped: SkippedGap)
end CatchUpStatus

/** Pure outcome of one `SequenceGapTracker.advance` step. */
final case class GapStepResult(
    deliverable: Chunk[StoredEvent[Payload]],
    nextCheckpoint: Maybe[GlobalPosition],
    status: CatchUpStatus,
    tracker: SequenceGapTracker
) derives CanEqual

/** Pure immutable sequence-gap watermark tracker matching `moonrockz/eventing` `v0.5.0` bounds with
  * the fresh reader XID fence (`pg_snapshot_xmin >= fenceXid`) safety proof.
  *
  * Tracks a single pending gap and durable checkpoint, takes explicit `now: Timestamp`, stops
  * safely at `Long.MaxValue`, clamps backwards elapsed time to `0`, and ignores rows at or below
  * the current checkpoint.
  */
final case class SequenceGapTracker private (
    policy: GapPolicy,
    lastCheckpoint: Maybe[GlobalPosition],
    pendingGap: Maybe[PendingGap]
) derives CanEqual:

  /** Returns the next contiguous `GlobalPosition` expected after `lastCheckpoint`, or `Maybe.empty`
    * when `lastCheckpoint` is already at `Long.MaxValue`.
    */
  def expectedNextPosition: Maybe[GlobalPosition] =
    lastCheckpoint match
      case Maybe.Absent     => Maybe.Present(GlobalPosition.first)
      case Maybe.Present(p) => p.next.value

  /** Advances the tracker against a batch of global-log events (ordered ascending by
    * `globalPosition`), an MVCC snapshot captured in the same SQL statement, an optional fresh
    * reader `fenceXid` (reserved via `pg_current_xact_id()` when a gap is newly observed), and an
    * explicit `now: Timestamp`.
    */
  def advance(
      batch: Chunk[StoredEvent[Payload]],
      snapshot: PgTxSnapshot,
      fenceXid: Maybe[PgXid8],
      now: Timestamp
  ): GapStepResult =
    // Ignore any events at or below the current durable checkpoint.
    val unread = lastCheckpoint match
      case Maybe.Absent      => batch
      case Maybe.Present(cp) =>
        batch.filter(_.globalPosition.toLong > cp.toLong)

    expectedNextPosition match
      case Maybe.Absent =>
        // Already at Long.MaxValue; cannot advance further without overflow.
        GapStepResult(
          deliverable = Chunk.empty,
          nextCheckpoint = lastCheckpoint,
          status = CatchUpStatus.CaughtUp,
          tracker = copy(pendingGap = Maybe.empty)
        )
      case Maybe.Present(expected) =>
        if unread.isEmpty then
          // No visible events above checkpoint; clear any stale pending gap (nothing beyond it).
          GapStepResult(
            deliverable = Chunk.empty,
            nextCheckpoint = lastCheckpoint,
            status = CatchUpStatus.CaughtUp,
            tracker = copy(pendingGap = Maybe.empty)
          )
        else
          val firstPos = unread(0).globalPosition
          if firstPos == expected then
            val (prefix, nextCp, remainder) = collectContiguous(unread, expected)
            val updatedBase = copy(lastCheckpoint = Maybe.Present(nextCp), pendingGap = Maybe.empty)
            if remainder.isEmpty then
              GapStepResult(
                deliverable = prefix,
                nextCheckpoint = Maybe.Present(nextCp),
                status = CatchUpStatus.CaughtUp,
                tracker = updatedBase
              )
            else
              // A new gap starts immediately after the delivered contiguous prefix.
              updatedBase.expectedNextPosition match
                case Maybe.Absent =>
                  GapStepResult(
                    deliverable = prefix,
                    nextCheckpoint = Maybe.Present(nextCp),
                    status = CatchUpStatus.CaughtUp,
                    tracker = updatedBase
                  )
                case Maybe.Present(gapStart) =>
                  val gap =
                    PendingGap(missingFrom = gapStart, observedAt = now, fenceXid = fenceXid)
                  GapStepResult(
                    deliverable = prefix,
                    nextCheckpoint = Maybe.Present(nextCp),
                    status = CatchUpStatus.HoldingGap(gap),
                    tracker = updatedBase.copy(pendingGap = Maybe.Present(gap))
                  )
          else
            // First unread event jumps ahead of `expected`: a gap exists at `expected .. firstPos - 1`.
            pendingGap match
              case Maybe.Present(existing) if existing.missingFrom == expected =>
                existing.fenceXid match
                  case Maybe.Present(fence) if snapshot.provesCompleted(fence) =>
                    // Proven permanent gap: advance past `expected .. firstPos - 1` and deliver the
                    // contiguous run starting at `firstPos`.
                    val (delivered, nextCp, _) = collectContiguous(unread, firstPos)
                    val toPos = GlobalPosition
                      .parse(firstPos.toLong - 1L)
                      .getOrElse(expected)
                    val skippedCount = firstPos.toLong - expected.toLong
                    val skipped = SkippedGap(
                      fromPosition = expected,
                      toPosition = toPos,
                      skippedCount = skippedCount,
                      provenByXmin = snapshot.xmin
                    )
                    val nextTracker = copy(
                      lastCheckpoint = Maybe.Present(nextCp),
                      pendingGap = Maybe.empty
                    )
                    GapStepResult(
                      deliverable = delivered,
                      nextCheckpoint = Maybe.Present(nextCp),
                      status = CatchUpStatus.AdvancedPastPermanentGap(skipped),
                      tracker = nextTracker
                    )
                  case existingFence =>
                    // Either no fresh reader fence has been supplied yet (never substitute
                    // `snapshot.xmax`, which can skip a reversed-XID uncommitted writer) or a
                    // writer with XID < fenceXid may still be active. Attach a newly supplied
                    // fence if previously absent and hold checkpoint until a later snapshot proves
                    // completion, clamping backwards elapsed time to 0.
                    val updatedPending = existingFence match
                      case Maybe.Absent     => existing.copy(fenceXid = fenceXid)
                      case Maybe.Present(_) => existing
                    val updatedTracker =
                      if updatedPending == existing then this
                      else copy(pendingGap = Maybe.Present(updatedPending))
                    val rawElapsed = now.epochMillis - updatedPending.observedAt.epochMillis
                    val elapsed = if rawElapsed < 0L then 0L else rawElapsed
                    val status =
                      if elapsed >= policy.stallWarningThreshold.millis then
                        CatchUpStatus.WaitingForActiveWriters(updatedPending, elapsed)
                      else CatchUpStatus.HoldingGap(updatedPending)
                    GapStepResult(
                      deliverable = Chunk.empty,
                      nextCheckpoint = lastCheckpoint,
                      status = status,
                      tracker = updatedTracker
                    )
              case _ =>
                val gap = PendingGap(missingFrom = expected, observedAt = now, fenceXid = fenceXid)
                GapStepResult(
                  deliverable = Chunk.empty,
                  nextCheckpoint = lastCheckpoint,
                  status = CatchUpStatus.HoldingGap(gap),
                  tracker = copy(pendingGap = Maybe.Present(gap))
                )

  /** Collects the maximal contiguous prefix starting at `startPos` without overflowing
    * `Long.MaxValue`.
    */
  private def collectContiguous(
      events: Chunk[StoredEvent[Payload]],
      startPos: GlobalPosition
  ): (Chunk[StoredEvent[Payload]], GlobalPosition, Chunk[StoredEvent[Payload]]) =
    val n = events.length
    @tailrec
    def loop(
        idx: Int,
        expectedOpt: Maybe[GlobalPosition],
        lastMatched: GlobalPosition,
        acc: List[StoredEvent[Payload]]
    ): (Chunk[StoredEvent[Payload]], GlobalPosition, Chunk[StoredEvent[Payload]]) =
      if idx >= n then (Chunk.from(acc.reverse), lastMatched, Chunk.empty)
      else
        expectedOpt match
          case Maybe.Absent =>
            (Chunk.from(acc.reverse), lastMatched, events.drop(idx))
          case Maybe.Present(exp) =>
            val ev = events(idx)
            if ev.globalPosition == exp then
              val nextExp = exp.next.value
              loop(idx + 1, nextExp, exp, ev :: acc)
            else (Chunk.from(acc.reverse), lastMatched, events.drop(idx))

    loop(0, Maybe.Present(startPos), startPos, Nil)
end SequenceGapTracker

object SequenceGapTracker:
  /** Constructs a `SequenceGapTracker` initialized at `lastCheckpoint` with no pending gap. */
  def apply(
      policy: GapPolicy = GapPolicy.default,
      lastCheckpoint: Maybe[GlobalPosition] = Maybe.empty
  ): SequenceGapTracker =
    new SequenceGapTracker(
      policy = policy,
      lastCheckpoint = lastCheckpoint,
      pendingGap = Maybe.empty
    )
end SequenceGapTracker
