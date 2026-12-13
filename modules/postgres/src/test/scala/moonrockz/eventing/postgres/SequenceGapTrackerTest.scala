package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventType
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp

class SequenceGapTrackerTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  private def mkEvent(seq: Long): StoredEvent[Payload] =
    StoredEvent(
      eventId = unwrap(EventId.parse(s"ev-$seq")),
      streamId = unwrap(StreamId.parse("acc-1")),
      streamType = Maybe.empty,
      streamVersion = unwrap(StreamVersion.parse(seq)),
      globalPosition = unwrap(GlobalPosition.parse(seq)),
      eventType = unwrap(EventType.parse("Deposited")),
      schemaVersion = SchemaVersion.first,
      recordedAt = unwrap(Timestamp.parse(1_000L)),
      metadata = EventMetadata.empty,
      data = Payload.Json(Structure.Value.Integer(seq))
    )

  "PgXid8 and PgTxSnapshot" - {
    "parses and compares full unsigned 64-bit xid8 values up to 2^64 - 1" in {
      assert(PgXid8.parse("0") == Result.Failure(PgSnapshotError.ZeroXid8))
      assert(PgXid8.parse("") == Result.Failure(PgSnapshotError.InvalidXid8("")))
      assert(PgXid8.parse("-1") == Result.Failure(PgSnapshotError.InvalidXid8("-1")))
      assert(PgXid8.parse(" 5") == Result.Failure(PgSnapshotError.InvalidXid8(" 5")))
      assert(
        PgXid8.parse("18446744073709551616") == Result.Failure(
          PgSnapshotError.InvalidXid8("18446744073709551616")
        )
      )

      val lo = unwrap(PgXid8.parse("9223372036854775807"))
      val hi = unwrap(PgXid8.parse("9223372036854775808"))
      val max = unwrap(PgXid8.parse("18446744073709551615"))
      assert(lo < hi && hi < max)
      assert(max.asString == "18446744073709551615")

      assert(PgTxSnapshot.parse(hi, lo) == Result.Failure(PgSnapshotError.XminExceedsXmax(hi, lo)))
      val snap = unwrap(PgTxSnapshot.parse(lo, max))
      assert(snap.provesCompleted(lo))
      assert(!snap.provesCompleted(hi))
    }
  }

  "SequenceGapTracker" - {
    "holds reversed-XID uncommitted writer via fresh reader fenceXid (MVCC regression)" in {
      // Exact reproduced counterexample:
      // Writer B (xid 732) committed seq=2; Writer A (xid 733) still holds seq=1.
      // PostgreSQL pg_current_snapshot() reports xmin=733, xmax=733 while A is open.
      // Reader reserves fresh fenceXid=734 after observing seq=2 -> must NOT skip seq=1.
      val x733 = unwrap(PgXid8.parse("733"))
      val x734 = unwrap(PgXid8.parse("734"))
      val x735 = unwrap(PgXid8.parse("735"))
      val snapOpen = unwrap(PgTxSnapshot.parse(x733, x733))
      val policy = GapPolicy(stallWarningThreshold = unwrap(DurationMillis.parse(5_000L)))
      val t0 = SequenceGapTracker(policy = policy)
      val batchOnly2 = Chunk(mkEvent(2L))

      val step1 =
        t0.advance(batchOnly2, snapOpen, Maybe.Present(x734), unwrap(Timestamp.parse(1_000L)))
      assert(step1.deliverable.isEmpty)
      assert(step1.nextCheckpoint.isEmpty)
      assert(
        step1.status == CatchUpStatus.HoldingGap(
          PendingGap(GlobalPosition.first, unwrap(Timestamp.parse(1_000L)), Maybe.Present(x734))
        )
      )

      // Second poll still observes (733, 733) well past stallWarningThreshold: MUST still hold!
      val step2 =
        step1.tracker.advance(batchOnly2, snapOpen, Maybe.empty, unwrap(Timestamp.parse(20_000L)))
      assert(step2.deliverable.isEmpty)
      assert(step2.nextCheckpoint.isEmpty)
      step2.status match
        case CatchUpStatus.WaitingForActiveWriters(pending, elapsed) =>
          assert(pending.fenceXid == Maybe.Present(x734))
          assert(elapsed == 19_000L)
        case other => assert(false, s"expected WaitingForActiveWriters, got $other")

      // When Writer A finally commits seq=1, both 1 and 2 deliver in strict order.
      val batch12 = Chunk(mkEvent(1L), mkEvent(2L))
      val step3 =
        step2.tracker.advance(
          batch12,
          unwrap(PgTxSnapshot.parse(x735, x735)),
          Maybe.empty,
          unwrap(Timestamp.parse(21_000L))
        )
      assert(step3.deliverable.map(_.globalPosition.toLong) == Chunk(1L, 2L))
      assert(step3.nextCheckpoint == Maybe.Present(unwrap(GlobalPosition.parse(2L))))
      assert(step3.status == CatchUpStatus.CaughtUp)

      // Conversely, if Writer A rolled back and xmin advances to >= 734, gap is proven permanent.
      val stepSkip = step2.tracker.advance(
        batchOnly2,
        unwrap(PgTxSnapshot.parse(x734, x735)),
        Maybe.empty,
        unwrap(Timestamp.parse(21_000L))
      )
      assert(stepSkip.deliverable.map(_.globalPosition.toLong) == Chunk(2L))
      assert(stepSkip.nextCheckpoint == Maybe.Present(unwrap(GlobalPosition.parse(2L))))
      assert(
        stepSkip.status == CatchUpStatus.AdvancedPastPermanentGap(
          SkippedGap(
            fromPosition = GlobalPosition.first,
            toPosition = GlobalPosition.first,
            skippedCount = 1L,
            provenByXmin = x734
          )
        )
      )
    }

    "clamps backwards elapsed time to 0, ignores rows <= checkpoint, and stops at Long.MaxValue" in {
      val x10 = unwrap(PgXid8.parse("10"))
      val x11 = unwrap(PgXid8.parse("11"))
      val snap = unwrap(PgTxSnapshot.parse(x10, x10))
      val cp2 = unwrap(GlobalPosition.parse(2L))
      val tracker = SequenceGapTracker(
        policy = GapPolicy(stallWarningThreshold = unwrap(DurationMillis.parse(1_000L))),
        lastCheckpoint = Maybe.Present(cp2)
      )

      // Rows <= checkpoint (1, 2) are ignored; seq 4 opens a gap at 3.
      val s1 = tracker.advance(
        Chunk(mkEvent(1L), mkEvent(2L), mkEvent(4L)),
        snap,
        Maybe.Present(x11),
        unwrap(Timestamp.parse(10_000L))
      )
      assert(s1.deliverable.isEmpty)
      assert(s1.nextCheckpoint == Maybe.Present(cp2))

      // Backwards timestamp (5_000 < 10_000) clamps elapsed time to 0 and stays HoldingGap.
      val s2 = s1.tracker.advance(
        Chunk(mkEvent(4L)),
        snap,
        Maybe.empty,
        unwrap(Timestamp.parse(5_000L))
      )
      assert(s2.status.isInstanceOf[CatchUpStatus.HoldingGap])

      // Long.MaxValue checkpoint stops cleanly without overflow.
      val maxCp = unwrap(GlobalPosition.parse(Long.MaxValue))
      val maxTracker = SequenceGapTracker(lastCheckpoint = Maybe.Present(maxCp))
      val sMax = maxTracker.advance(Chunk.empty, snap, Maybe.empty, unwrap(Timestamp.parse(1_000L)))
      assert(sMax.status == CatchUpStatus.CaughtUp)
      assert(sMax.nextCheckpoint == Maybe.Present(maxCp))

      // Contiguous prefix [1, 2] followed by internal gap before 4 delivers [1, 2], checkpoints 2, and opens gap at 3.
      val fresh = SequenceGapTracker(policy = GapPolicy.default)
      val prefixStep = fresh.advance(
        Chunk(mkEvent(1L), mkEvent(2L), mkEvent(4L)),
        snap,
        Maybe.Present(x11),
        unwrap(Timestamp.parse(2_000L))
      )
      assert(prefixStep.deliverable.map(_.globalPosition.toLong) == Chunk(1L, 2L))
      assert(prefixStep.nextCheckpoint == Maybe.Present(cp2))
      assert(
        prefixStep.status == CatchUpStatus.HoldingGap(
          PendingGap(
            unwrap(GlobalPosition.parse(3L)),
            unwrap(Timestamp.parse(2_000L)),
            Maybe.Present(x11)
          )
        )
      )

      // Contiguous delivery reaching Long.MaxValue inside a batch finishes cleanly without overflow.
      val preMaxCp = unwrap(GlobalPosition.parse(Long.MaxValue - 2L))
      val nearMaxTracker = SequenceGapTracker(lastCheckpoint = Maybe.Present(preMaxCp))
      val nearMaxStep = nearMaxTracker.advance(
        Chunk(mkEvent(Long.MaxValue - 1L), mkEvent(Long.MaxValue)),
        snap,
        Maybe.empty,
        unwrap(Timestamp.parse(3_000L))
      )
      assert(
        nearMaxStep.deliverable.map(_.globalPosition.toLong) ==
          Chunk(Long.MaxValue - 1L, Long.MaxValue)
      )
      assert(nearMaxStep.nextCheckpoint == Maybe.Present(maxCp))
      assert(nearMaxStep.status == CatchUpStatus.CaughtUp)
    }

    "never substitutes snapshot.xmax when fenceXid is absent on initial or internal gaps" in {
      val x733 = unwrap(PgXid8.parse("733"))
      val x734 = unwrap(PgXid8.parse("734"))
      val x999 = unwrap(PgXid8.parse("999"))
      val snapOpen = unwrap(PgTxSnapshot.parse(x733, x733))
      val snapLater = unwrap(PgTxSnapshot.parse(x999, x999))
      val policy = GapPolicy(stallWarningThreshold = unwrap(DurationMillis.parse(5_000L)))

      // 1. Initial-gap path with fenceXid = Maybe.empty must stay unfenced and never skip.
      val t0 = SequenceGapTracker(policy = policy)
      val batchOnly2 = Chunk(mkEvent(2L))
      val s1 = t0.advance(batchOnly2, snapOpen, Maybe.empty, unwrap(Timestamp.parse(1_000L)))
      assert(s1.deliverable.isEmpty)
      assert(s1.nextCheckpoint.isEmpty)
      assert(
        s1.status == CatchUpStatus.HoldingGap(
          PendingGap(GlobalPosition.first, unwrap(Timestamp.parse(1_000L)), Maybe.empty)
        )
      )

      // Identical snapshot (733, 733) AND even far-future snapshot (999, 999) MUST NOT skip without a fence.
      val s2 = s1.tracker.advance(
        batchOnly2,
        snapOpen,
        Maybe.empty,
        unwrap(Timestamp.parse(20_000L))
      )
      assert(s2.deliverable.isEmpty)
      assert(s2.nextCheckpoint.isEmpty)
      s2.status match
        case CatchUpStatus.WaitingForActiveWriters(pending, elapsed) =>
          assert(pending.fenceXid.isEmpty)
          assert(elapsed == 19_000L)
        case other => assert(false, s"expected WaitingForActiveWriters, got $other")

      val s3 = s2.tracker.advance(
        batchOnly2,
        snapLater,
        Maybe.empty,
        unwrap(Timestamp.parse(30_000L))
      )
      assert(s3.deliverable.isEmpty)
      assert(s3.nextCheckpoint.isEmpty)
      assert(s3.status.isInstanceOf[CatchUpStatus.WaitingForActiveWriters])

      // Attaching a fresh fenceXid on a later poll records the fence and still holds on that poll;
      // only a strictly subsequent snapshot with xmin >= fenceXid proves the gap permanent.
      val s4 = s3.tracker.advance(
        batchOnly2,
        snapOpen,
        Maybe.Present(x734),
        unwrap(Timestamp.parse(31_000L))
      )
      assert(s4.deliverable.isEmpty)
      assert(s4.nextCheckpoint.isEmpty)
      s4.status match
        case CatchUpStatus.WaitingForActiveWriters(pending, _) =>
          assert(pending.fenceXid == Maybe.Present(x734))
        case other => assert(false, s"expected WaitingForActiveWriters, got $other")

      val s5 = s4.tracker.advance(
        batchOnly2,
        unwrap(PgTxSnapshot.parse(x734, x734)),
        Maybe.empty,
        unwrap(Timestamp.parse(32_000L))
      )
      assert(s5.deliverable.map(_.globalPosition.toLong) == Chunk(2L))
      assert(s5.nextCheckpoint == Maybe.Present(unwrap(GlobalPosition.parse(2L))))
      assert(s5.status.isInstanceOf[CatchUpStatus.AdvancedPastPermanentGap])

      // 2. Internal-gap path (contiguous prefix [1] followed by gap before [3]) with fenceXid = Maybe.empty
      // delivers [1], records unfenced gap at 2, and never skips on subsequent unfenced polls.
      val internal1 = t0.advance(
        Chunk(mkEvent(1L), mkEvent(3L)),
        snapOpen,
        Maybe.empty,
        unwrap(Timestamp.parse(1_000L))
      )
      assert(internal1.deliverable.map(_.globalPosition.toLong) == Chunk(1L))
      assert(internal1.nextCheckpoint == Maybe.Present(GlobalPosition.first))
      assert(
        internal1.status == CatchUpStatus.HoldingGap(
          PendingGap(unwrap(GlobalPosition.parse(2L)), unwrap(Timestamp.parse(1_000L)), Maybe.empty)
        )
      )

      val internal2 = internal1.tracker.advance(
        Chunk(mkEvent(3L)),
        snapLater,
        Maybe.empty,
        unwrap(Timestamp.parse(50_000L))
      )
      assert(internal2.deliverable.isEmpty)
      assert(internal2.nextCheckpoint == Maybe.Present(GlobalPosition.first))
      assert(internal2.status.isInstanceOf[CatchUpStatus.WaitingForActiveWriters])
    }
  }
end SequenceGapTrackerTest
