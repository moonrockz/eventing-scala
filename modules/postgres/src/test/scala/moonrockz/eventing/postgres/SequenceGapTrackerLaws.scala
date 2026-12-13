package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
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

class SequenceGapTrackerLaws extends PropertyTest[Any]:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private def mkEvent(seq: Long): StoredEvent[Payload] =
    StoredEvent(
      eventId = unwrap(EventId.parse(s"ev-$seq")),
      streamId = unwrap(StreamId.parse("acc-1")),
      streamType = Maybe.empty,
      streamVersion = unwrap(StreamVersion.parse(seq)),
      globalPosition = unwrap(GlobalPosition.parse(seq)),
      eventType = unwrap(EventType.parse("Evt")),
      schemaVersion = SchemaVersion.first,
      recordedAt = unwrap(Timestamp.parse(1_000L)),
      metadata = EventMetadata.empty,
      data = Payload.Json(Structure.Value.Integer(seq))
    )

  "PgXid8 and SequenceGapTracker laws" - {
    "round-trips any non-zero unsigned 64-bit PgXid8 through decimal text and preserves unsigned order" - {
      forAll(Gen.long, Gen.long) { (aRaw, bRaw) =>
        val aBits = if aRaw == 0L then 1L else aRaw
        val bBits = if bRaw == 0L then 1L else bRaw
        val a = unwrap(PgXid8.fromUnsignedLong(aBits))
        val b = unwrap(PgXid8.fromUnsignedLong(bBits))
        assert(PgXid8.parse(a.asString) == Result.Success(a))
        assert(
          math.signum(a.compareTo(b)) == math.signum(java.lang.Long.compareUnsigned(aBits, bBits))
        )
      }
    }

    "delivers contiguous batches completely and advances checkpoint to the last position" - {
      forAll(genIntRange(1, 20)) { count =>
        val batch = Chunk.from((1 to count).map(i => mkEvent(i.toLong)))
        val x1 = unwrap(PgXid8.parse("1"))
        val snap = unwrap(PgTxSnapshot.parse(x1, x1))
        val step =
          SequenceGapTracker().advance(batch, snap, Maybe.empty, unwrap(Timestamp.parse(1_000L)))
        assert(step.deliverable.length == count)
        assert(step.nextCheckpoint == Maybe.Present(unwrap(GlobalPosition.parse(count.toLong))))
        assert(step.status == CatchUpStatus.CaughtUp)
      }
    }

    "never skips an unresolved gap while xmin < fenceXid regardless of elapsed time" - {
      forAll(genIntRange(1, 50), genIntRange(1, 10), genIntRange(0, 1_000_000)) {
        (startSeq, gapLen, elapsedMs) =>
          val cp = if startSeq == 1 then Maybe.empty
          else Maybe.Present(unwrap(GlobalPosition.parse((startSeq - 1).toLong)))
          val observedSeq = startSeq.toLong + gapLen.toLong
          val xmin = unwrap(PgXid8.parse("100"))
          val fence = unwrap(PgXid8.parse("101"))
          val snap = unwrap(PgTxSnapshot.parse(xmin, xmin))
          val batch = Chunk(mkEvent(observedSeq))
          val t0 = SequenceGapTracker(
            policy = GapPolicy(stallWarningThreshold = unwrap(DurationMillis.parse(500L))),
            lastCheckpoint = cp
          )
          val s1 = t0.advance(batch, snap, Maybe.Present(fence), unwrap(Timestamp.parse(1_000L)))
          val s2 = s1.tracker.advance(
            batch,
            snap,
            Maybe.empty,
            unwrap(Timestamp.parse(1_000L + elapsedMs.toLong))
          )
          assert(s1.nextCheckpoint == cp)
          assert(s2.nextCheckpoint == cp)
          assert(s2.deliverable.isEmpty)
      }
    }

    "never skips an unfenced gap (fenceXid = Maybe.empty) regardless of snapshot bounds or elapsed time" - {
      forAll(
        genIntRange(1, 50),
        genIntRange(1, 10),
        genIntRange(1, 10_000),
        genIntRange(0, 1_000_000)
      ) { (startSeq, gapLen, xidAdvance, elapsedMs) =>
        val cp = if startSeq == 1 then Maybe.empty
        else Maybe.Present(unwrap(GlobalPosition.parse((startSeq - 1).toLong)))
        val observedSeq = startSeq.toLong + gapLen.toLong
        val x1 = unwrap(PgXid8.parse("100"))
        val x2 = unwrap(PgXid8.parse((100L + xidAdvance.toLong).toString))
        val snap1 = unwrap(PgTxSnapshot.parse(x1, x1))
        val snap2 = unwrap(PgTxSnapshot.parse(x2, x2))
        val batch = Chunk(mkEvent(observedSeq))
        val t0 = SequenceGapTracker(
          policy = GapPolicy(stallWarningThreshold = unwrap(DurationMillis.parse(500L))),
          lastCheckpoint = cp
        )
        val s1 = t0.advance(batch, snap1, Maybe.empty, unwrap(Timestamp.parse(1_000L)))
        val s2 = s1.tracker.advance(
          batch,
          snap2,
          Maybe.empty,
          unwrap(Timestamp.parse(1_000L + elapsedMs.toLong))
        )
        assert(s1.nextCheckpoint == cp)
        assert(s2.nextCheckpoint == cp)
        assert(s2.deliverable.isEmpty)
      }
    }
  }
end SequenceGapTrackerLaws
