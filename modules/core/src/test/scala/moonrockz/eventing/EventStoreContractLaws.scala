package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*

class EventStoreContractLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private def genLongRange(min: Long, max: Long): Gen[Long] =
    val span = max - min + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      min + nonNeg
    }

  private val positiveIntGen: Gen[Int] = genIntRange(1, 10_000)
  private val nonPositiveIntGen: Gen[Int] = genIntRange(-10_000, 0)
  private val positiveLongGen: Gen[Long] = genLongRange(1L, 1_000_000L)
  private val signedIntGen: Gen[Int] = genIntRange(-10_000, 10_000)

  private val streamId =
    StreamId.parse("law-stream").fold(e => throw new AssertionError(e.toString), identity)
  private val eventId =
    EventId.parse("law-evt").fold(e => throw new AssertionError(e.toString), identity)
  private val eventType =
    EventType.parse("law.event.v1").fold(e => throw new AssertionError(e.toString), identity)

  "RetryPolicy laws" - {
    "positive maxAttempts round-trip and preserve ordering" - {
      forAll(positiveIntGen, positiveIntGen) { (a, b) =>
        val pa = RetryPolicy.parse(a)
        val pb = RetryPolicy.parse(b)
        assert(pa.map(_.maxAttempts) == Right(a))
        assert(pb.map(_.maxAttempts) == Right(b))
        (pa, pb) match
          case (Right(ra), Right(rb)) =>
            assert(summon[Ordering[RetryPolicy]].compare(ra, rb).sign == a.compare(b).sign)
          case _ =>
            assert(false)
      }
    }

    "non-positive maxAttempts are rejected with NonPositiveMaxAttempts" - {
      forAll(nonPositiveIntGen) { n =>
        assert(RetryPolicy.parse(n) == Left(RetryPolicyError.NonPositiveMaxAttempts(n)))
      }
    }
  }

  "SnapshotPolicy laws" - {
    "positive intervals match threshold algebra and non-positive intervals are rejected" - {
      forAll(positiveIntGen, positiveLongGen, positiveLongGen) { (interval, prevRaw, deltaRaw) =>
        val policy =
          SnapshotPolicy.every(interval).fold(e => throw new AssertionError(e.toString), identity)
        val prev =
          StreamVersion.parse(prevRaw).fold(e => throw new AssertionError(e.toString), identity)
        val next = StreamVersion
          .parse(prevRaw + deltaRaw)
          .fold(e => throw new AssertionError(e.toString), identity)

        assert(policy.interval == Maybe.Present(interval))
        assert(!SnapshotPolicy.never.shouldSnapshot(Maybe.Present(prev), next))
        assert(SnapshotPolicy.always.shouldSnapshot(Maybe.Present(prev), next))
        assert(!SnapshotPolicy.always.shouldSnapshot(Maybe.Present(next), prev))
        assert(policy.shouldSnapshot(Maybe.Present(prev), next) == (deltaRaw >= interval.toLong))
        assert(policy.shouldSnapshot(Maybe.empty, next) == (next.toLong >= interval.toLong))
      }
    }

    "non-positive intervals fail with NonPositiveInterval" - {
      forAll(nonPositiveIntGen) { n =>
        assert(SnapshotPolicy.every(n) == Left(SnapshotPolicyError.NonPositiveInterval(n)))
      }
    }
  }

  "SnapshotCodec laws" - {
    "round-trips matching SchemaVersion and returns empty on differing SchemaVersion" - {
      forAll(signedIntGen, positiveIntGen, positiveIntGen) { (state, v1Raw, v2Raw) =>
        val v1 =
          SchemaVersion.parse(v1Raw).fold(e => throw new AssertionError(e.toString), identity)
        val v2 = SchemaVersion
          .parse(if v2Raw == v1Raw then v1Raw + 1 else v2Raw)
          .fold(
            e => throw new AssertionError(e.toString),
            identity
          )
        val codec1 = SnapshotCodec.instance[Int](schemaVersion = v1)(
          encode = n => Right(Payload.Json(Structure.Value.Integer(n.toLong))),
          decode = {
            case Payload.Json(Structure.Value.Integer(x)) => Right(x.toInt)
            case _ => Left(CodecError.MalformedPayload(eventType, "bad"))
          }
        )
        val codec2 = SnapshotCodec.instance[Int](schemaVersion = v2)(
          encode = codec1.encode,
          decode = codec1.decode
        )
        val snap = codec1
          .encodeSnapshot(streamId, StreamVersion.first, state, Timestamp.zero)
          .fold(e => throw new AssertionError(e.toString), identity)
        assert(codec1.decodeSnapshot(snap) == Right(Maybe.Present(state)))
        assert(codec2.decodeSnapshot(snap) == Right(Maybe.empty))
      }
    }
  }

  "Read options immutability laws" - {
    "with* updaters modify only the targeted field and leave originals unchanged" - {
      forAll(positiveLongGen, positiveIntGen) { (verRaw, bsRaw) =>
        val ver =
          StreamVersion.parse(verRaw).fold(e => throw new AssertionError(e.toString), identity)
        val pos =
          GlobalPosition.parse(verRaw).fold(e => throw new AssertionError(e.toString), identity)
        val bs = BatchSize.parse(bsRaw).fold(e => throw new AssertionError(e.toString), identity)

        val rs0 = ReadStreamOptions.default
        val rs1 = rs0.withFromVersion(Maybe.Present(ver))
        assert(rs0.fromVersion == Maybe.empty)
        assert(rs1.fromVersion == Maybe.Present(ver))
        assert(rs1.direction == rs0.direction)
        assert(rs1.batchSize == rs0.batchSize)

        val ra0 = ReadAllOptions.default
        val ra1 = ra0.withAfterPosition(Maybe.Present(pos)).withBatchSize(Maybe.Present(bs))
        assert(ra0.afterPosition == Maybe.empty)
        assert(ra1.afterPosition == Maybe.Present(pos))
        assert(ra1.batchSize == Maybe.Present(bs))
        assert(ra1.streamType == ra0.streamType)
      }
    }
  }

  "CommandOutcome accessor laws" - {
    "partition outcomes exhaustively across Accepted, NoOp, and Rejected" - {
      forAll(signedIntGen, signedIntGen) { (stateVal, rejVal) =>
        val stored = StoredEvent(
          eventId = eventId,
          streamId = streamId,
          streamVersion = StreamVersion.first,
          globalPosition = GlobalPosition.first,
          eventType = eventType,
          recordedAt = Timestamp.zero,
          data = stateVal
        )
        val accepted: CommandOutcome[Int, Int, Int] =
          CommandOutcome.Accepted(stateVal, Chunk(stored))
        val noOp: CommandOutcome[Int, Int, Int] = CommandOutcome.NoOp(stateVal)
        val rejected: CommandOutcome[Int, Int, Int] = CommandOutcome.Rejected(rejVal)

        assert(accepted.isAccepted && !accepted.isNoOp && !accepted.isRejected)
        assert(accepted.state == Maybe.Present(stateVal))
        assert(accepted.events == Chunk(stored))
        assert(accepted.rejection == Maybe.empty)

        assert(!noOp.isAccepted && noOp.isNoOp && !noOp.isRejected)
        assert(noOp.state == Maybe.Present(stateVal))
        assert(noOp.events.isEmpty)
        assert(noOp.rejection == Maybe.empty)

        assert(!rejected.isAccepted && !rejected.isNoOp && rejected.isRejected)
        assert(rejected.state == Maybe.empty)
        assert(rejected.events.isEmpty)
        assert(rejected.rejection == Maybe.Present(rejVal))
      }
    }

    "DeciderRunner.execute returns Accepted only with non-empty events" - {
      forAll(genIntRange(-10, 10)) { cmd =>
        given EventCodec[Int] = EventCodec.instance(
          encode = n =>
            Right(
              EncodedEvent(eventType, payload = Payload.Json(Structure.Value.Integer(n.toLong)))
            ),
          decode = (_, p) =>
            p match
              case Payload.Json(Structure.Value.Integer(v)) => Right(v.toInt)
              case _ => Left(CodecError.MalformedPayload(eventType, "bad"))
        )
        val decider = Decider[Int, Int, Int, String](
          initial = 0,
          decide = (c, _) =>
            if c < 0 then Left("negative")
            else if c == 0 then Right(Chunk.empty)
            else Right(Chunk(c)),
          evolve = (s, e) => s + e
        )
        val store = new EventStore:
          def append(
              sId: StreamId,
              expected: ExpectedVersion,
              events: Chunk[ProposedEvent],
              st: Maybe[StreamType]
          ): AppendResult < (Async & Abort[EventStoreError]) =
            val stored = events.zipWithIndex.map { case (p, i) =>
              StoredEvent(
                eventId = p.eventId,
                streamId = sId,
                streamType = st,
                streamVersion =
                  StreamVersion.parse(i.toLong + 1L).fold(_ => StreamVersion.first, identity),
                globalPosition =
                  GlobalPosition.parse(i.toLong + 1L).fold(_ => GlobalPosition.first, identity),
                eventType = p.eventType,
                recordedAt = Timestamp.zero,
                data = p.payload
              )
            }
            AppendResult(
              sId,
              Maybe.fromOption(stored.lastOption.map(_.streamVersion)),
              Maybe.fromOption(stored.lastOption.map(_.globalPosition)),
              stored
            )
          def readStream(sId: StreamId, opts: ReadStreamOptions) = Chunk.empty
          def readAll(opts: ReadAllOptions) = Chunk.empty
          def streamVersion(sId: StreamId) = Maybe.empty

        val runner =
          DeciderRunner(store = store, decider = decider, idGenerator = IdGenerator.fixed(eventId))
        Abort.run[EventStoreError](runner.execute(streamId, cmd)).map {
          case Result.Success(CommandOutcome.Accepted(_, events)) =>
            assert(cmd > 0 && events.nonEmpty)
          case Result.Success(CommandOutcome.NoOp(_)) =>
            assert(cmd == 0)
          case Result.Success(CommandOutcome.Rejected(_)) =>
            assert(cmd < 0)
          case _ =>
            assert(false)
        }
      }
    }
  }
end EventStoreContractLaws
