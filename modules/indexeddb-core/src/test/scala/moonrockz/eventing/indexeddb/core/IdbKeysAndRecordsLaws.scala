package moonrockz.eventing.indexeddb.core

import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.*

class IdbKeysAndRecordsLaws extends PropertyTest[Any]:

  private def mustOk[E, A](res: Result[E, A]): A =
    res match
      case Result.Success(v) => v
      case Result.Failure(e) => throw new AssertionError(e.toString)
      case Result.Panic(ex)  => throw new AssertionError(ex.toString, ex)

  private val boundaryNonNeg: IndexedSeq[Long] = IndexedSeq(
    0L,
    1L,
    9_007_199_254_740_991L,
    9_007_199_254_740_992L,
    9_007_199_254_740_993L,
    Long.MaxValue
  )

  private val genNonNegativeLong: Gen[Long] =
    Gen.long.flatMap { raw =>
      val bucket = math.abs(raw % 4L)
      if bucket == 0L then Gen.oneOf(boundaryNonNeg*)
      else
        val nonNeg = if raw == Long.MinValue then Long.MaxValue else math.abs(raw)
        Gen.const(nonNeg)
    }

  private val genPositiveLong: Gen[Long] =
    genNonNegativeLong.map(v => if v == 0L then 1L else v)

  private val genIdent: Gen[String] =
    val alphabet = (('a' to 'z') ++ ('0' to '9') ++ Seq('-', '_')).toIndexedSeq
    Gen.long.flatMap { raw =>
      val len = (math.abs(raw % 16L).toInt) + 1
      Gen.listOfN(len, Gen.oneOf(alphabet*)).map(_.mkString)
    }

  "IdbKeys and wire record property laws" - {
    "Law 1: encodeInt64Key and decodeInt64Key form a lossless bijection for all non-negative Longs" - {
      forAll(genNonNegativeLong) { value =>
        val roundTripped = IdbKeys.encodeInt64Key(value).flatMap(IdbKeys.decodeInt64Key)
        assert(roundTripped == Result.succeed(value))
      }
    }

    "Law 2: encodeInt64Key strictly preserves unsigned 64-bit ordering" - {
      forAll(genNonNegativeLong, genNonNegativeLong) { (a, b) =>
        val ka = mustOk(IdbKeys.encodeInt64Key(a))
        val kb = mustOk(IdbKeys.encodeInt64Key(b))
        val cmpBytes = Integer.signum(IdbKeys.compareKeyBytes(ka, kb))
        val cmpLong = Integer.signum(java.lang.Long.compare(a, b))
        assert(cmpBytes == cmpLong)
      }
    }

    "Law 3: IndexedDbSchemaVersion accepts exactly [1, 2^53 - 1] and round-trips losslessly" - {
      val boundaryCandidates = IndexedSeq(
        Long.MinValue,
        -1L,
        0L,
        1L,
        IdbSchemaConstants.maxIndexedDbSchemaVersion,
        IdbSchemaConstants.maxIndexedDbSchemaVersion + 1L,
        Long.MaxValue
      )
      val genCandidate: Gen[Long] =
        Gen.long.flatMap { raw =>
          if math.abs(raw % 3L) == 0L then Gen.oneOf(boundaryCandidates*)
          else Gen.const(raw)
        }
      forAll(genCandidate) { candidate =>
        val parsed = IndexedDbSchemaVersion.parse(candidate)
        val inBounds =
          candidate >= 1L && candidate <= IdbSchemaConstants.maxIndexedDbSchemaVersion
        if inBounds then assert(parsed.map(_.toLong) == Result.succeed(candidate))
        else assert(parsed == Result.fail(IndexedDbConfigError.InvalidSchemaVersion(candidate)))
      }
    }

    "Law 4: IdbEventRecord and CommitNotification preserve 64-bit coordinates losslessly" - {
      val genTuple = for
        sidRaw <- genIdent
        eidRaw <- genIdent
        gpRaw <- genPositiveLong
        svRaw <- genPositiveLong
        tsRaw <- genNonNegativeLong
      yield (sidRaw, eidRaw, gpRaw, svRaw, tsRaw)

      forAll(genTuple) { case (sidRaw, eidRaw, gpRaw, svRaw, tsRaw) =>
        val sid = mustOk(StreamId.parse(sidRaw))
        val eid = mustOk(EventId.parse(eidRaw))
        val gp = mustOk(GlobalPosition.parse(gpRaw))
        val sv = mustOk(StreamVersion.parse(svRaw))
        val ts = mustOk(Timestamp.parse(tsRaw))
        val et = mustOk(EventType.parse("LawEvent"))
        val db = mustOk(IndexedDbName.parse("law-db"))

        val stored = StoredEvent[Payload](
          eventId = eid,
          streamId = sid,
          streamType = Maybe.empty,
          streamVersion = sv,
          globalPosition = gp,
          eventType = et,
          schemaVersion = SchemaVersion.first,
          recordedAt = ts,
          metadata = EventMetadata.empty,
          data = Payload.Json(Structure.Value.Integer(gpRaw))
        )
        val (dto, canon) = mustOk(IdbEventRecord.fromStoredEventCanonical(stored))
        assert(dto.toStoredEvent == Result.succeed(canon))

        val notif = mustOk(
          CommitNotification.parse(
            database = db,
            streamId = sid,
            streamType = Maybe.empty,
            firstPosition = gp,
            lastPosition = gp,
            streamVersion = sv
          )
        )
        assert(CommitNotification.parseUntrusted(notif.toJsonString) == Maybe.Present(notif))
      }
    }
  }
end IdbKeysAndRecordsLaws
