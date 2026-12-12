package moonrockz.eventing.indexeddb.core

import kyo.Maybe
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.*

class IdbKeysAndRecordsLaws extends PropertyTest[Any]:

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
        assert(roundTripped == Right(value))
      }
    }

    "Law 2: encodeInt64Key strictly preserves unsigned 64-bit ordering" - {
      forAll(genNonNegativeLong, genNonNegativeLong) { (a, b) =>
        val ka = IdbKeys.encodeInt64Key(a).fold(e => throw new AssertionError(e.toString), identity)
        val kb = IdbKeys.encodeInt64Key(b).fold(e => throw new AssertionError(e.toString), identity)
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
        if inBounds then assert(parsed.map(_.toLong) == Right(candidate))
        else assert(parsed == Left(IndexedDbConfigError.InvalidSchemaVersion(candidate)))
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
        val sid = StreamId.parse(sidRaw).fold(e => throw new AssertionError(e.toString), identity)
        val eid = EventId.parse(eidRaw).fold(e => throw new AssertionError(e.toString), identity)
        val gp =
          GlobalPosition.parse(gpRaw).fold(e => throw new AssertionError(e.toString), identity)
        val sv =
          StreamVersion.parse(svRaw).fold(e => throw new AssertionError(e.toString), identity)
        val ts = Timestamp.parse(tsRaw).fold(e => throw new AssertionError(e.toString), identity)
        val et =
          EventType.parse("LawEvent").fold(e => throw new AssertionError(e.toString), identity)
        val db =
          IndexedDbName.parse("law-db").fold(e => throw new AssertionError(e.toString), identity)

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
        val (dto, canon) = IdbEventRecord
          .fromStoredEventCanonical(stored)
          .fold(e => throw new AssertionError(e.toString), identity)
        assert(dto.toStoredEvent == Right(canon))

        val notif = CommitNotification
          .parse(
            database = db,
            streamId = sid,
            streamType = Maybe.empty,
            firstPosition = gp,
            lastPosition = gp,
            streamVersion = sv
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        assert(CommitNotification.parseUntrusted(notif.toJsonString) == Maybe.Present(notif))
      }
    }
  }
end IdbKeysAndRecordsLaws
