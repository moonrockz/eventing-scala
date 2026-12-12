package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.EventId
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamVersion

class PgErrorsLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val sqlStateChars: IndexedSeq[Char] =
    (('0'.to('9')) ++ ('A'.to('Z'))).toIndexedSeq

  private val genValidSqlState: Gen[String] =
    Gen.listOfN(5, genIntRange(0, sqlStateChars.length - 1)).map(_.map(sqlStateChars).mkString)

  "SqlState and PgErrors laws" - {
    "round-trips every 5-character uppercase [0-9A-Z] SQLSTATE code" - {
      forAll(genValidSqlState) { code =>
        assert(SqlState.parse(code).map(_.asString) == Right(code))
      }
    }

    "findDuplicateEventId returns Absent iff all EventIds are distinct" - {
      forAll(Gen.listOfN(6, genIntRange(1, 10))) { rawIds =>
        val ids = Chunk.from(
          rawIds.map(n =>
            EventId.parse(s"ev-$n").fold(e => throw new AssertionError(e.toString), identity)
          )
        )
        val hasDup = rawIds.distinct.length < rawIds.length
        assert(PgErrors.findDuplicateEventId(ids).isDefined == hasDup)
      }
    }

    "resolveUniqueViolation under ExpectedVersion.Any retries iff no EventId collided" - {
      forAll(genIntRange(1, 100), Gen.boolean) { (ver, collided) =>
        val sId =
          StreamId.parse("stream-1").fold(e => throw new AssertionError(e.toString), identity)
        val evId = EventId.parse("ev-1").fold(e => throw new AssertionError(e.toString), identity)
        val sv =
          StreamVersion.parse(ver.toLong).fold(e => throw new AssertionError(e.toString), identity)
        val snap = StreamConflictSnapshot(
          actualVersion = Maybe.Present(sv),
          collidingEventId = if collided then Maybe.Present(evId) else Maybe.empty
        )
        val resolution =
          PgErrors.resolveUniqueViolation(sId, ExpectedVersion.Any, Chunk(evId), snap)
        if collided then assert(resolution.isInstanceOf[UniqueViolationResolution.Fail])
        else assert(resolution == UniqueViolationResolution.RetryAppend)
      }
    }
  }
end PgErrorsLaws
