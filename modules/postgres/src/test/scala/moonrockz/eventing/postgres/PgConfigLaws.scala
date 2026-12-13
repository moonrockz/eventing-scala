package moonrockz.eventing.postgres

import kyo.Result
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.ProjectionName

class PgConfigLaws extends PropertyTest[Any]:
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

  private val startChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) :+ '_').toIndexedSeq

  private val bodyChars: IndexedSeq[Char] =
    (startChars ++ ('0'.to('9'))).toIndexedSeq

  private def genIdentifier(maxLen: Int): Gen[String] =
    for
      firstIdx <- genIntRange(0, startChars.length - 1)
      restLen <- genIntRange(0, maxLen - 1)
      rest <- Gen.listOfN(restLen, genIntRange(0, bodyChars.length - 1))
    yield s"${startChars(firstIdx)}${rest.map(bodyChars).mkString}"

  "PgSchemaName, TablePrefix, and PgChannelName laws" - {
    "round-trip every valid identifier within byte bounds" - {
      forAll(genIdentifier(63), genIdentifier(45)) { (ident63, ident45) =>
        assert(PgSchemaName.parse(ident63).map(_.asString) == Result.Success(ident63))
        assert(PgChannelName.parse(ident63).map(_.asString) == Result.Success(ident63))
        assert(TablePrefix.parse(ident45).map(_.asString) == Result.Success(ident45))
      }
    }

    "reject every digit-prefixed identifier" - {
      forAll(genIntRange(0, 9), genIdentifier(20)) { (digit, tail) =>
        val bad = s"$digit$tail"
        assert(
          PgSchemaName.parse(bad) == Result.Failure(
            PgConfigError.InvalidIdentifierStart(PgIdentifierField.Schema, bad)
          )
        )
        assert(
          TablePrefix.parse(bad) == Result.Failure(
            PgConfigError.InvalidIdentifierStart(PgIdentifierField.Prefix, bad)
          )
        )
        assert(
          PgChannelName.parse(bad) == Result.Failure(
            PgConfigError.InvalidIdentifierStart(PgIdentifierField.Channel, bad)
          )
        )
      }
    }
  }

  "AdvisoryLockKey laws" - {
    "is pure and deterministic for any (schema, projection) and (schema, prefix) pair" - {
      forAll(genIdentifier(24), genIdentifier(24)) { (sRaw, pRaw) =>
        val schema = unwrap(PgSchemaName.parse(sRaw))
        val proj = unwrap(ProjectionName.parse(pRaw))
        val prefix = unwrap(TablePrefix.parse(pRaw))
        assert(
          AdvisoryLockKey.forProjection(schema, proj) == AdvisoryLockKey.forProjection(schema, proj)
        )
        assert(
          AdvisoryLockKey.forSchemaBootstrap(schema, prefix) ==
            AdvisoryLockKey.forSchemaBootstrap(schema, prefix)
        )
        assert(
          AdvisoryLockKey.forSchemaCreation(schema) == AdvisoryLockKey.forSchemaCreation(schema)
        )
      }
    }
  }

  "PoolConfig laws" - {
    "accepts all min >= 0, max >= 1, min <= max and rejects min > max" - {
      forAll(genIntRange(0, 32), genIntRange(1, 32)) { (a, b) =>
        if a <= b then assert(PoolConfig.parse(minConnections = a, maxConnections = b).isSuccess)
        else
          assert(
            PoolConfig.parse(minConnections = a, maxConnections = b) ==
              Result.Failure(PgConfigError.MinExceedsMaxConnections(a, b))
          )
      }
    }
  }
end PgConfigLaws
