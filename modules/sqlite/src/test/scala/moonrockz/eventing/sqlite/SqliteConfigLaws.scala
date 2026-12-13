package moonrockz.eventing.sqlite

import kyo.Result
import kyo.test.*
import kyo.test.prop.*

class SqliteConfigLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val validEdgeChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('-', '_', '/', '.', '?', '#', '%',
      'é')).toIndexedSeq

  private val validInteriorChars: IndexedSeq[Char] = validEdgeChars :+ ' '

  private val moonbitWhitespaces: IndexedSeq[String] = IndexedSeq(
    " ",
    "\u0085",
    "\u00a0",
    "\u1680",
    "\u2000",
    "\u200a",
    "\u2028",
    "\u2029",
    "\u202f",
    "\u205f",
    "\u3000"
  )

  private val genValidPath: Gen[String] =
    for
      firstIdx <- genIntRange(0, validEdgeChars.length - 1)
      lastIdx <- genIntRange(0, validEdgeChars.length - 1)
      midLen <- genIntRange(0, 12)
      mid <- Gen.listOfN(midLen, genIntRange(0, validInteriorChars.length - 1))
    yield
      val raw =
        s"${validEdgeChars(firstIdx)}${mid.map(validInteriorChars).mkString}${validEdgeChars(lastIdx)}"
      if raw == ":memory:" then "memory.sqlite" else raw

  "SqliteFilePath laws" - {
    "round-trips any valid non-reserved path without control chars, surrogates, or edge whitespace" - {
      forAll(genValidPath) { raw =>
        assert(SqliteFilePath.parse(raw).map(_.value) == Result.succeed(raw))
      }
    }

    "rejects any valid path wrapped with leading or trailing MoonBit whitespace" - {
      forAll(genValidPath, genIntRange(0, moonbitWhitespaces.length - 1)) { (raw, wsIdx) =>
        val ws = moonbitWhitespaces(wsIdx)
        val leading = s"$ws$raw"
        val trailing = s"$raw$ws"
        assert(
          SqliteFilePath.parse(leading) ==
            Result.fail(SqliteConfigError.InvalidPathWhitespace(leading))
        )
        assert(
          SqliteFilePath.parse(trailing) ==
            Result.fail(SqliteConfigError.InvalidPathWhitespace(trailing))
        )
      }
    }

    "Ordering[SqliteFilePath] satisfies total-order reflexivity, antisymmetry, and transitivity" - {
      forAll(genValidPath, genValidPath, genValidPath) { (aRaw, bRaw, cRaw) =>
        val ord = summon[Ordering[SqliteFilePath]]
        val a = SqliteFilePath
          .parse(aRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val b = SqliteFilePath
          .parse(bRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val c = SqliteFilePath
          .parse(cRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        assert(ord.compare(a, a) == 0)
        assert(math.signum(ord.compare(a, b)) == -math.signum(ord.compare(b, a)))
        val sorted = List(a, b, c).sorted(using ord)
        assert(ord.lteq(sorted(0), sorted(1)))
        assert(ord.lteq(sorted(1), sorted(2)))
        assert(ord.lteq(sorted(0), sorted(2)))
      }
    }
  }

  "BusyTimeout laws" - {
    "accepts every millisecond value in 0..3_600_000" - {
      forAll(genIntRange(0, BusyTimeout.maxMillis)) { ms =>
        assert(BusyTimeout.parse(ms).map(_.millis) == Result.succeed(ms))
      }
    }

    "rejects every negative millisecond value" - {
      forAll(genIntRange(Int.MinValue, -1)) { ms =>
        assert(BusyTimeout.parse(ms) == Result.fail(SqliteConfigError.NegativeBusyTimeout(ms)))
      }
    }

    "rejects every millisecond value above maxMillis" - {
      forAll(genIntRange(BusyTimeout.maxMillis + 1, Int.MaxValue)) { ms =>
        assert(
          BusyTimeout.parse(ms) == Result.fail(
            SqliteConfigError.BusyTimeoutTooLarge(ms, BusyTimeout.maxMillis)
          )
        )
      }
    }

    "Ordering[BusyTimeout] satisfies total-order reflexivity, antisymmetry, and transitivity" - {
      forAll(
        genIntRange(0, BusyTimeout.maxMillis),
        genIntRange(0, BusyTimeout.maxMillis),
        genIntRange(0, BusyTimeout.maxMillis)
      ) { (aRaw, bRaw, cRaw) =>
        val ord = summon[Ordering[BusyTimeout]]
        val a = BusyTimeout
          .parse(aRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val b = BusyTimeout
          .parse(bRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val c = BusyTimeout
          .parse(cRaw)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        assert(ord.compare(a, a) == 0)
        assert(math.signum(ord.compare(a, b)) == -math.signum(ord.compare(b, a)))
        val sorted = List(a, b, c).sorted(using ord)
        assert(ord.lteq(sorted(0), sorted(1)))
        assert(ord.lteq(sorted(1), sorted(2)))
        assert(ord.lteq(sorted(0), sorted(2)))
      }
    }
  }
end SqliteConfigLaws
