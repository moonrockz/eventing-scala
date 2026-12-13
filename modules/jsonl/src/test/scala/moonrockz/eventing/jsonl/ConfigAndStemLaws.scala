package moonrockz.eventing.jsonl

import JsonlTestSupport.*

import kyo.Result
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StreamId

class ConfigAndStemLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val edgeChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('-', '_', '/', ':', '.', '*', '?',
      'é')).toIndexedSeq

  private val interiorChars: IndexedSeq[Char] = edgeChars :+ ' '

  private val controlChars: IndexedSeq[Char] =
    IndexedSeq('\u0000', '\u0001', '\u0007', '\u0008', '\u0009', '\u000a', '\u000d', '\u001f',
      '\u007f')

  private val sourceWhitespaces: IndexedSeq[String] = IndexedSeq(
    "\u0020",
    "\u0085",
    "\u00a0",
    "\u1680",
    "\u2000",
    "\u2001",
    "\u2002",
    "\u2003",
    "\u2004",
    "\u2005",
    "\u2006",
    "\u2007",
    "\u2008",
    "\u2009",
    "\u200a",
    "\u2028",
    "\u2029",
    "\u202f",
    "\u205f",
    "\u3000"
  )

  private val genValidIdent: Gen[String] =
    genIntRange(1, 72).flatMap { len =>
      if len == 1 then Gen.oneOf(edgeChars*).map(_.toString)
      else
        for
          first <- Gen.oneOf(edgeChars*)
          middle <- Gen.listOfN(len - 2, Gen.oneOf(interiorChars*))
          last <- Gen.oneOf(edgeChars*)
        yield s"$first${middle.mkString}$last"
    }

  private val genAlphaLower: Gen[String] =
    for
      len <- genIntRange(1, 24)
      chars <- Gen.listOfN(len, Gen.oneOf(('a'.to('z')).toSeq*))
    yield chars.mkString

  private val windowsReserved: Set[String] = Set(
    "con",
    "prn",
    "aux",
    "nul",
    "com1",
    "com2",
    "com3",
    "com4",
    "com5",
    "com6",
    "com7",
    "com8",
    "com9",
    "lpt1",
    "lpt2",
    "lpt3",
    "lpt4",
    "lpt5",
    "lpt6",
    "lpt7",
    "lpt8",
    "lpt9"
  )

  "ConfigAndStemLaws" - {
    "JsonlRootDir enforces exact precedence: empty -> control char -> edge whitespace" - {
      forAll(
        genValidIdent,
        Gen.oneOf(controlChars*),
        Gen.oneOf(sourceWhitespaces*)
      ) { (valid, ctrl, ws) =>
        assert(JsonlRootDir.parse("") == Result.Failure(JsonlConfigError.EmptyRootDir))
        assert(JsonlRootDir.parse(valid).map(_.value) == Result.Success(valid))
        val withCtrlAndWs = s"$ws$valid$ctrl"
        assert(
          JsonlRootDir.parse(withCtrlAndWs) == Result.Failure(
            JsonlConfigError.InvalidRootDirControlChar(withCtrlAndWs)
          )
        )
        assert(
          JsonlRootDir.parse(s"$ws$valid") == Result.Failure(
            JsonlConfigError.InvalidRootDirWhitespace(s"$ws$valid")
          )
        )
        assert(
          JsonlRootDir.parse(s"$valid$ws") == Result.Failure(
            JsonlConfigError.InvalidRootDirWhitespace(s"$valid$ws")
          )
        )
      }
    }

    "LockTimeout accepts 0..3_600_000 and rejects outside" - {
      forAll(genIntRange(-10_000, 3_610_000)) { ms =>
        val parsed = LockTimeout.parse(ms)
        if ms < 0 then assert(parsed == Result.Failure(JsonlConfigError.NegativeLockTimeout(ms)))
        else if ms > LockTimeout.maxMillis then
          assert(
            parsed == Result.Failure(
              JsonlConfigError.LockTimeoutTooLarge(ms, LockTimeout.maxMillis)
            )
          )
        else assert(parsed.map(_.millis) == Result.Success(ms))
      }
    }

    "StaleLockTtl accepts 1_000..3_600_000 and rejects outside" - {
      forAll(genIntRange(-5_000, 3_610_000)) { ms =>
        val parsed = StaleLockTtl.parse(ms)
        if ms < StaleLockTtl.minMillis then
          assert(
            parsed == Result.Failure(
              JsonlConfigError.StaleLockTtlTooSmall(ms, StaleLockTtl.minMillis)
            )
          )
        else if ms > StaleLockTtl.maxMillis then
          assert(
            parsed == Result.Failure(
              JsonlConfigError.StaleLockTtlTooLarge(ms, StaleLockTtl.maxMillis)
            )
          )
        else assert(parsed.map(_.millis) == Result.Success(ms))
      }
    }

    "SafeFileStem always produces deterministic, safe, bounded ASCII stems for scalar-valid IDs" - {
      forAll(genValidIdent) { raw =>
        val sid = StreamId.parse(raw).mustOk
        val proj = ProjectionName.parse(raw).mustOk
        val stem1 = SafeFileStem.forStream(sid).mustOk.value
        val stem2 = SafeFileStem.forStream(sid).mustOk.value
        val pStem = SafeFileStem.forProjection(proj).mustOk.value
        assert(stem1 == stem2)
        assert(pStem == stem1)
        assert(stem1.length <= 66)
        assert(stem1.matches("^[a-z0-9_-]{1,48}--[0-9a-f]{16}$"))
        assert(!windowsReserved.contains(stem1))
      }
    }

    "SafeFileStem rejects every identifier containing a lone UTF-16 surrogate" - {
      val genSurrogate: Gen[Char] =
        genIntRange(0xd800, 0xdfff).map(_.toChar)
      forAll(genValidIdent, genSurrogate) { (valid, surr) =>
        val injected = s"a$surr$valid"
        val sid = StreamId.parse(injected).mustOk
        val proj = ProjectionName.parse(injected).mustOk
        assert(SafeFileStem.forStream(sid).isFailure)
        assert(SafeFileStem.forProjection(proj).isFailure)
      }
    }

    "SafeFileStem distinguishes case-only identifier variants" - {
      forAll(genAlphaLower) { lower =>
        val upper = lower.toUpperCase
        val sLower = SafeFileStem.forStream(StreamId.parse(lower).mustOk).mustOk
        val sUpper = SafeFileStem.forStream(StreamId.parse(upper).mustOk).mustOk
        assert(sLower != sUpper)
      }
    }
  }
end ConfigAndStemLaws
