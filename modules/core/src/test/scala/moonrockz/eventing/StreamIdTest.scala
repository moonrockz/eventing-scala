package moonrockz.eventing

import kyo.Result
import kyo.test.*

class StreamIdTest extends Test[Any]:
  private val allSourceWhitespaces: List[String] = List(
    "\u0009",
    "\u000a",
    "\u000b",
    "\u000c",
    "\u000d",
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

  "StreamId" - {
    "accepts valid boundaries and round-trips canonical text" in {
      val single = StreamId.parse("a")
      val typical = StreamId.parse("account-42")
      val internalSpace = StreamId.parse("account 42~")
      val maxAscii = "x" * 256
      val maxSurrogates = "\ud83d\ude00" * 128

      assert(single.map(_.value) == Result.Success("a"))
      assert(typical.map(_.value) == Result.Success("account-42"))
      assert(internalSpace.map(_.value) == Result.Success("account 42~"))
      assert(StreamId.parse(maxAscii).map(_.value) == Result.Success(maxAscii))
      assert(maxSurrogates.length == 256)
      assert(StreamId.parse(maxSurrogates).map(_.value) == Result.Success(maxSurrogates))
    }

    "orders shorter text first and equal lengths by UTF-16 code units" in {
      val ord = summon[Ordering[StreamId]]
      val z = StreamId.parse("z")
      val aa = StreamId.parse("aa")
      val a = StreamId.parse("a")
      val b = StreamId.parse("b")
      val result =
        for
          idZ <- z
          idAa <- aa
          idA <- a
          idB <- b
        yield (ord.compare(idZ, idAa) < 0, ord.compare(idA, idB) < 0)

      assert(result == Result.Success((true, true)))
    }

    "rejects empty and whitespace-only strings" in {
      val inputs = "" :: "   " :: "\t\n\r " :: allSourceWhitespaces
      inputs.foreach { input =>
        assert(
          StreamId.parse(input) == Result.Failure(
            IdentifierError(IdentifierKind.StreamId, input, IdentifierRule.Empty)
          )
        )
      }
    }

    "rejects leading and trailing whitespace for the full source whitespace set" in {
      allSourceWhitespaces.foreach { ws =>
        val leading = s"${ws}a"
        val trailing = s"a$ws"
        val both = s"${ws}a$ws"
        assert(
          StreamId.parse(leading) == Result.Failure(
            IdentifierError(
              IdentifierKind.StreamId,
              leading,
              IdentifierRule.SurroundingWhitespace
            )
          )
        )
        assert(
          StreamId.parse(trailing) == Result.Failure(
            IdentifierError(
              IdentifierKind.StreamId,
              trailing,
              IdentifierRule.SurroundingWhitespace
            )
          )
        )
        assert(
          StreamId.parse(both) == Result.Failure(
            IdentifierError(
              IdentifierKind.StreamId,
              both,
              IdentifierRule.SurroundingWhitespace
            )
          )
        )
      }
    }

    "rejects ASCII control characters" in {
      val inputs = List("a\u0000b", "a\u001fb", "a\nb", "a\tb", "a\u007fb")
      inputs.foreach { input =>
        assert(
          StreamId.parse(input) == Result.Failure(
            IdentifierError(
              IdentifierKind.StreamId,
              input,
              IdentifierRule.ControlCharacter
            )
          )
        )
      }
    }

    "rejects strings longer than 256 UTF-16 code units" in {
      val tooLongAscii = "x" * 257
      val tooLongSurrogates = ("\ud83d\ude00" * 128) + "a"
      assert(
        StreamId.parse(tooLongAscii) == Result.Failure(
          IdentifierError(
            IdentifierKind.StreamId,
            tooLongAscii,
            IdentifierRule.TooLong(256, 257)
          )
        )
      )
      assert(
        StreamId.parse(tooLongSurrogates) == Result.Failure(
          IdentifierError(
            IdentifierKind.StreamId,
            tooLongSurrogates,
            IdentifierRule.TooLong(256, 257)
          )
        )
      )
    }

    "applies rules in fixed order" in {
      val emptyOverlong = " " * 257
      val wsWithCtrlOverlong = s" a\u0000${"x" * 260}"
      val ctrlOverlong = s"a\u0000${"x" * 260}"

      assert(
        StreamId.parse(emptyOverlong) == Result.Failure(
          IdentifierError(IdentifierKind.StreamId, emptyOverlong, IdentifierRule.Empty)
        )
      )
      assert(
        StreamId.parse(wsWithCtrlOverlong) == Result.Failure(
          IdentifierError(
            IdentifierKind.StreamId,
            wsWithCtrlOverlong,
            IdentifierRule.SurroundingWhitespace
          )
        )
      )
      assert(
        StreamId.parse(ctrlOverlong) == Result.Failure(
          IdentifierError(
            IdentifierKind.StreamId,
            ctrlOverlong,
            IdentifierRule.ControlCharacter
          )
        )
      )
    }
  }
end StreamIdTest
