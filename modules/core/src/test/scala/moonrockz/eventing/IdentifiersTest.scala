package moonrockz.eventing

import kyo.Result
import kyo.test.*

class IdentifiersTest extends Test[Any]:
  private def checkCommonIdentifier[T](
      kind: IdentifierKind,
      sample: String,
      parse: String => Result[IdentifierError, T],
      valueOf: T => String
  )(using ord: Ordering[T], scope: AssertScope): Unit =
    val single = parse("a")
    assert(single.map(valueOf) == Result.Success("a"))
    val typical = parse(sample)
    assert(typical.map(valueOf) == Result.Success(sample))
    val maxAscii = "x" * 256
    assert(parse(maxAscii).map(valueOf) == Result.Success(maxAscii))
    val maxSurrogates = "\ud83d\ude00" * 128
    assert(maxSurrogates.length == 256)
    assert(parse(maxSurrogates).map(valueOf) == Result.Success(maxSurrogates))

    val orderCheck =
      for
        z <- parse("z")
        aa <- parse("aa")
        a <- parse("a")
        b <- parse("b")
      yield (ord.compare(z, aa) < 0, ord.compare(a, b) < 0)
    assert(orderCheck == Result.Success((true, true)))

    List("", " ", "   ", "\t\n\r ", "\u0085", "\u00a0", "\u3000").foreach { empty =>
      assert(parse(empty) == Result.Failure(IdentifierError(kind, empty, IdentifierRule.Empty)))
    }
    List(" a", "a ", "\ta", "a\n", " a ", "\u00a0a", "a\u3000").foreach { padded =>
      assert(
        parse(padded) == Result.Failure(
          IdentifierError(kind, padded, IdentifierRule.SurroundingWhitespace)
        )
      )
    }
    List("a\u0000b", "a\u0007b", "a\u001fb", "a\nb", "a\tb", "a\u007fb").foreach { ctrl =>
      assert(
        parse(ctrl) == Result.Failure(
          IdentifierError(kind, ctrl, IdentifierRule.ControlCharacter)
        )
      )
    }
    val tooLong = "x" * 257
    assert(
      parse(tooLong) == Result.Failure(
        IdentifierError(kind, tooLong, IdentifierRule.TooLong(256, 257))
      )
    )
    val tooLongSurrogates = ("\ud83d\ude00" * 128) + "a"
    assert(
      parse(tooLongSurrogates) == Result.Failure(
        IdentifierError(kind, tooLongSurrogates, IdentifierRule.TooLong(256, 257))
      )
    )

    val ruleOrderEmpty = " " * 257
    val ruleOrderWs = s" a\u0000${"x" * 260}"
    val ruleOrderCtrl = s"a\u0000${"x" * 260}"
    assert(
      parse(ruleOrderEmpty) ==
        Result.Failure(IdentifierError(kind, ruleOrderEmpty, IdentifierRule.Empty))
    )
    assert(
      parse(ruleOrderWs) == Result.Failure(
        IdentifierError(kind, ruleOrderWs, IdentifierRule.SurroundingWhitespace)
      )
    )
    assert(
      parse(ruleOrderCtrl) == Result.Failure(
        IdentifierError(kind, ruleOrderCtrl, IdentifierRule.ControlCharacter)
      )
    )

  "Identifiers" - {
    "StreamId enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(IdentifierKind.StreamId, "account-42", StreamId.parse, _.value)
    }

    "StreamType enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(IdentifierKind.StreamType, "account", StreamType.parse, _.value)
    }

    "EventId enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(IdentifierKind.EventId, "evt-001", EventId.parse, _.value)
    }

    "EventType enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(
        IdentifierKind.EventType,
        "account.deposited.v1",
        EventType.parse,
        _.value
      )
    }

    "CorrelationId enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(
        IdentifierKind.CorrelationId,
        "corr-12345",
        CorrelationId.parse,
        _.value
      )
    }

    "CausationId enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(IdentifierKind.CausationId, "cmd-99", CausationId.parse, _.value)
    }

    "ProjectionName enforces identifier boundaries and ordering" in {
      checkCommonIdentifier(
        IdentifierKind.ProjectionName,
        "account-balances-v1",
        ProjectionName.parse,
        _.value
      )
    }

    "ContentType enforces identifier and type/subtype rules in fixed order" in {
      assert(ContentType.parse("a/b").map(_.value) == Result.Success("a/b"))
      assert(
        ContentType.parse("application/json").map(_.value) == Result.Success("application/json")
      )
      assert(
        ContentType.parse("application/octet-stream").map(_.value) == Result.Success(
          "application/octet-stream"
        )
      )
      val maxCt = "a/" + ("b" * 254)
      assert(maxCt.length == 256)
      assert(ContentType.parse(maxCt).map(_.value) == Result.Success(maxCt))

      val ord = summon[Ordering[ContentType]]
      val orderCheck =
        for
          short <- ContentType.parse("z/z")
          longer <- ContentType.parse("a/bb")
        yield ord.compare(short, longer) < 0
      assert(orderCheck == Result.Success(true))

      assert(
        ContentType.parse("") == Result.Failure(
          IdentifierError(IdentifierKind.ContentType, "", IdentifierRule.Empty)
        )
      )
      assert(
        ContentType.parse(" text/plain") == Result.Failure(
          IdentifierError(
            IdentifierKind.ContentType,
            " text/plain",
            IdentifierRule.SurroundingWhitespace
          )
        )
      )
      assert(
        ContentType.parse("text/\u0000plain") == Result.Failure(
          IdentifierError(
            IdentifierKind.ContentType,
            "text/\u0000plain",
            IdentifierRule.ControlCharacter
          )
        )
      )
      val tooLongNoSlash = "a" * 257
      assert(
        ContentType.parse(tooLongNoSlash) == Result.Failure(
          IdentifierError(
            IdentifierKind.ContentType,
            tooLongNoSlash,
            IdentifierRule.TooLong(256, 257)
          )
        )
      )
      val tooLongWithSlash = "a/" + ("b" * 255)
      assert(
        ContentType.parse(tooLongWithSlash) == Result.Failure(
          IdentifierError(
            IdentifierKind.ContentType,
            tooLongWithSlash,
            IdentifierRule.TooLong(256, 257)
          )
        )
      )

      val badFormats = List(
        "application",
        "/json",
        "application/",
        "/",
        "a/b/c",
        "text /plain",
        "text/ plain",
        "text/\u00a0plain",
        "text/\u3000plain"
      )
      badFormats.foreach { bad =>
        assert(
          ContentType.parse(bad) == Result.Failure(
            IdentifierError(
              IdentifierKind.ContentType,
              bad,
              IdentifierRule.InvalidContentTypeFormat
            )
          )
        )
      }
    }
  }
end IdentifiersTest
