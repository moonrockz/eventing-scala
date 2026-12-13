package moonrockz.eventing.testing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Result
import kyo.test.*
import moonrockz.eventing.EventId

class SequentialIdGeneratorTest extends Test[Any]:
  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def unwrap[A, E](res: Result[E, A]): A < Abort[Nothing] =
    res.fold[A < Abort[Nothing]](
      a => a,
      e => Abort.panic(new AssertionError(s"unexpected failure: $e")),
      c => Abort.panic(c)
    )

  "SequentialIdGenerator" - {
    "emits sequential EventIds with default and validated custom prefixes" in {
      val maxPrefix = "a" * SequentialIdGenerator.maxPrefixLength
      for
        defGen <- SequentialIdGenerator.default
        d1 <- defGen.next
        d2 <- defGen.idGenerator.next
        c0 <- defGen.generatedCount
        customRes <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(maxPrefix))
        custom <- unwrap(customRes)
        m1 <- custom.next
      yield
        assert(defGen.prefix == "evt")
        assert(d1 == mustEventId("evt-1"))
        assert(d2 == mustEventId("evt-2"))
        assert(c0 == 2L)
        assert(m1.value == s"$maxPrefix-1")
    }

    "rejects invalid prefixes in fixed rule order in both parsePrefix and init" in {
      val overlong237 = "x" * (SequentialIdGenerator.maxPrefixLength + 1)
      val overlong257 = "y" * 257
      val combo = s" ${"a" * 240}\u0000"

      for
        initEmpty <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(""))
        initLeading <- Abort.run[SequentialIdGeneratorError](
          SequentialIdGenerator.init("\u00a0evt")
        )
        initTrailing <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init("evt "))
        initControl <- Abort.run[SequentialIdGeneratorError](
          SequentialIdGenerator.init("evt\u0007")
        )
        init237 <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(overlong237))
        init257 <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(overlong257))
      yield
        assert(
          SequentialIdGenerator.parsePrefix("") ==
            Result.Failure(SequentialIdGeneratorError.EmptyPrefix(""))
        )
        assert(
          SequentialIdGenerator.parsePrefix(" \u0085\u3000 ") ==
            Result.Failure(SequentialIdGeneratorError.EmptyPrefix(" \u0085\u3000 "))
        )
        assert(
          SequentialIdGenerator.parsePrefix("\u00a0evt") ==
            Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace("\u00a0evt"))
        )
        assert(
          SequentialIdGenerator.parsePrefix("evt\u3000") ==
            Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace("evt\u3000"))
        )
        assert(
          SequentialIdGenerator.parsePrefix("evt\u0007") ==
            Result.Failure(SequentialIdGeneratorError.ControlCharacter("evt\u0007"))
        )
        assert(
          SequentialIdGenerator.parsePrefix(overlong237) ==
            Result.Failure(
              SequentialIdGeneratorError.PrefixTooLong(
                overlong237,
                SequentialIdGenerator.maxPrefixLength,
                SequentialIdGenerator.maxPrefixLength + 1
              )
            )
        )
        assert(
          SequentialIdGenerator.parsePrefix(overlong257) ==
            Result.Failure(
              SequentialIdGeneratorError.PrefixTooLong(
                overlong257,
                SequentialIdGenerator.maxPrefixLength,
                257
              )
            )
        )
        // Precedence: surrounding whitespace + control + overlong -> SurroundingWhitespace first
        assert(
          SequentialIdGenerator.parsePrefix(combo) ==
            Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace(combo))
        )
        assert(initEmpty == Result.Failure(SequentialIdGeneratorError.EmptyPrefix("")))
        assert(
          initLeading == Result.Failure(
            SequentialIdGeneratorError.SurroundingWhitespace("\u00a0evt")
          )
        )
        assert(
          initTrailing == Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace("evt "))
        )
        assert(
          initControl == Result.Failure(SequentialIdGeneratorError.ControlCharacter("evt\u0007"))
        )
        assert(
          init237 == Result.Failure(
            SequentialIdGeneratorError.PrefixTooLong(
              overlong237,
              SequentialIdGenerator.maxPrefixLength,
              SequentialIdGenerator.maxPrefixLength + 1
            )
          )
        )
        assert(
          init257 == Result.Failure(
            SequentialIdGeneratorError.PrefixTooLong(
              overlong257,
              SequentialIdGenerator.maxPrefixLength,
              257
            )
          )
        )
    }

    "never wraps past Long.MaxValue and preserves CounterExhausted and panic paths under concurrent calls" in {
      val maxPrefix = "p" * SequentialIdGenerator.maxPrefixLength
      for
        genRes <- Abort.run[SequentialIdGeneratorError](
          SequentialIdGenerator.initAt(maxPrefix, Long.MaxValue - 1L)
        )
        gen <- unwrap(genRes)
        lastValid <- Abort.run[SequentialIdGeneratorError](gen.nextChecked)
        exhausted1 <- Abort.run[SequentialIdGeneratorError](gen.nextChecked)
        concurrentExhausted <- Async.foreach(Chunk(1, 2, 3, 4), concurrency = 4) { _ =>
          Abort.run[SequentialIdGeneratorError](gen.nextChecked)
        }
        nextPanic <- Abort.run[Nothing](gen.next)
        portPanic <- Abort.run[Nothing](gen.idGenerator.next)
        finalCount <- gen.generatedCount
      yield
        assert(lastValid == Result.Success(mustEventId(s"$maxPrefix-${Long.MaxValue}")))
        assert(exhausted1 == Result.Failure(SequentialIdGeneratorError.CounterExhausted(maxPrefix)))
        assert(
          concurrentExhausted.forall(
            _ == Result.Failure(SequentialIdGeneratorError.CounterExhausted(maxPrefix))
          )
        )
        assert(nextPanic.isPanic)
        assert(portPanic.isPanic)
        assert(finalCount == Long.MaxValue)
    }
  }
end SequentialIdGeneratorTest
