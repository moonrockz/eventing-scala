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
    EventId.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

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

    "rejects invalid prefixes in fixed rule order" in {
      val overlong = "x" * (SequentialIdGenerator.maxPrefixLength + 1)
      assert(
        SequentialIdGenerator.parsePrefix("") == Left(SequentialIdGeneratorError.EmptyPrefix(""))
      )
      assert(
        SequentialIdGenerator.parsePrefix(" \u0085\u3000 ") ==
          Left(SequentialIdGeneratorError.EmptyPrefix(" \u0085\u3000 "))
      )
      assert(
        SequentialIdGenerator.parsePrefix("\u00a0evt") ==
          Left(SequentialIdGeneratorError.SurroundingWhitespace("\u00a0evt"))
      )
      assert(
        SequentialIdGenerator.parsePrefix("evt\u0007") ==
          Left(SequentialIdGeneratorError.ControlCharacter("evt\u0007"))
      )
      assert(
        SequentialIdGenerator.parsePrefix(overlong) ==
          Left(
            SequentialIdGeneratorError.PrefixTooLong(
              overlong,
              SequentialIdGenerator.maxPrefixLength,
              SequentialIdGenerator.maxPrefixLength + 1
            )
          )
      )
      // Precedence: surrounding whitespace + control + overlong -> SurroundingWhitespace first
      val combo = s" ${"a" * 240}\u0000"
      assert(
        SequentialIdGenerator.parsePrefix(combo) ==
          Left(SequentialIdGeneratorError.SurroundingWhitespace(combo))
      )
    }

    "never wraps past Long.MaxValue and preserves CounterExhausted under concurrent calls" in {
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
        finalCount <- gen.generatedCount
      yield
        assert(lastValid == Result.Success(mustEventId(s"$maxPrefix-${Long.MaxValue}")))
        assert(exhausted1 == Result.Failure(SequentialIdGeneratorError.CounterExhausted(maxPrefix)))
        assert(
          concurrentExhausted.forall(
            _ == Result.Failure(SequentialIdGeneratorError.CounterExhausted(maxPrefix))
          )
        )
        assert(finalCount == Long.MaxValue)
    }
  }
end SequentialIdGeneratorTest
