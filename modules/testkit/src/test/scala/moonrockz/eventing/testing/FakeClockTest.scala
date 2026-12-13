package moonrockz.eventing.testing

import kyo.Abort
import kyo.Result
import kyo.test.*
import moonrockz.eventing.Timestamp

class FakeClockTest extends Test[Any]:
  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  "FakeClock" - {
    "advances only when explicitly stepped and exposes an EventClock view" in {
      val initial = mustTimestamp(1000L)
      for
        fc <- FakeClock.init(initial)
        t1 <- fc.now
        t2 <- fc.clock.now
        t3 <- Abort.run[FakeClockError](fc.advance(0L))
        t4 <- Abort.run[FakeClockError](fc.advance(500L))
        t5 <- fc.clock.now
      yield
        assert(t1 == initial)
        assert(t2 == initial)
        assert(t3 == Result.Success(initial))
        assert(t4 == Result.Success(mustTimestamp(1500L)))
        assert(t5 == mustTimestamp(1500L))
    }

    "rejects negative deltas and overflow past Long.MaxValue without changing state" in {
      val nearMax = mustTimestamp(Long.MaxValue - 10L)
      for
        fc <- FakeClock.init(nearMax)
        neg <- Abort.run[FakeClockError](fc.advance(-1L))
        ovf <- Abort.run[FakeClockError](fc.advance(11L))
        exact <- Abort.run[FakeClockError](fc.advance(10L))
        after <- fc.now
      yield
        assert(neg == Result.Failure(FakeClockError.NegativeDelta(-1L)))
        assert(ovf == Result.Failure(FakeClockError.Overflow(Long.MaxValue - 10L, 11L)))
        assert(exact == Result.Success(mustTimestamp(Long.MaxValue)))
        assert(after == mustTimestamp(Long.MaxValue))
    }
  }
end FakeClockTest
