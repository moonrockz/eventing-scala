package moonrockz.eventing

import kyo.test.*

class TimeTest extends Test[Any]:
  "Timestamp" - {
    "accepts non-negative values, orders by epochMillis, and handles addMillis boundaries" in {
      val ord = summon[Ordering[Timestamp]]
      val zero = Timestamp.zero
      assert(zero.epochMillis == 0L)
      assert(Timestamp.parse(0L) == Right(zero))

      val t1 = zero.addMillis(1_000L)
      assert(t1.map(_.epochMillis) == Right(1_000L))
      assert(t1.map(t => ord.compare(zero, t) < 0) == Right(true))
      assert(t1.flatMap(_.addMillis(-1_000L)) == Right(zero))
      assert(t1.flatMap(_.addMillis(0L)) == t1)

      val almostMax = Timestamp.parse(Long.MaxValue - 1L)
      val atMax = Timestamp.parse(Long.MaxValue)
      assert(almostMax.flatMap(_.addMillis(1L)) == atMax)

      List(-1L, Long.MinValue).foreach { bad =>
        assert(Timestamp.parse(bad) == Left(TimestampError.Negative(bad)))
      }

      assert(zero.addMillis(-1L) == Left(TimestampError.Negative(-1L)))
      assert(zero.addMillis(Long.MinValue) == Left(TimestampError.Negative(Long.MinValue)))
      assert(
        atMax.flatMap(_.addMillis(1L)) == Left(TimestampError.Overflow(Long.MaxValue, 1L))
      )
    }
  }
end TimeTest
