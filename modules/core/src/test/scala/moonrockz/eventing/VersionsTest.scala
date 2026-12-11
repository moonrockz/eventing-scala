package moonrockz.eventing

import kyo.Maybe
import kyo.test.*

class VersionsTest extends Test[Any]:
  "Numeric primitives" - {
    "StreamVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[StreamVersion]]
      val first = StreamVersion.first
      assert(first.toLong == 1L)
      assert(StreamVersion.parse(1L) == Right(first))
      val second = first.next
      assert(second.map(_.toLong) == Right(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Right(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(StreamVersion.parse(bad) == Left(NonPositiveError(NumericKind.StreamVersion, bad)))
      }

      val maxOverflow = StreamVersion.parse(Long.MaxValue).flatMap(_.next)
      assert(maxOverflow == Left(OverflowError(NumericKind.StreamVersion)))
    }

    "GlobalPosition accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[GlobalPosition]]
      val first = GlobalPosition.first
      assert(first.toLong == 1L)
      assert(GlobalPosition.parse(1L) == Right(first))
      val second = first.next
      assert(second.map(_.toLong) == Right(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Right(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(GlobalPosition.parse(bad) == Left(NonPositiveError(NumericKind.GlobalPosition, bad)))
      }

      val maxOverflow = GlobalPosition.parse(Long.MaxValue).flatMap(_.next)
      assert(maxOverflow == Left(OverflowError(NumericKind.GlobalPosition)))
    }

    "SchemaVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[SchemaVersion]]
      val first = SchemaVersion.first
      assert(first.toInt == 1)
      assert(SchemaVersion.parse(1) == Right(first))
      val second = first.next
      assert(second.map(_.toInt) == Right(2))
      assert(second.map(s => ord.compare(first, s) < 0) == Right(true))

      List(0, -1, Int.MinValue).foreach { bad =>
        assert(
          SchemaVersion.parse(bad) == Left(NonPositiveError(NumericKind.SchemaVersion, bad.toLong))
        )
      }

      val maxVal = SchemaVersion.parse(Int.MaxValue)
      assert(maxVal.map(_.toInt) == Right(Int.MaxValue))
      assert(maxVal.flatMap(_.next) == Left(OverflowError(NumericKind.SchemaVersion)))
    }

    "SnapshotVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[SnapshotVersion]]
      val first = SnapshotVersion.first
      assert(first.toLong == 1L)
      assert(SnapshotVersion.parse(1L) == Right(first))
      val second = first.next
      assert(second.map(_.toLong) == Right(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Right(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(
          SnapshotVersion.parse(bad) == Left(NonPositiveError(NumericKind.SnapshotVersion, bad))
        )
      }

      val maxVal = SnapshotVersion.parse(Long.MaxValue)
      assert(maxVal.map(_.toLong) == Right(Long.MaxValue))
      assert(maxVal.flatMap(_.next) == Left(OverflowError(NumericKind.SnapshotVersion)))
    }

    "BatchSize accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[BatchSize]]
      val first = BatchSize.first
      assert(first.toInt == 1)
      assert(BatchSize.parse(1) == Right(first))
      val second = first.next
      assert(second.map(_.toInt) == Right(2))
      assert(second.map(s => ord.compare(first, s) < 0) == Right(true))

      val typical = BatchSize.parse(100)
      assert(typical.map(_.toInt) == Right(100))
      val orderCheck =
        for
          s <- second
          t <- typical
        yield ord.compare(s, t) < 0
      assert(orderCheck == Right(true))

      List(0, -1, Int.MinValue).foreach { bad =>
        assert(BatchSize.parse(bad) == Left(NonPositiveError(NumericKind.BatchSize, bad.toLong)))
      }

      val maxVal = BatchSize.parse(Int.MaxValue)
      assert(maxVal.map(_.toInt) == Right(Int.MaxValue))
      assert(maxVal.flatMap(_.next) == Left(OverflowError(NumericKind.BatchSize)))
    }
  }

  "ExpectedVersion" - {
    "matches absent and versioned stream states exhaustively" in {
      val v1 = StreamVersion.first
      val result =
        for v2 <- v1.next
        yield (
          ExpectedVersion.Any.matches(Maybe.empty),
          ExpectedVersion.Any.matches(Maybe.Present(v1)),
          ExpectedVersion.NoStream.matches(Maybe.empty),
          ExpectedVersion.NoStream.matches(Maybe.Present(v1)),
          ExpectedVersion.StreamExists.matches(Maybe.empty),
          ExpectedVersion.StreamExists.matches(Maybe.Present(v1)),
          ExpectedVersion.Exact(v1).matches(Maybe.empty),
          ExpectedVersion.Exact(v1).matches(Maybe.Present(v1)),
          ExpectedVersion.Exact(v1).matches(Maybe.Present(v2))
        )
      assert(result == Right((true, true, true, false, false, true, false, true, false)))
    }
  }
end VersionsTest
