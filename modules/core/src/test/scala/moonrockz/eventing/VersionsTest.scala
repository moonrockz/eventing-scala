package moonrockz.eventing

import kyo.Maybe
import kyo.Result
import kyo.test.*

class VersionsTest extends Test[Any]:
  "Numeric primitives" - {
    "StreamVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[StreamVersion]]
      val first = StreamVersion.first
      assert(first.toLong == 1L)
      assert(StreamVersion.parse(1L) == Result.Success(first))
      val second = first.next
      assert(second.map(_.toLong) == Result.Success(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Result.Success(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(
          StreamVersion.parse(bad) ==
            Result.Failure(NonPositiveError(NumericKind.StreamVersion, bad))
        )
      }

      val maxOverflow = StreamVersion.parse(Long.MaxValue).flatMap(_.next)
      assert(maxOverflow == Result.Failure(OverflowError(NumericKind.StreamVersion)))
    }

    "GlobalPosition accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[GlobalPosition]]
      val first = GlobalPosition.first
      assert(first.toLong == 1L)
      assert(GlobalPosition.parse(1L) == Result.Success(first))
      val second = first.next
      assert(second.map(_.toLong) == Result.Success(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Result.Success(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(
          GlobalPosition.parse(bad) ==
            Result.Failure(NonPositiveError(NumericKind.GlobalPosition, bad))
        )
      }

      val maxOverflow = GlobalPosition.parse(Long.MaxValue).flatMap(_.next)
      assert(maxOverflow == Result.Failure(OverflowError(NumericKind.GlobalPosition)))
    }

    "SchemaVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[SchemaVersion]]
      val first = SchemaVersion.first
      assert(first.toInt == 1)
      assert(SchemaVersion.parse(1) == Result.Success(first))
      val second = first.next
      assert(second.map(_.toInt) == Result.Success(2))
      assert(second.map(s => ord.compare(first, s) < 0) == Result.Success(true))

      List(0, -1, Int.MinValue).foreach { bad =>
        assert(
          SchemaVersion.parse(bad) ==
            Result.Failure(NonPositiveError(NumericKind.SchemaVersion, bad.toLong))
        )
      }

      val maxVal = SchemaVersion.parse(Int.MaxValue)
      assert(maxVal.map(_.toInt) == Result.Success(Int.MaxValue))
      assert(maxVal.flatMap(_.next) == Result.Failure(OverflowError(NumericKind.SchemaVersion)))
    }

    "SnapshotVersion accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[SnapshotVersion]]
      val first = SnapshotVersion.first
      assert(first.toLong == 1L)
      assert(SnapshotVersion.parse(1L) == Result.Success(first))
      val second = first.next
      assert(second.map(_.toLong) == Result.Success(2L))
      assert(second.map(s => ord.compare(first, s) < 0) == Result.Success(true))

      List(0L, -1L, Long.MinValue).foreach { bad =>
        assert(
          SnapshotVersion.parse(bad) ==
            Result.Failure(NonPositiveError(NumericKind.SnapshotVersion, bad))
        )
      }

      val maxVal = SnapshotVersion.parse(Long.MaxValue)
      assert(maxVal.map(_.toLong) == Result.Success(Long.MaxValue))
      assert(maxVal.flatMap(_.next) == Result.Failure(OverflowError(NumericKind.SnapshotVersion)))
    }

    "BatchSize accepts positive values, orders strictly, and rejects non-positive or overflow" in {
      val ord = summon[Ordering[BatchSize]]
      val first = BatchSize.first
      assert(first.toInt == 1)
      assert(BatchSize.parse(1) == Result.Success(first))
      val second = first.next
      assert(second.map(_.toInt) == Result.Success(2))
      assert(second.map(s => ord.compare(first, s) < 0) == Result.Success(true))

      val typical = BatchSize.parse(100)
      assert(typical.map(_.toInt) == Result.Success(100))
      val orderCheck =
        for
          s <- second
          t <- typical
        yield ord.compare(s, t) < 0
      assert(orderCheck == Result.Success(true))

      List(0, -1, Int.MinValue).foreach { bad =>
        assert(
          BatchSize.parse(bad) == Result.Failure(
            NonPositiveError(NumericKind.BatchSize, bad.toLong)
          )
        )
      }

      val maxVal = BatchSize.parse(Int.MaxValue)
      assert(maxVal.map(_.toInt) == Result.Success(Int.MaxValue))
      assert(maxVal.flatMap(_.next) == Result.Failure(OverflowError(NumericKind.BatchSize)))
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
      assert(result == Result.Success((true, true, true, false, false, true, false, true, false)))
    }
  }
end VersionsTest
