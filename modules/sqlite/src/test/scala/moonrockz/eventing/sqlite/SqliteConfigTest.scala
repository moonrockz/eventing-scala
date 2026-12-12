package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Maybe
import kyo.test.*
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Timestamp

class SqliteConfigTest extends Test:
  private val fixedClock: EventClock =
    EventClock.fixed(
      Timestamp.parse(1_700_000_000_000L).fold(e => throw new AssertionError(e.toString), identity)
    )

  "SqliteFilePath" - {
    "accepts valid file paths including spaces, ?, #, %, and Unicode" in {
      val validPaths = List(
        "bank.sqlite",
        "/tmp/eventing/my store.db",
        "dir/file?mode=memory#frag%20.sqlite",
        "données/compte-🌙.sqlite"
      )
      validPaths.foreach { raw =>
        assert(SqliteFilePath.parse(raw).map(_.value) == Right(raw))
      }
      assert(true)
    }

    "rejects empty path, control characters, lone surrogates, edge whitespace, and :memory: in precedence order" in {
      assert(SqliteFilePath.parse("") == Left(SqliteConfigError.EmptyPath))
      assert(
        SqliteFilePath.parse("bad\u0000.db") ==
          Left(SqliteConfigError.InvalidPathControlChar("bad\u0000.db"))
      )
      assert(
        SqliteFilePath.parse(" bad\n.db ") ==
          Left(SqliteConfigError.InvalidPathControlChar(" bad\n.db "))
      )
      assert(
        SqliteFilePath.parse("bad\u007f.db") ==
          Left(SqliteConfigError.InvalidPathControlChar("bad\u007f.db"))
      )
      assert(
        SqliteFilePath.parse(" bad\uD800.db ") ==
          Left(SqliteConfigError.InvalidPathSurrogate(" bad\uD800.db "))
      )
      assert(
        SqliteFilePath.parse("bad\uDC00.db") ==
          Left(SqliteConfigError.InvalidPathSurrogate("bad\uDC00.db"))
      )
      val edgeSpaces = List(
        " ",
        "\u0085",
        "\u00a0",
        "\u1680",
        "\u2000",
        "\u2028",
        "\u2029",
        "\u202f",
        "\u205f",
        "\u3000"
      )
      edgeSpaces.foreach { ws =>
        val leading = s"${ws}bank.sqlite"
        val trailing = s"bank.sqlite$ws"
        assert(
          SqliteFilePath.parse(leading) == Left(SqliteConfigError.InvalidPathWhitespace(leading))
        )
        assert(
          SqliteFilePath.parse(trailing) == Left(SqliteConfigError.InvalidPathWhitespace(trailing))
        )
      }
      assert(SqliteFilePath.parse(":memory:") == Left(SqliteConfigError.ReservedMemoryPath))
    }
  }

  "BusyTimeout" - {
    "accepts 0 through 3_600_000 and provides 5000ms default" in {
      assert(BusyTimeout.default.millis == 5_000)
      assert(BusyTimeout.parse(0).map(_.millis) == Right(0))
      assert(BusyTimeout.parse(5_000).map(_.millis) == Right(5_000))
      assert(BusyTimeout.parse(3_600_000).map(_.millis) == Right(3_600_000))
    }

    "rejects negative and above-max values" in {
      assert(BusyTimeout.parse(-1) == Left(SqliteConfigError.NegativeBusyTimeout(-1)))
      assert(
        BusyTimeout.parse(Int.MinValue) == Left(SqliteConfigError.NegativeBusyTimeout(Int.MinValue))
      )
      assert(
        BusyTimeout.parse(3_600_001) ==
          Left(SqliteConfigError.BusyTimeoutTooLarge(3_600_001, 3_600_000))
      )
      assert(
        BusyTimeout.parse(Int.MaxValue) ==
          Left(SqliteConfigError.BusyTimeoutTooLarge(Int.MaxValue, 3_600_000))
      )
    }
  }

  "SqliteConfig" - {
    "builds immutable in-memory and file-backed configs" in {
      val mem = SqliteConfig.inMemory(fixedClock)
      assert(mem.storage == SqliteStorage.Memory)
      assert(mem.busyTimeout.millis == 5_000)

      val customTimeout =
        BusyTimeout.parse(1_200).fold(e => throw new AssertionError(e.toString), identity)
      val updated = mem.withBusyTimeout(customTimeout)
      assert(mem.busyTimeout.millis == 5_000)
      assert(updated.busyTimeout.millis == 1_200)

      val path = SqliteFilePath
        .parse("bank.sqlite")
        .fold(e => throw new AssertionError(e.toString), identity)
      val walCfg = SqliteConfig.file(path, fixedClock)
      assert(walCfg.storage == SqliteStorage.File(path, FileJournalMode.Wal))

      val delCfg = SqliteConfig.file(path, fixedClock, FileJournalMode.Delete)
      assert(delCfg.storage == SqliteStorage.File(path, FileJournalMode.Delete))
    }
  }

  "SqliteValue" - {
    "converts convenience helpers and rejects Double.NaN" in {
      assert(SqliteValue.fromInt(42) == SqliteValue.Integer(42L))
      assert(SqliteValue.fromBool(true) == SqliteValue.Integer(1L))
      assert(SqliteValue.fromBool(false) == SqliteValue.Integer(0L))
      assert(SqliteValue.fromOptionText(None) == SqliteValue.Null)
      assert(SqliteValue.fromOptionText(Some("abc")) == SqliteValue.Text("abc"))
      assert(SqliteValue.fromMaybeText(Maybe.empty) == SqliteValue.Null)
      assert(SqliteValue.fromMaybeText(Maybe.Present("xyz")) == SqliteValue.Text("xyz"))
      assert(SqliteValue.fromOptionLong(None) == SqliteValue.Null)
      assert(SqliteValue.fromOptionLong(Some(9L)) == SqliteValue.Integer(9L))
      assert(SqliteValue.fromMaybeLong(Maybe.Present(10L)) == SqliteValue.Integer(10L))
      assert(SqliteValue.fromOptionBlob(None) == SqliteValue.Null)
      assert(SqliteValue.fromMaybeBlob(Maybe.Present(Chunk.empty)) == SqliteValue.Blob(Chunk.empty))

      val okBound = SqliteValue.toBoundValues(
        Chunk(
          SqliteValue.Null,
          SqliteValue.Integer(Long.MaxValue),
          SqliteValue.Real(Double.PositiveInfinity),
          SqliteValue.Text("ok"),
          SqliteValue.Blob(Chunk.empty)
        )
      )
      assert(okBound.map(_.length) == Right(5))

      val nanBound = SqliteValue.toBoundValues(Chunk(SqliteValue.Real(Double.NaN)))
      assert(nanBound match
        case Left(EventStoreError.StorageError(_)) => true
        case _                                     => false)
    }
  }
end SqliteConfigTest
