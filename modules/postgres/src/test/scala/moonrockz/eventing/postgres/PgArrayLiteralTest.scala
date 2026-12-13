package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*
import moonrockz.eventing.EventStoreError

class PgArrayLiteralTest extends Test:
  "PgArrayLiteral" - {
    "encodes empty arrays cleanly across all four PostgreSQL array types" in {
      assert(PgArrayLiteral.encodeTextArray(Chunk.empty) == Result.Success("{}"))
      assert(PgArrayLiteral.encodeOptionalTextArray(Chunk.empty) == Result.Success("{}"))
      assert(PgArrayLiteral.encodeIntArray(Chunk.empty) == "{}")
      assert(PgArrayLiteral.encodeOptionalJsonbArray(Chunk.empty) == Result.Success("{}"))
      assert(PgArrayLiteral.encodeOptionalByteaArray(Chunk.empty) == "{}")
    }

    "distinguishes SQL NULL elements from literal \"NULL\" and escapes quotes, backslashes, and Unicode" in {
      val encoded = PgArrayLiteral.encodeOptionalTextArray(
        Chunk(
          Maybe.empty,
          Maybe.Present("NULL"),
          Maybe.Present("a\"b\\c"),
          Maybe.Present("émoji-🌙"),
          Maybe.Present("")
        )
      )
      assert(encoded == Result.Success("{NULL,\"NULL\",\"a\\\"b\\\\c\",\"émoji-🌙\",\"\"}"))
    }

    "encodes integer[] and nullable jsonb[] literals preserving JSON null vs SQL NULL" in {
      assert(PgArrayLiteral.encodeIntArray(Chunk(1, 2, 42, -7)) == "{1,2,42,-7}")
      val jsonb = PgArrayLiteral.encodeOptionalJsonbArray(
        Chunk(
          Maybe.empty,
          Maybe.Present("null"),
          Maybe.Present("{\"k\":\"v\\\"\\\\\"}")
        )
      )
      assert(jsonb == Result.Success("{NULL,\"null\",\"{\\\"k\\\":\\\"v\\\\\\\"\\\\\\\\\\\"}\"}"))
    }

    "encodes bytea[] as hex literals preserving 0x00 and 0xff bytes alongside NULL" in {
      val bytes = PgArrayLiteral.encodeOptionalByteaArray(
        Chunk(
          Maybe.empty,
          Maybe.Present(Chunk.empty),
          Maybe.Present(Chunk[Byte](0, 1, 15, 16, -1))
        )
      )
      assert(bytes == "{NULL,\"\\\\x\",\"\\\\x00010f10ff\"}")
    }

    "rejects NUL (\\u0000) in text[] and jsonb[] elements with CodecError" in {
      PgArrayLiteral.encodeTextArray(Chunk("ok", "bad\u0000val")) match
        case Result.Failure(EventStoreError.CodecError(_)) => assert(true)
        case other                                         => assert(false, s"unexpected: $other")
      PgArrayLiteral.encodeOptionalJsonbArray(Chunk(Maybe.Present("{\"a\":\"\u0000\"}"))) match
        case Result.Failure(EventStoreError.CodecError(_)) => assert(true)
        case other                                         => assert(false, s"unexpected: $other")
    }
  }
end PgArrayLiteralTest
