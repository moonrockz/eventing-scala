package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*
import moonrockz.eventing.EventStoreError

class PgQueryTest extends Test:
  "PgJsonbEscape.escapeJsonbOperators" - {
    "escapes unquoted ?, ?|, and ?& while keeping $1/$2 positional placeholders intact" in {
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT * FROM t WHERE metadata ? 'tenant'") ==
          "SELECT * FROM t WHERE metadata ?? 'tenant'"
      )
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT * FROM t WHERE data ?| array['a','b']") ==
          "SELECT * FROM t WHERE data ??| array['a','b']"
      )
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT * FROM t WHERE data ?& array['a','b']") ==
          "SELECT * FROM t WHERE data ??& array['a','b']"
      )
      assert(
        PgJsonbEscape.escapeJsonbOperators(
          "UPDATE account_balances SET balance = $1 WHERE metadata ? $2"
        ) == "UPDATE account_balances SET balance = $1 WHERE metadata ?? $2"
      )
    }

    "preserves question marks inside single, escape, double, dollar-quoted literals and comments" in {
      val unchanged = List(
        "SELECT 'is valid?'",
        "SELECT 'it''s valid?'",
        "SELECT E'escaped \\'?'",
        "SELECT e'backslash \\\\?'",
        "SELECT \"col?\"",
        "SELECT \"col\"\"?\"",
        "SELECT $$why?$$",
        "SELECT $tag$still?here$tag$",
        "SELECT $täg$unicode?here$täg$",
        "SELECT 1 -- comment?\n",
        "SELECT 1 /* nested /* ? */ ? */"
      )
      unchanged.foreach { sql =>
        assert(PgJsonbEscape.escapeJsonbOperators(sql) == sql)
      }
      assert(true)
    }

    "handles CR-terminated line comments, Unicode dollar tags, and identifiers containing $tag$" in {
      // CR-terminated -- comment ends at \r so following ? is unquoted and escaped.
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT 1 -- comment?\rWHERE m ? $1") ==
          "SELECT 1 -- comment?\rWHERE m ?? $1"
      )
      // Unicode dollar-quote tags keep ? inside untouched, while unquoted ? after closes is escaped.
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT $täg$in?side$täg$, m ? $1") ==
          "SELECT $täg$in?side$täg$, m ?? $1"
      )
      // Case-sensitive dollar tags: $Tag$ does not close on $tag$.
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT $Tag$a$tag$?$Tag$, m ? $1") ==
          "SELECT $Tag$a$tag$?$Tag$, m ?? $1"
      )
      // Identifier containing $tag$ is an identifier, not a dollar-quote opener.
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT foo$tag$ FROM t WHERE m ? $1") ==
          "SELECT foo$tag$ FROM t WHERE m ?? $1"
      )
      // Identifier ending with E before single-quoted literal is not E'...'.
      assert(
        PgJsonbEscape.escapeJsonbOperators("SELECT colE'?' WHERE m ? $1") ==
          "SELECT colE'?' WHERE m ?? $1"
      )
    }
  }

  "RawSql, PgSql, PgQuery, and PgParam" - {
    "keep native SQL for kyo-sql-postgres and escaped asString for contract parity" in {
      val raw = RawSql("UPDATE t SET v = $1 WHERE metadata ? $2")
      val prepared = raw.prepare
      assert(prepared.asString == "UPDATE t SET v = $1 WHERE metadata ?? $2")
      assert(prepared.nativeSql == "UPDATE t SET v = $1 WHERE metadata ? $2")
    }

    "assigns and shifts positional placeholders cleanly across PgQuery.append" in {
      val q1 = PgQuery
        .sql("SELECT * FROM events WHERE stream_id = ")
        .param(PgParam.Text("acc-1"))
      val q2 = PgQuery
        .sql(" AND metadata ? ")
        .param(PgParam.Text("tenant"))
        .sql(" AND stream_version >= ")
        .param(PgParam.Int64(2L))
      val combined = q1.append(q2)
      assert(
        combined.rawSql.asString ==
          "SELECT * FROM events WHERE stream_id = $1 AND metadata ? $2 AND stream_version >= $3"
      )
      assert(
        combined.toPgSql.asString ==
          "SELECT * FROM events WHERE stream_id = $1 AND metadata ?? $2 AND stream_version >= $3"
      )
      assert(
        combined.params == Chunk(PgParam.Text("acc-1"), PgParam.Text("tenant"), PgParam.Int64(2L))
      )

      val castQuery = PgQuery
        .sql("SELECT ")
        .paramCast(PgParam.Text("{a,b}"), "text[]")
        .append(
          PgQuery.raw(
            " WHERE '$1' = '$1' AND col$1 = $1 -- $1\n AND $$ $1 $$ = 'x'",
            Chunk(PgParam.Int32(7))
          )
        )
      assert(
        castQuery.rawSql.asString ==
          "SELECT $1::text[] WHERE '$1' = '$1' AND col$1 = $2 -- $1\n AND $$ $1 $$ = 'x'"
      )
      assert(castQuery.params == Chunk(PgParam.Text("{a,b}"), PgParam.Int32(7)))
      assert(PgParam.fromMaybeText(Maybe.empty) == PgParam.Null)
      assert(PgParam.fromMaybeText(Maybe.Present("x")) == PgParam.Text("x"))
      assert(PgParam.fromMaybeLong(Maybe.empty) == PgParam.Null)
      assert(PgParam.fromMaybeLong(Maybe.Present(9L)) == PgParam.Int64(9L))
      assert(PgParam.fromMaybeBytes(Maybe.empty) == PgParam.Null)
      assert(PgParam.fromMaybeBytes(Maybe.Present(Chunk[Byte](1))) == PgParam.Bytes(Chunk[Byte](1)))
      assert(PgParam.fromMaybeJson(Maybe.empty) == PgParam.Null)
      assert(PgParam.fromMaybeJson(Maybe.Present("{}")) == PgParam.Json("{}"))
    }

    "rejects NaN, infinite doubles, and NUL in text or json parameters before database binding" in {
      assert(PgParam.toBoundValues(Chunk(PgParam.Float64(Double.NaN))).isFailure)
      assert(PgParam.toBoundValues(Chunk(PgParam.Float64(Double.PositiveInfinity))).isFailure)
      assert(PgParam.toBoundValues(Chunk(PgParam.Float64(Double.NegativeInfinity))).isFailure)
      PgParam.toBoundValues(Chunk(PgParam.Text("bad\u0000text"))) match
        case Result.Failure(EventStoreError.CodecError(_)) => assert(true)
        case other                                         => assert(false, s"unexpected: $other")
      PgParam.toBoundValues(Chunk(PgParam.Json("{\"k\":\"a\u0000b\"}"))) match
        case Result.Failure(EventStoreError.CodecError(_)) => assert(true)
        case other                                         => assert(false, s"unexpected: $other")
      // Binary BYTEA parameters allow arbitrary 0x00 bytes.
      assert(
        PgParam
          .toBoundValues(
            Chunk(
              PgParam.Null,
              PgParam.Bool(true),
              PgParam.Int32(7),
              PgParam.Int64(99L),
              PgParam.Float64(1.5),
              PgParam.Text("ok"),
              PgParam.Bytes(Chunk[Byte](0, 1, -1)),
              PgParam.Json("{\"ok\":true}")
            )
          )
          .isSuccess
      )
    }
  }
end PgQueryTest
