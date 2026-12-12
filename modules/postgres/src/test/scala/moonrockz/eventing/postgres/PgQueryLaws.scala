package moonrockz.eventing.postgres

import kyo.test.*
import kyo.test.prop.*

class PgQueryLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val safeChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('_', ' ', '=', ',')).toIndexedSeq

  private val genSafeText: Gen[String] =
    for
      len <- genIntRange(1, 20)
      idxs <- Gen.listOfN(len, genIntRange(0, safeChars.length - 1))
    yield idxs.map(safeChars).mkString

  "PgJsonbEscape laws" - {
    "leaves SQL without question marks completely unchanged" - {
      forAll(genSafeText) { sql =>
        assert(PgJsonbEscape.escapeJsonbOperators(sql) == sql)
      }
    }

    "preserves any text containing ? when enclosed in single quotes or $$ dollar quotes" - {
      forAll(genSafeText) { body =>
        val literal = s"SELECT '${body.replace("'", "''")}?'"
        assert(PgJsonbEscape.escapeJsonbOperators(literal) == literal)
        val dollar = "SELECT $$" + body + "?$$"
        assert(PgJsonbEscape.escapeJsonbOperators(dollar) == dollar)
      }
    }

    "RawSql.prepare preserves nativeSql verbatim while escaping unquoted ?" - {
      forAll(genSafeText) { prefix =>
        val raw = RawSql(s"SELECT $prefix WHERE data ? $$1")
        val prepared = raw.prepare
        assert(prepared.nativeSql == raw.text)
        assert(prepared.asString == s"SELECT $prefix WHERE data ?? $$1")
      }
    }
  }

  "PgQuery laws" - {
    "preserves total parameter count and sequential $1..$n numbering across append" - {
      forAll(genIntRange(0, 6), genIntRange(0, 6)) { (leftCount, rightCount) =>
        val left = (1 to leftCount).foldLeft(PgQuery.sql("SELECT ")) { (q, i) =>
          (if i > 1 then q.sql(", ") else q).param(PgParam.Int32(i))
        }
        val right = (1 to rightCount).foldLeft(PgQuery.sql(" WHERE ")) { (q, i) =>
          (if i > 1 then q.sql(" AND ") else q).param(PgParam.Int32(i))
        }
        val merged = left.append(right)
        assert(merged.params.length == leftCount + rightCount)
        val sql = merged.rawSql.asString
        (1 to (leftCount + rightCount)).foreach { idx =>
          assert(sql.contains(s"$$$idx"))
        }
        assert(true)
      }
    }
  }
end PgQueryLaws
