package moonrockz.eventing.postgres

import kyo.Result
import kyo.test.*
import moonrockz.eventing.EventStoreError

class PgSqlGuardTest extends Test:
  private def assertAllowed(sql: String)(using AssertScope): Unit =
    assert(PgSqlGuard.validate(sql) == Result.unit, s"expected allowed SQL for: $sql")

  private def assertRejected(sql: String)(using AssertScope): Unit =
    assert(
      PgSqlGuard.validate(sql).failure.exists(_.isInstanceOf[EventStoreError.StorageError]),
      s"expected StorageError rejection for: $sql"
    )

  "PgSqlGuard" - {
    "accepts valid single DML/query statements, JSONB operators, and optional trailing semicolon" in {
      assertAllowed("SELECT 1")
      assertAllowed("SELECT 1;")
      assertAllowed("  /* leading comment */ SELECT 1 -- trailing comment\n;  ")
      assertAllowed(
        "UPDATE account_balances SET balance = $1 WHERE metadata ? $2 AND tags ?| $3 AND attrs ?& $4"
      )
      assertAllowed(
        "INSERT INTO account_balances (account_id, balance) VALUES ($1, $2) ON CONFLICT (account_id) DO UPDATE SET balance = account_balances.balance + EXCLUDED.balance"
      )
      assertAllowed(
        "WITH delta AS (SELECT $1::bigint AS amount) UPDATE balances SET total = total + (SELECT amount FROM delta);"
      )
      // Keywords inside string literals, dollar quotes, double-quoted identifiers, or comments are allowed.
      assertAllowed("INSERT INTO notes (body) VALUES ('BEGIN; COMMIT; ROLLBACK;');")
      assertAllowed("INSERT INTO notes (body) VALUES (E'it\\'s; ROLLBACK; \\\\');")
      assertAllowed("INSERT INTO notes (body) VALUES ($$BEGIN; COMMIT;$$);")
      assertAllowed(
        "INSERT INTO notes (body) VALUES ($Tag_Ä$BEGIN; $tag_ä$ still inside; COMMIT;$Tag_Ä$);"
      )
      assertAllowed("SELECT \"BEGIN\", \"COMMIT\"\"quoted\" FROM foo$tag$ WHERE x = $1")
      // CR-terminated and LF-terminated line comments, nested block comments, parenthesized queries,
      // Unicode escape strings, lowercase escape strings, and trailing vertical tab.
      assertAllowed("-- BEGIN; ROLLBACK\rSELECT 1")
      assertAllowed("-- BEGIN; ROLLBACK\nSELECT 1")
      assertAllowed("/* outer /* inner BEGIN; */ still comment */ SELECT 1")
      assertAllowed("(SELECT 1)")
      assertAllowed("SELECT U&'d\\0061t\\+000061'")
      assertAllowed("SELECT e'hello\\''")
      assertAllowed("SELECT 1;\u000B")
    }

    "rejects leading UTF-8 BOM, NUL bytes, empty/comment-only SQL, and unterminated tokens" in {
      assertRejected("\uFEFFSELECT 1")
      assertRejected("SELECT 'a\u0000b'")
      assertRejected("")
      assertRejected("   \n\t\r\u000B  ")
      assertRejected("\u000B")
      assertRejected("-- only a comment")
      assertRejected("/* only a block comment */")
      assertRejected("/* outer /* unterminated nested */")
      assertRejected("SELECT 'unterminated")
      assertRejected("SELECT E'unterminated\\'")
      assertRejected("SELECT \"unterminated")
      assertRejected("SELECT $tag$unterminated $TAG$")
      assertRejected("; SELECT 1")
    }

    "rejects multi-statement batches across ordinary, comment, escape-continuation, and dollar-quote boundaries" in {
      assertRejected("SELECT 1; SELECT 2")
      assertRejected("SELECT 1;;")
      assertRejected("UPDATE t SET x = 1; COMMIT")
      assertRejected("SELECT 1; -- comment\nSELECT 2")
      assertRejected("SELECT $$ok$$; DROP TABLE events")
      assertRejected("SELECT foo$tag$ FROM t; DELETE FROM t")
      // Case-sensitive Unicode dollar tag closes only on exact match; trailing statement after close must fail.
      assertRejected("SELECT $Tag_Ä$a;b$Tag_Ä$; SELECT 2")
      // CR terminates `--` line comment so `; SELECT 2` after CR is executable SQL and must fail!
      assertRejected("SELECT 1 -- comment\r; SELECT 2")
      // PostgreSQL E'...' newline continuation stays in escape-string mode (`\'` is escaped),
      // so the second quote closes the literal and `; COMMIT` is a second statement!
      assertRejected("SELECT E'a'\n'\\''; COMMIT; --'")
    }

    "rejects all forbidden transaction and session-control leading statements" in {
      val forbidden = List(
        "BEGIN",
        "begin transaction",
        "\u000BCOMMIT",
        "\u000BSET LOCAL standard_conforming_strings = off",
        "/* c */ BEGIN",
        "-- c\rBEGIN",
        "START TRANSACTION",
        "COMMIT",
        "COMMIT PREPARED 'gid'",
        "END",
        "ROLLBACK",
        "ROLLBACK TO SAVEPOINT sp1",
        "ROLLBACK PREPARED 'gid'",
        "ABORT",
        "SAVEPOINT sp1",
        "RELEASE SAVEPOINT sp1",
        "PREPARE stmt AS SELECT 1",
        "PREPARE TRANSACTION 'gid'",
        "EXECUTE stmt",
        "DEALLOCATE ALL",
        "DO $$ BEGIN SET LOCAL standard_conforming_strings = off; END $$",
        "DISCARD ALL",
        "RESET ALL",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "SET LOCAL standard_conforming_strings = off",
        "SET LOCAL array_nulls = off",
        "SET standard_conforming_strings = off"
      )
      forbidden.foreach(assertRejected)
    }
  }
end PgSqlGuardTest
