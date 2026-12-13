package moonrockz.eventing.sqlite

import kyo.Result
import kyo.test.Test
import moonrockz.eventing.EventStoreError

class SqliteSqlGuardTest extends Test:

  "SqliteSqlGuard" - {
    "accepts valid single DML/DDL statements including trailing semicolons, comments, and quoted literals" in {
      val valid = List(
        "SELECT 1",
        "SELECT 1;",
        "SELECT 1; -- trailing line comment",
        "SELECT 1 ; /* trailing block comment */ ",
        "/* leading block */ INSERT INTO t (a) VALUES ('COMMIT; ROLLBACK; OR ROLLBACK')",
        "-- leading line\nUPDATE t SET msg = 'it''s a COMMIT; ON CONFLICT ROLLBACK' WHERE id = 1",
        """INSERT INTO "BEGIN; COMMIT" (a) VALUES ("ON CONFLICT ROLLBACK")""",
        """INSERT INTO "a""b;COMMIT" (x) VALUES (1)""",
        "INSERT INTO [ROLLBACK; COMMIT] (x) VALUES (1)",
        "INSERT INTO `BEGIN``;ROLLBACK` (x) VALUES (1)",
        "INSERT OR REPLACE INTO t (id, v) VALUES (?, ?)",
        "INSERT OR IGNORE INTO t (id, v) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "WITH cte AS (SELECT 1 AS x) INSERT INTO t (x) SELECT x FROM cte",
        "CREATE TABLE IF NOT EXISTS t (id TEXT PRIMARY KEY, n INTEGER NOT NULL) STRICT"
      )
      valid.foreach { sql =>
        assert(SqliteSqlGuard.validate(sql) == Result.unit)
      }
    }

    "rejects empty, whitespace-only, comment-only, and leading/double semicolon SQL" in {
      val invalid = List(
        "",
        "   \t\r\n\f  ",
        "\uFEFF",
        "\uFEFF;",
        "-- only line comment",
        "/* only block comment */",
        ";",
        " ; SELECT 1",
        "SELECT 1;;",
        "SELECT 1; ;",
        "/* comment */ ;"
      )
      invalid.foreach { sql =>
        assert(SqliteSqlGuard.validate(sql) match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
    }

    "rejects multi-statement SQL, triggers, and transaction/session control statements in any case" in {
      val invalid = List(
        "BEGIN",
        "begin immediate",
        "BEGIN EXCLUSIVE TRANSACTION",
        "COMMIT",
        "\uFEFFCOMMIT",
        "\uFEFF\uFEFFROLLBACK",
        "/* lead */\uFEFFCOMMIT",
        "commit transaction",
        "END",
        "end transaction",
        "ROLLBACK",
        "rollback to sp1",
        "SAVEPOINT sp1",
        "RELEASE sp1",
        "ATTACH DATABASE ':memory:' AS aux",
        "DETACH DATABASE aux",
        "VACUUM",
        "PRAGMA journal_mode = DELETE",
        "/* lead */ -- line\n  PrAgMa foreign_keys = OFF",
        "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
        "INSERT INTO t VALUES ('a''b'); COMMIT",
        """INSERT INTO "a""b" VALUES (1); ROLLBACK""",
        "INSERT INTO `a``b` VALUES (1); VACUUM",
        "INSERT INTO [a] VALUES (1); DETACH aux",
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT RAISE(ROLLBACK, 'x'); END"
      )
      invalid.foreach { sql =>
        assert(SqliteSqlGuard.validate(sql) match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
    }

    "rejects OR ROLLBACK and ON CONFLICT ROLLBACK even across comments, CTEs, and mixed case" in {
      val invalid = List(
        "INSERT OR ROLLBACK INTO t (a) VALUES (1)",
        "INSERT OR \uFEFF ROLLBACK INTO t (a) VALUES (1)",
        "UPDATE OR /* comment */ rollback t SET a = 1",
        "WITH cte AS (SELECT 1) INSERT OR ROLLBACK INTO t SELECT * FROM cte",
        "CREATE TABLE t (id INTEGER PRIMARY KEY ON CONFLICT ROLLBACK)",
        "CREATE TABLE t (id INTEGER PRIMARY KEY ON /* c1 */ CONFLICT -- c2\n rollback)"
      )
      invalid.foreach { sql =>
        assert(SqliteSqlGuard.validate(sql) match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
    }

    "rejects unterminated quotes, brackets, and block comments" in {
      val invalid = List(
        "SELECT 'unterminated",
        "SELECT 'escaped '' still open",
        """SELECT "unterminated""",
        "SELECT `unterminated",
        "SELECT [unterminated",
        "/* unterminated block comment SELECT 1"
      )
      invalid.foreach { sql =>
        assert(SqliteSqlGuard.validate(sql) match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
    }
  }
end SqliteSqlGuardTest
