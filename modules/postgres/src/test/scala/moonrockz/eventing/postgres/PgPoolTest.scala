package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Fiber
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlClient
import kyo.SqlConfig
import kyo.SqlConnectionPoolClosedException
import kyo.SqlException
import kyo.SqlServerErrorException
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.EventStoreError

class PgPoolTest extends Test:
  private val sampleConn: PgConnectionConfig =
    PgConnectionConfig
      .parse(host = "127.0.0.1", port = 5432, user = "eventing", database = "eventing") match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  "PgPool.mapSqlException" - {
    "preserves SQLSTATE for SqlServerException and formats generic driver errors" in {
      val serverErr = SqlServerErrorException(
        sqlState = "23505",
        severity = "ERROR",
        serverMessage = "duplicate key",
        detail = kyo.Maybe.empty,
        hint = kyo.Maybe.empty,
        position = kyo.Maybe.empty,
        extra = Map.empty,
        sqlText = kyo.Maybe.empty,
        paramCount = 0,
        connectionId = kyo.Maybe.Present(1L)
      )
      PgPool.mapSqlException(serverErr) match
        case EventStoreError.StorageError(msg) =>
          assert(msg.contains("23505"))
          assert(msg.contains("duplicate key"))
        case other => assert(false, s"unexpected: $other")

      val driverErr = SqlConnectionPoolClosedException()
      PgPool.mapSqlException(driverErr) match
        case EventStoreError.StorageError(msg) =>
          assert(msg.contains("PostgreSQL driver error"))
        case other => assert(false, s"unexpected: $other")
    }
  }

  "PgPool.openWith" - {
    "maps typed SqlException failures from backend.open into EventStoreError.StorageError" in {
      val failingBackend = new PgBackendPort:
        override def open(
            url: SqlConfig.Url,
            config: SqlConfig
        ): SqlClient < (Async & Scope & Abort[SqlException]) =
          Abort.fail(SqlConnectionPoolClosedException())

      Abort
        .run[EventStoreError](PgPool.openWith(sampleConn, PoolConfig.default, failingBackend))
        .map {
          case Result.Failure(EventStoreError.StorageError(msg)) =>
            assert(msg.contains("PostgreSQL driver error"))
          case other => assert(false, s"unexpected: $other")
        }
    }

    "maps panics during backend.open into EventStoreError.StorageError" in {
      val panickingBackend = new PgBackendPort:
        override def open(
            url: SqlConfig.Url,
            config: SqlConfig
        ): SqlClient < (Async & Scope & Abort[SqlException]) =
          Abort.panic(new RuntimeException("boom-connect"))

      Abort
        .run[EventStoreError](PgPool.openWith(sampleConn, PoolConfig.default, panickingBackend))
        .map {
          case Result.Failure(EventStoreError.StorageError(msg)) =>
            assert(msg.contains("boom-connect"))
          case other => assert(false, s"unexpected: $other")
        }
    }

    "cancels promptly without hanging if interrupted while backend.open is blocked" in {
      for
        started <- Promise.init[Unit, Any]
        cancelled <- Promise.init[Unit, Any]
        never <- Promise.init[Unit, Any]
        blockingBackend = new PgBackendPort:
          override def open(
              url: SqlConfig.Url,
              config: SqlConfig
          ): SqlClient < (Async & Scope & Abort[SqlException]) =
            Scope
              .ensure(cancelled.completeUnitDiscard)
              .andThen(started.completeUnitDiscard)
              .andThen(never.get)
              .andThen(Abort.fail(SqlConnectionPoolClosedException()))
        fiber <- Fiber.initUnscoped(
          Abort.run[EventStoreError](
            PgPool.openWith(sampleConn, PoolConfig.default, blockingBackend)
          )
        )
        _ <- started.get
        _ <- fiber.interrupt.unit
        _ <- cancelled.get
        res <- fiber.getResult
      yield assert(res.isPanic)
    }
  }
end PgPoolTest
