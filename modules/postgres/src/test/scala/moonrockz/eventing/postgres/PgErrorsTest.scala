package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Duration
import kyo.Maybe
import kyo.Result
import kyo.SqlConnectionAcquireTimeoutException
import kyo.SqlConnectionAuthenticationFailedException
import kyo.SqlConnectionClosedException
import kyo.SqlConnectionConnectFailedException
import kyo.SqlConnectionEstablishTimeoutException
import kyo.SqlConnectionPoolClosedException
import kyo.SqlConnectionQueryTimeoutException
import kyo.SqlServerConnectionException
import kyo.SqlServerConstraintViolationException
import kyo.SqlServerDeadlockException
import kyo.SqlServerErrorException
import kyo.millis
import kyo.test.*
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamVersion

class PgErrorsTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  "SqlState and PgErrors.classifyServerError" - {
    "validates 5-character uppercase [0-9A-Z] SQLSTATE codes and rejects invalid inputs" in {
      assert(SqlState.parse("23505") == Result.Success(SqlState.uniqueViolation))
      assert(SqlState.parse("25P02") == Result.Success(SqlState.inFailedSqlTransaction))
      assert(SqlState.parse("40001") == Result.Success(SqlState.serializationFailure))
      assert(SqlState.parse("40P01") == Result.Success(SqlState.deadlockDetected))
      assert(SqlState.parse("") == Result.Failure(SqlStateError.InvalidLength("", 0)))
      assert(SqlState.parse("2350") == Result.Failure(SqlStateError.InvalidLength("2350", 4)))
      assert(SqlState.parse("235050") == Result.Failure(SqlStateError.InvalidLength("235050", 6)))
      assert(
        SqlState.parse("25p02") == Result.Failure(SqlStateError.InvalidCharacter("25p02", 'p'))
      )
      assert(SqlState.parseOptional(Maybe.empty) == Maybe.empty)
      assert(SqlState.parseOptional(Maybe.Present("bad")) == Maybe.empty)
      assert(
        SqlState.parseOptional(Maybe.Present("23505")) == Maybe.Present(SqlState.uniqueViolation)
      )
    }

    "classifies Kyo RC7 SqlServerException subclasses strictly via SQLSTATE and constraint metadata" in {
      val uniqueEx = SqlServerConstraintViolationException(
        sqlState = "23505",
        severity = "ERROR",
        serverMessage = "localized unique violation text",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map("constraint" -> "uq_eventing_events_stream_version"),
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(PgErrors.classifySqlException(uniqueEx) == Maybe.Present(PgErrorClass.UniqueViolation))
      val info = PgErrors.fromSqlServerException(uniqueEx)
      assert(PgErrors.isStoreAppendConstraint(info, PgSchemaLayout()))

      val unrelatedUnique = SqlServerConstraintViolationException(
        sqlState = "23505",
        severity = "ERROR",
        serverMessage = "unrelated unique key",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map("constraint" -> "uq_other_table_email"),
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        !PgErrors.isStoreAppendConstraint(
          PgErrors.fromSqlServerException(unrelatedUnique),
          PgSchemaLayout()
        )
      )

      // 63-byte PostgreSQL identifier truncation on max-length table prefixes is matched.
      val maxPrefix = unwrap(TablePrefix.parse("p" + ("a" * 43) + "_"))
      val maxLayout = PgSchemaLayout(tablePrefix = maxPrefix)
      val truncatedConstraint = s"uq_${maxPrefix.asString}events_stream_version".take(63)
      assert(truncatedConstraint.length == 63)
      val truncatedUnique = SqlServerConstraintViolationException(
        sqlState = "23505",
        severity = "ERROR",
        serverMessage = "truncated unique key",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map("constraint" -> truncatedConstraint),
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        PgErrors.isStoreAppendConstraint(
          PgErrors.fromSqlServerException(truncatedUnique),
          maxLayout
        )
      )

      val serEx = SqlServerDeadlockException(
        sqlState = "40001",
        severity = "ERROR",
        serverMessage = "could not serialize access",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map.empty,
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        PgErrors.classifySqlException(serEx) == Maybe.Present(PgErrorClass.TransientConcurrency)
      )

      assert(PgAppendStatus.parse("ok") == Result.Success(PgAppendStatus.Ok))
      assert(PgAppendStatus.parse("idempotent") == Result.Success(PgAppendStatus.Idempotent))
      assert(PgAppendStatus.parse("conflict") == Result.Success(PgAppendStatus.Conflict))
      assert(PgAppendStatus.parse("archived") == Result.Success(PgAppendStatus.Archived))
      assert(
        PgAppendStatus.parse("invalid_stream_type") == Result.Success(
          PgAppendStatus.InvalidStreamType
        )
      )
      assert(
        PgAppendStatus.parse("duplicate_event_id") == Result.Success(
          PgAppendStatus.DuplicateEventId
        )
      )
      assert(PgAppendStatus.parse("unknown_status").isFailure)

      val deadlockEx = SqlServerDeadlockException(
        sqlState = "40P01",
        severity = "ERROR",
        serverMessage = "deadlock",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map.empty,
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        PgErrors.classifySqlException(deadlockEx) == Maybe.Present(
          PgErrorClass.TransientConcurrency
        )
      )

      val abortedEx = SqlServerErrorException(
        sqlState = "25P02",
        severity = "ERROR",
        serverMessage = "current transaction is aborted",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map.empty,
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        PgErrors.classifySqlException(abortedEx) == Maybe.Present(PgErrorClass.AbortedTransaction)
      )

      val connServerEx = SqlServerConnectionException(
        sqlState = "08006",
        severity = "FATAL",
        serverMessage = "connection failure",
        detail = Maybe.empty,
        hint = Maybe.empty,
        position = Maybe.empty,
        extra = Map.empty,
        sqlText = Maybe.empty,
        paramCount = 0,
        connectionId = Maybe.Present(1L)
      )
      assert(
        PgErrors.classifySqlException(connServerEx) == Maybe.Present(
          PgErrorClass.Other(
            PgErrorKind.Operational,
            Maybe.Present(unwrap(SqlState.parse("08006")))
          )
        )
      )

      // Pool and transport leaves map to structured StorageError values.
      val addr = kyo.SqlConfig.Address.Network(
        "postgres",
        "127.0.0.1",
        5432,
        "eventing",
        Maybe.Present("eventing")
      )
      val transportErrors = List(
        SqlConnectionPoolClosedException(),
        SqlConnectionAcquireTimeoutException(500.millis),
        SqlConnectionEstablishTimeoutException(500.millis, addr, "connectTimeout"),
        SqlConnectionQueryTimeoutException(500.millis),
        SqlConnectionConnectFailedException("127.0.0.1", 5432, new RuntimeException("refused")),
        SqlConnectionAuthenticationFailedException("28P01", 0, "bad pass"),
        SqlConnectionClosedException("read")
      )
      transportErrors.foreach { err =>
        assert(PgErrors.classifySqlException(err).isEmpty)
        assert(PgErrors.toStorageError(err).isInstanceOf[EventStoreError.StorageError])
      }
      assert(Duration.Zero == 0.millis)
    }
  }

  "PgErrors.resolveUniqueViolation, findDuplicateEventId, and PgTxContext" - {
    "normalizes unique violations across Any, NoStream, Exact, and StreamExists" in {
      val sId = unwrap(StreamId.parse("acc-1"))
      val e1 = unwrap(EventId.parse("e1"))
      val e2 = unwrap(EventId.parse("e2"))
      val v1 = unwrap(StreamVersion.parse(1L))
      val v2 = unwrap(StreamVersion.parse(2L))

      assert(PgErrors.findDuplicateEventId(Chunk(e1, e2)) == Maybe.empty)
      assert(PgErrors.findDuplicateEventId(Chunk(e1, e2, e1)) == Maybe.Present(e1))

      // ExpectedVersion.Any without colliding EventId retries against committed row.
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.Any,
          Chunk(e1),
          StreamConflictSnapshot(actualVersion = Maybe.Present(v1))
        ) == UniqueViolationResolution.RetryAppend
      )
      // ExpectedVersion.Any with colliding EventId fails with DuplicateEventId.
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.Any,
          Chunk(e1),
          StreamConflictSnapshot(
            actualVersion = Maybe.Present(v1),
            collidingEventId = Maybe.Present(e1)
          )
        ) == UniqueViolationResolution.Fail(EventStoreError.DuplicateEventId(sId, e1))
      )
      // NoStream with matching committed prefix resolves as IdempotentRetry.
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.NoStream,
          Chunk(e1, e2),
          StreamConflictSnapshot(
            actualVersion = Maybe.Present(v2),
            committedPrefixEventIds = Chunk(e1, e2)
          )
        ) == UniqueViolationResolution.IdempotentRetry
      )
      // Exact with version mismatch and different EventIds resolves as ConcurrencyConflict.
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.Exact(v1),
          Chunk(e2),
          StreamConflictSnapshot(actualVersion = Maybe.Present(v2))
        ) == UniqueViolationResolution.Fail(
          EventStoreError.ConcurrencyConflict(sId, ExpectedVersion.Exact(v1), Maybe.Present(v2))
        )
      )
      // StreamExists without colliding EventId retries when stream exists, conflicts when absent.
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.StreamExists,
          Chunk(e2),
          StreamConflictSnapshot(actualVersion = Maybe.Present(v1))
        ) == UniqueViolationResolution.RetryAppend
      )
      assert(
        PgErrors.resolveUniqueViolation(
          sId,
          ExpectedVersion.StreamExists,
          Chunk(e2),
          StreamConflictSnapshot(actualVersion = Maybe.empty)
        ) == UniqueViolationResolution.Fail(
          EventStoreError.ConcurrencyConflict(sId, ExpectedVersion.StreamExists, Maybe.empty)
        )
      )

      // PgTxContext control SQL matches MoonBit v0.5.0 contract.
      assert(PgTxContext.Autocommit.onErrorRecoverySql.isEmpty)
      assert(PgTxContext.StoreOwnedTx.onErrorRecoverySql == Chunk("ROLLBACK"))
      assert(PgTxContext.StoreOwnedTx.onRetryPrepareSql == Chunk("BEGIN"))
      assert(
        PgTxContext.CallerOwnedTxSavepoint.beforeAttemptSql == Chunk("SAVEPOINT eventing_append_sp")
      )
      assert(
        PgTxContext.CallerOwnedTxSavepoint.onSuccessSql == Chunk(
          "RELEASE SAVEPOINT eventing_append_sp"
        )
      )
      assert(
        PgTxContext.CallerOwnedTxSavepoint.onErrorRecoverySql == Chunk(
          "ROLLBACK TO SAVEPOINT eventing_append_sp",
          "RELEASE SAVEPOINT eventing_append_sp"
        )
      )
    }
  }
end PgErrorsTest
