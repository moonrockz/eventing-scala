package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.SqlConnectionAcquireTimeoutException
import kyo.SqlConnectionAuthenticationFailedException
import kyo.SqlConnectionClosedException
import kyo.SqlConnectionConnectFailedException
import kyo.SqlConnectionEstablishTimeoutException
import kyo.SqlConnectionPoolClosedException
import kyo.SqlConnectionQueryTimeoutException
import kyo.SqlException
import kyo.SqlServerConnectionException
import kyo.SqlServerConstraintViolationException
import kyo.SqlServerDeadlockException
import kyo.SqlServerErrorException
import kyo.SqlServerException
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamVersion
import scala.annotation.tailrec

/** Parse failure returned when constructing a `SqlState` from invalid text. */
enum SqlStateError derives CanEqual:
  case InvalidLength(input: String, actualLength: Int)
  case InvalidCharacter(input: String, ch: Char)
end SqlStateError

/** A validated 5-character PostgreSQL SQLSTATE code (`[0-9A-Z]{5}`, for example `"23505"`). */
final case class SqlState private (code: String) derives CanEqual:
  /** Returns the 5-character SQLSTATE code string. */
  def asString: String = code

  override def toString: String = code
end SqlState

object SqlState:
  /** PostgreSQL `unique_violation` (`23505`). */
  val uniqueViolation: SqlState = new SqlState("23505")

  /** PostgreSQL `in_failed_sql_transaction` (`25P02`). */
  val inFailedSqlTransaction: SqlState = new SqlState("25P02")

  /** PostgreSQL `serialization_failure` (`40001`). */
  val serializationFailure: SqlState = new SqlState("40001")

  /** PostgreSQL `deadlock_detected` (`40P01`). */
  val deadlockDetected: SqlState = new SqlState("40P01")

  /** PostgreSQL `lock_not_available` (`55P03`). */
  val lockNotAvailable: SqlState = new SqlState("55P03")

  /** PostgreSQL `query_canceled` (`57014`). */
  val queryCanceled: SqlState = new SqlState("57014")

  /** PostgreSQL `admin_shutdown` (`57P01`). */
  val adminShutdown: SqlState = new SqlState("57P01")

  private def isSqlStateChar(c: Char): Boolean =
    (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z')

  /** Parses raw text into a validated 5-character uppercase ASCII `[0-9A-Z]{5}` `SqlState`. */
  def parse(code: String): Result[SqlStateError, SqlState] =
    val len = code.length
    @tailrec
    def checkChars(idx: Int): Result[SqlStateError, Unit] =
      if idx >= len then Result.unit
      else
        val ch = code.charAt(idx)
        if !isSqlStateChar(ch) then Result.fail(SqlStateError.InvalidCharacter(code, ch))
        else checkChars(idx + 1)

    checkChars(0).flatMap { _ =>
      if len != 5 then Result.fail(SqlStateError.InvalidLength(code, len))
      else Result.succeed(new SqlState(code))
    }

  /** Smart constructor alias matching Wave A-D conventions. */
  def apply(code: String): Result[SqlStateError, SqlState] = parse(code)

  /** Parses an optional raw SQLSTATE string, returning `Maybe.empty` when absent or invalid. */
  def parseOptional(raw: Maybe[String]): Maybe[SqlState] =
    raw match
      case Maybe.Absent     => Maybe.empty
      case Maybe.Present(s) => parse(s).value

  given Ordering[SqlState] = Ordering.by(_.code)
end SqlState

/** Coarse server error category decoupled from driver-specific exception classes. */
enum PgErrorKind derives CanEqual:
  case Interface
  case Database
  case Data
  case Operational
  case Integrity
  case Programming
  case Internal
  case NotSupported
end PgErrorKind

/** Structured PostgreSQL server error metadata extracted from `kyo.SqlServerException`.
  *
  * Intentionally omits free-form localized message text so error classification never depends on
  * fragile message-string matching.
  */
final case class PgServerErrorInfo(
    kind: PgErrorKind,
    sqlState: Maybe[SqlState] = Maybe.empty,
    constraintName: Maybe[String] = Maybe.empty,
    vendorCode: Maybe[Int] = Maybe.empty
) derives CanEqual

object PgServerErrorInfo:
  /** Constructs a `PgServerErrorInfo` from raw optional SQLSTATE text. */
  def fromRaw(
      kind: PgErrorKind,
      sqlState: Maybe[String] = Maybe.empty,
      constraintName: Maybe[String] = Maybe.empty,
      vendorCode: Maybe[Int] = Maybe.empty
  ): PgServerErrorInfo =
    PgServerErrorInfo(
      kind = kind,
      sqlState = SqlState.parseOptional(sqlState),
      constraintName = constraintName,
      vendorCode = vendorCode
    )
end PgServerErrorInfo

/** Structured classification of a PostgreSQL server error derived exclusively from `PgErrorKind`,
  * `SqlState`, and `vendorCode`.
  */
enum PgErrorClass derives CanEqual:
  case UniqueViolation
  case AbortedTransaction
  case TransientConcurrency
  case Other(kind: PgErrorKind, sqlState: Maybe[SqlState])
end PgErrorClass

/** Status discriminator returned by the `append_events` PL/pgSQL routine. */
enum PgAppendStatus derives CanEqual:
  case Ok
  case Idempotent
  case Conflict
  case Archived
  case InvalidStreamType
  case DuplicateEventId
end PgAppendStatus

object PgAppendStatus:
  /** Parses a SQL `status` string returned by `append_events`. */
  def parse(raw: String): Result[EventStoreError, PgAppendStatus] =
    raw match
      case "ok"                  => Result.succeed(PgAppendStatus.Ok)
      case "idempotent"          => Result.succeed(PgAppendStatus.Idempotent)
      case "conflict"            => Result.succeed(PgAppendStatus.Conflict)
      case "archived"            => Result.succeed(PgAppendStatus.Archived)
      case "invalid_stream_type" => Result.succeed(PgAppendStatus.InvalidStreamType)
      case "duplicate_event_id"  => Result.succeed(PgAppendStatus.DuplicateEventId)
      case _                     =>
        Result.fail(EventStoreError.StorageError(s"unknown append_events status '$raw'"))
end PgAppendStatus

/** Observed committed stream state inspected after recovering from a `SQLSTATE 23505` violation. */
final case class StreamConflictSnapshot(
    actualVersion: Maybe[StreamVersion] = Maybe.empty,
    committedPrefixEventIds: Chunk[EventId] = Chunk.empty,
    collidingEventId: Maybe[EventId] = Maybe.empty
) derives CanEqual

/** Pure resolution outcome for a recovered `SQLSTATE 23505` unique violation. */
enum UniqueViolationResolution derives CanEqual:
  case RetryAppend
  case IdempotentRetry
  case Fail(error: EventStoreError)
end UniqueViolationResolution

/** Transaction ownership context controlling `SQLSTATE 23505` recovery before post-conflict
  * inspection or retry so PostgreSQL never enters `SQLSTATE 25P02` (`in_failed_sql_transaction`).
  */
enum PgTxContext derives CanEqual:
  case Autocommit
  case StoreOwnedTx
  case CallerOwnedTxSavepoint

  /** Returns the control SQL statements to run immediately before an append attempt. */
  def beforeAttemptSql: Chunk[String] =
    this match
      case Autocommit | StoreOwnedTx => Chunk.empty
      case CallerOwnedTxSavepoint    => Chunk("SAVEPOINT eventing_append_sp")

  /** Returns the control SQL statements to run immediately after a successful append attempt. */
  def onSuccessSql: Chunk[String] =
    this match
      case Autocommit | StoreOwnedTx => Chunk.empty
      case CallerOwnedTxSavepoint    => Chunk("RELEASE SAVEPOINT eventing_append_sp")

  /** Returns the control SQL statements to recover transaction state after an error before
    * post-conflict inspection or retry, preventing `SQLSTATE 25P02`.
    */
  def onErrorRecoverySql: Chunk[String] =
    this match
      case Autocommit             => Chunk.empty
      case StoreOwnedTx           => Chunk("ROLLBACK")
      case CallerOwnedTxSavepoint =>
        Chunk(
          "ROLLBACK TO SAVEPOINT eventing_append_sp",
          "RELEASE SAVEPOINT eventing_append_sp"
        )

  /** Returns the control SQL statements to prepare a fresh attempt after `RetryAppend`. */
  def onRetryPrepareSql: Chunk[String] =
    this match
      case Autocommit | CallerOwnedTxSavepoint => Chunk.empty
      case StoreOwnedTx                        => Chunk("BEGIN")
end PgTxContext

/** Pure error classification, duplicate detection, unique-violation normalization, and
  * `kyo-sql-postgres` exception bridging.
  */
object PgErrors:
  /** Classifies structured PostgreSQL server error metadata without inspecting message text. */
  def classifyServerError(info: PgServerErrorInfo): PgErrorClass =
    if info.kind == PgErrorKind.Integrity &&
      info.sqlState == Maybe.Present(SqlState.uniqueViolation) &&
      info.vendorCode.isEmpty
    then PgErrorClass.UniqueViolation
    else
      info.sqlState match
        case Maybe.Present(state) if state == SqlState.inFailedSqlTransaction =>
          PgErrorClass.AbortedTransaction
        case Maybe.Present(state)
            if state == SqlState.serializationFailure || state == SqlState.deadlockDetected =>
          PgErrorClass.TransientConcurrency
        case other =>
          PgErrorClass.Other(info.kind, other)

  /** Scans a batch of `EventId` values before touching PostgreSQL and returns the first duplicated
    * `EventId` in encounter order, or `Maybe.empty` when all IDs are distinct.
    */
  def findDuplicateEventId(eventIds: Chunk[EventId]): Maybe[EventId] =
    val n = eventIds.length
    @tailrec
    def loop(idx: Int, seen: Set[EventId]): Maybe[EventId] =
      if idx >= n then Maybe.empty
      else
        val id = eventIds(idx)
        if seen.contains(id) then Maybe.Present(id)
        else loop(idx + 1, seen + id)
    loop(0, Set.empty)

  /** Deterministically normalizes a recovered `SQLSTATE 23505` unique violation using `expected`,
    * the incoming `EventId` batch, and the post-conflict `StreamConflictSnapshot`.
    */
  def resolveUniqueViolation(
      streamId: StreamId,
      expected: ExpectedVersion,
      incomingEventIds: Chunk[EventId],
      snapshot: StreamConflictSnapshot
  ): UniqueViolationResolution =
    expected match
      case ExpectedVersion.Any =>
        snapshot.collidingEventId match
          case Maybe.Present(eventId) =>
            UniqueViolationResolution.Fail(EventStoreError.DuplicateEventId(streamId, eventId))
          case Maybe.Absent =>
            UniqueViolationResolution.RetryAppend
      case ExpectedVersion.NoStream | ExpectedVersion.Exact(_) =>
        if incomingEventIds.nonEmpty && snapshot.committedPrefixEventIds == incomingEventIds then
          UniqueViolationResolution.IdempotentRetry
        else if expected.matches(snapshot.actualVersion) then
          snapshot.collidingEventId match
            case Maybe.Present(eventId) =>
              UniqueViolationResolution.Fail(EventStoreError.DuplicateEventId(streamId, eventId))
            case Maybe.Absent =>
              UniqueViolationResolution.Fail(
                EventStoreError.ConcurrencyConflict(streamId, expected, snapshot.actualVersion)
              )
        else
          UniqueViolationResolution.Fail(
            EventStoreError.ConcurrencyConflict(streamId, expected, snapshot.actualVersion)
          )
      case ExpectedVersion.StreamExists =>
        snapshot.collidingEventId match
          case Maybe.Present(eventId) =>
            UniqueViolationResolution.Fail(EventStoreError.DuplicateEventId(streamId, eventId))
          case Maybe.Absent =>
            snapshot.actualVersion match
              case Maybe.Present(_) => UniqueViolationResolution.RetryAppend
              case Maybe.Absent     =>
                UniqueViolationResolution.Fail(
                  EventStoreError.ConcurrencyConflict(streamId, expected, Maybe.empty)
                )

  /** Extracts structured `PgServerErrorInfo` from a `kyo.SqlServerException` strictly using wire
    * `sqlState` and `extra.get("constraint")` (never message text).
    */
  def fromSqlServerException(err: SqlServerException): PgServerErrorInfo =
    val kind = err match
      case _: SqlServerConstraintViolationException => PgErrorKind.Integrity
      case _: SqlServerDeadlockException            => PgErrorKind.Operational
      case _: SqlServerConnectionException          => PgErrorKind.Operational
      case _: SqlServerErrorException               =>
        if err.sqlState.startsWith("23") then PgErrorKind.Integrity
        else if err.sqlState.startsWith("22") then PgErrorKind.Data
        else if err.sqlState.startsWith("42") then PgErrorKind.Programming
        else if err.sqlState.startsWith("08") || err.sqlState.startsWith("53") ||
          err.sqlState.startsWith("57") || err.sqlState.startsWith("40")
        then PgErrorKind.Operational
        else PgErrorKind.Database
      case _ =>
        if err.sqlState.startsWith("23") then PgErrorKind.Integrity
        else PgErrorKind.Database
    val constraint = Maybe.fromOption(err.extra.get("constraint"))
    PgServerErrorInfo.fromRaw(
      kind = kind,
      sqlState = Maybe.Present(err.sqlState),
      constraintName = constraint,
      vendorCode = Maybe.empty
    )

  /** Classifies a `kyo.SqlException` into `Maybe[PgErrorClass]` when it is a server error. */
  def classifySqlException(err: SqlException): Maybe[PgErrorClass] =
    err match
      case server: SqlServerException =>
        Maybe.Present(classifyServerError(fromSqlServerException(server)))
      case _ =>
        Maybe.empty

  /** Returns whether a `SQLSTATE 23505` server error belongs to this layout's event/stream
    * constraints (or lacks constraint metadata) rather than an unrelated table constraint.
    */
  def isStoreAppendConstraint(info: PgServerErrorInfo, layout: PgSchemaLayout): Boolean =
    info.constraintName match
      case Maybe.Absent        => true
      case Maybe.Present(name) =>
        val p = layout.tablePrefix.asString
        val expected = Set(
          s"${layout.streamsTableName}_pkey",
          s"uq_${p}events_stream_version",
          s"uq_${p}events_event_id"
        )
        // PostgreSQL truncates identifiers at 63 bytes, so match truncated constraint names too.
        expected.exists(e => e.take(63) == name)

  /** Maps any `kyo.SqlException` (server, pool, or transport leaf) to a structured
    * `EventStoreError.StorageError`.
    */
  def toStorageError(err: SqlException): EventStoreError =
    err match
      case server: SqlServerException =>
        val constraintSuffix = server.extra.get("constraint").fold("")(c => s" [constraint=$c]")
        EventStoreError.StorageError(
          s"PostgreSQL server error (SQLSTATE ${server.sqlState}$constraintSuffix): ${server.serverMessage}"
        )
      case _: SqlConnectionPoolClosedException =>
        EventStoreError.StorageError("PostgreSQL connection pool is closed")
      case e: SqlConnectionAcquireTimeoutException =>
        EventStoreError.StorageError(s"PostgreSQL pool acquire timed out (${e.message})")
      case e: SqlConnectionEstablishTimeoutException =>
        EventStoreError.StorageError(s"PostgreSQL connection establish timed out (${e.message})")
      case e: SqlConnectionQueryTimeoutException =>
        EventStoreError.StorageError(s"PostgreSQL query timed out (${e.message})")
      case e: SqlConnectionConnectFailedException =>
        EventStoreError.StorageError(s"PostgreSQL connection failed (${e.message})")
      case e: SqlConnectionAuthenticationFailedException =>
        EventStoreError.StorageError(s"PostgreSQL authentication failed (${e.message})")
      case e: SqlConnectionClosedException =>
        EventStoreError.StorageError(s"PostgreSQL connection closed unexpectedly (${e.message})")
      case other =>
        EventStoreError.StorageError(s"PostgreSQL driver error: ${other.message}")
end PgErrors
