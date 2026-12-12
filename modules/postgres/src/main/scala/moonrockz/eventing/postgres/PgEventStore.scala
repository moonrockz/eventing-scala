package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.Chunk
import kyo.Duration
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.SqlRow
import kyo.SqlServerException
import kyo.Timeout
import kyo.`<`
import kyo.db.Connection
import moonrockz.eventing.AppendResult
import moonrockz.eventing.BatchSize
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.ReadAllOptions
import moonrockz.eventing.ReadDirection
import moonrockz.eventing.ReadStreamOptions
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Outcome of one `append_events` execution distinguishing newly inserted non-empty batches from
  * idempotent retries and empty appends (used by inline projections in Change 4).
  */
private[postgres] final case class PgAppendOutcome(
    result: AppendResult,
    insertedNewEvents: Boolean,
    effectiveStreamType: Maybe[StreamType],
    transactionOpen: Boolean = true
)

/** Durable PostgreSQL implementation of `EventStore` backed by `PgPool`.
  *
  * Executes atomic appends through the Marten-inspired `append_events` PL/pgSQL routine (one SQL
  * invocation, single network roundtrip on prepared-statement cache hits), normalizes `SQLSTATE
  * 23505` structurally without message parsing, reconstructs stored rows on idempotent retries,
  * supports stream archiving, and preserves canonical JSONB, `'json_raw'`, and `'binary'` payloads.
  */
final class PgEventStore private (
    val pool: PgPool,
    val config: PgStoreConfig,
    val layout: PgSchemaLayout,
    private val inlineProjections: Chunk[PgInlineProjection] = Chunk.empty
) extends EventStore:

  private val maxConcurrencyRetries: Int = 8
  private val appendSavepointName: String = "eventing_append_sp"

  /** Returns a new `PgEventStore` that executes `projection` inside the same PostgreSQL transaction
    * as every newly inserted event batch, in deterministic registration order.
    */
  def withInlineProjection(projection: PgInlineProjection): PgEventStore =
    new PgEventStore(
      pool = pool,
      config = config,
      layout = layout,
      inlineProjections = inlineProjections.append(projection)
    )

  /** Returns the `ProjectionName` values of all registered inline projections in execution order.
    */
  def inlineProjectionNames: Chunk[ProjectionName] =
    inlineProjections.map(_.name)

  /** Runs `f` inside an explicit PostgreSQL transaction backed by a leased independent connection
    * (`BEGIN`, `SET LOCAL standard_conforming_strings = on`, `SET LOCAL array_nulls = on`).
    *
    * Revokes and drains `PgTx` on exit, rolls back on any `EventStoreError`, panic, interruption,
    * or `rollbackOnly` condition (never calling `COMMIT` on an aborted transaction), and commits
    * atomically when `f` succeeds cleanly.
    */
  def withTransaction[A](
      f: PgTx => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    pool.withIndependentConnection { conn =>
      for
        txOpen <- AtomicBoolean.init(false)
        session <- PgTxSession.init(conn, this)
        parentTx <- PgTx.init(
          session = session,
          allowAppendInTx = true,
          expectedExclusiveOwner = None
        )
        result <- Scope.run {
          for
            _ <- Scope.ensure {
              Async.uninterruptible {
                parentTx.revokeAndDrain.andThen(cleanupTransactionIfOpen(conn, session, txOpen))
              }
            }
            _ <- beginOwnedTransaction(conn, session, txOpen)
            value <- f(parentTx)
            _ <- parentTx.revokeAndDrain
            poisoned <- session.isRollbackOnly
            _ <-
              if poisoned then
                cleanupTransactionIfOpen(conn, session, txOpen).andThen(
                  Abort.fail(
                    EventStoreError.StorageError(
                      "PostgreSQL transaction was marked rollback-only and rolled back"
                    )
                  )
                )
              else commitOwnedTransaction(conn, session, txOpen)
          yield value
        }
      yield result
    }

  private[postgres] val selectEventsPrefixSql: String =
    "SELECT e.seq_id, e.event_id, e.stream_id, s.stream_type, e.stream_version, " +
      "e.event_type, e.schema_version, e.payload_kind, e.data::text, e.data_binary, " +
      "e.content_type, e.correlation_id, e.causation_id, e.metadata::text, e.metadata_raw, " +
      PgCodec.finiteEpochMillisSql("e.timestamp") +
      " FROM " + layout.eventsTable + " e JOIN " + layout.streamsTable +
      " s ON s.stream_id = e.stream_id"

  // Nullable arrays ($10, $11, $12, $13, $14, $16) unpack inline from JSONB arrays so SQL NULL
  // preservation is 100% independent of PostgreSQL's `array_nulls` setting in one SQL invocation.
  private val appendEventsCallSql: String =
    "SELECT status, actual_version, colliding_event_id, out_seq_id, out_stream_version, " +
      "out_recorded_at_ms, out_stream_type FROM " + layout.appendEventsFunction +
      "($1, $2, $3, $4, $5, $6::text[], $7::text[], $8::integer[], $9::text[], " +
      "ARRAY(SELECT CASE WHEN jsonb_typeof(e) = 'null' THEN NULL::jsonb ELSE e->0 END FROM jsonb_array_elements($10::jsonb) AS t(e)), " +
      "ARRAY(SELECT decode(v, 'hex') FROM jsonb_array_elements_text($11::jsonb) AS t(v)), " +
      "ARRAY(SELECT jsonb_array_elements_text($12::jsonb)), " +
      "ARRAY(SELECT jsonb_array_elements_text($13::jsonb)), " +
      "ARRAY(SELECT jsonb_array_elements_text($14::jsonb)), " +
      "$15::jsonb[], " +
      "ARRAY(SELECT decode(v, 'hex') FROM jsonb_array_elements_text($16::jsonb) AS t(v)), " +
      "$17)"

  override def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError]) =
    for
      prepared <- prepareAppend(streamId, expectedVersion, events, streamType)
      result <-
        if inlineProjections.isEmpty then
          pool
            .withIndependentConnection { conn =>
              appendOnConnWithOutcome(
                conn = conn,
                prepared = prepared,
                txContext = PgTxContext.Autocommit,
                notifyChannel = config.notifyChannel,
                attempt = 0,
                txOpenOpt = None
              )
            }
            .map(_.result)
        else runStoreOwnedAppendTx(prepared)
    yield result

  private def runStoreOwnedAppendTx(
      prepared: PreparedAppend
  ): AppendResult < (Async & Abort[EventStoreError]) =
    pool.withIndependentConnection { conn =>
      for
        txOpen <- AtomicBoolean.init(false)
        session <- PgTxSession.init(conn, this)
        result <- Scope.run {
          for
            _ <- Scope.ensure {
              Async.uninterruptible {
                cleanupTransactionIfOpen(conn, session, txOpen)
              }
            }
            _ <- beginOwnedTransaction(conn, session, txOpen)
            outcome <- appendOnConnWithOutcome(
              conn = conn,
              prepared = prepared,
              txContext = PgTxContext.StoreOwnedTx,
              notifyChannel = Maybe.empty,
              attempt = 0,
              txOpenOpt = Some(txOpen),
              sessionOpt = Some(session)
            )
            _ <-
              if outcome.insertedNewEvents && outcome.result.recordedEvents.nonEmpty then
                for
                  _ <- runInlineProjectionsOnSession(
                    session = session,
                    expectedExclusiveOwner = None,
                    recordedEvents = outcome.result.recordedEvents
                  )
                  poisoned <- session.isRollbackOnly
                  _ <-
                    if poisoned then
                      Abort.fail(
                        EventStoreError.StorageError(
                          "PostgreSQL transaction was marked rollback-only during inline projection execution"
                        )
                      )
                    else
                      config.notifyChannel match
                        case Maybe.Present(ch) =>
                          emitPgNotifyOnSession(
                            session = session,
                            poisonSessionOnAnySqlError = true,
                            channel = ch,
                            result = outcome.result,
                            effectiveStreamType = outcome.effectiveStreamType
                          )
                        case Maybe.Absent =>
                          ((): Unit < (Async & Abort[EventStoreError]))
                  _ <- commitOwnedTransaction(conn, session, txOpen)
                yield ()
              else if outcome.transactionOpen then commitOwnedTransaction(conn, session, txOpen)
              else ((): Unit < (Async & Abort[EventStoreError]))
          yield outcome.result
        }
      yield result
    }

  /** Executes `appendInTx` inside a caller-owned `PgTxSession` under exclusive connection ownership
    * (`ownerId`), wrapping the entire append pipeline (`append_events`, decoding, registered inline
    * projections + drain, and deferred `pg_notify`) in a single savepoint (`eventing_append_sp`).
    */
  private[postgres] def appendInTxOnSession(
      session: PgTxSession,
      ownerId: Long,
      prepared: PreparedAppend
  ): AppendResult < (Async & Abort[EventStoreError]) =
    appendInTxAttempt(session, ownerId, prepared, attempt = 0)

  private def appendInTxAttempt(
      session: PgTxSession,
      ownerId: Long,
      prepared: PreparedAppend,
      attempt: Int
  ): AppendResult < (Async & Abort[EventStoreError]) =
    val directNotifyChannel =
      if inlineProjections.isEmpty then config.notifyChannel else Maybe.empty
    val allParams = prepared.arrayParams.append(
      PgParam.fromMaybeText(directNotifyChannel.map(_.asString))
    )
    val conn = session.conn
    for
      bound <- Abort.get(PgParam.toBoundValues(allParams))
      spActive <- AtomicBoolean.init(false)
      result <- Scope.run {
        for
          _ <- Scope.ensure {
            Async.uninterruptible {
              rollbackAndReleaseSavepointQuietly(session, spActive)
            }
          }
          _ <- openAppendSavepoint(session, spActive)
          queryRes <- runBoundedRawSql(session)(_.extendedQuery(appendEventsCallSql, bound))
          stepResult <- queryRes match
            case Result.Success(rows) =>
              for
                outcome <- interpretAppendRows(
                  conn,
                  prepared,
                  rows,
                  PgTxContext.CallerOwnedTxSavepoint,
                  sessionOpt = Some((session, false))
                )
                _ <-
                  if outcome.insertedNewEvents && outcome.result.recordedEvents.nonEmpty &&
                    inlineProjections.nonEmpty
                  then
                    for
                      _ <- runInlineProjectionsOnSession(
                        session = session,
                        expectedExclusiveOwner = Some(ownerId),
                        recordedEvents = outcome.result.recordedEvents
                      )
                      poisoned <- session.isRollbackOnly
                      _ <-
                        if poisoned then
                          Abort.fail(
                            EventStoreError.StorageError(
                              "PostgreSQL transaction was marked rollback-only during inline projection execution"
                            )
                          )
                        else
                          config.notifyChannel match
                            case Maybe.Present(ch) =>
                              emitPgNotifyOnSession(
                                session = session,
                                poisonSessionOnAnySqlError = false,
                                channel = ch,
                                result = outcome.result,
                                effectiveStreamType = outcome.effectiveStreamType
                              )
                            case Maybe.Absent =>
                              ((): Unit < (Async & Abort[EventStoreError]))
                    yield ()
                  else ((): Unit < (Async & Abort[EventStoreError]))
                _ <- releaseAppendSavepoint(session, spActive)
              yield outcome.result
            case Result.Failure(sqlErr) =>
              handleAppendInTxSqlError(session, ownerId, prepared, attempt, spActive, sqlErr)
            case Result.Panic(err) =>
              Abort.panic(err)
        yield stepResult
      }
    yield result

  private def handleAppendInTxSqlError(
      session: PgTxSession,
      ownerId: Long,
      prepared: PreparedAppend,
      attempt: Int,
      spActive: AtomicBoolean,
      sqlErr: SqlException
  ): AppendResult < (Async & Abort[EventStoreError]) =
    sqlErr match
      case server: SqlServerException =>
        val info = PgErrors.fromSqlServerException(server)
        PgErrors.classifyServerError(info) match
          case PgErrorClass.UniqueViolation if PgErrors.isStoreAppendConstraint(info, layout) =>
            for
              _ <- rollbackAndReleaseSavepointConfirmed(session, spActive)
              inspected <- inspectStreamConflict(
                session.conn,
                prepared,
                sessionOpt = Some((session, true))
              )
              _ <-
                if inspected.isArchived then
                  Abort.fail(EventStoreError.InvalidStream(prepared.streamId, "stream is archived"))
                else ((): Unit < (Async & Abort[EventStoreError]))
              resolved <- PgErrors.resolveUniqueViolation(
                streamId = prepared.streamId,
                expected = prepared.expectedVersion,
                incomingEventIds = prepared.incomingEventIds,
                snapshot = inspected.snapshot
              ) match
                case UniqueViolationResolution.RetryAppend =>
                  if attempt + 1 >= maxConcurrencyRetries then
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"PostgreSQL append exceeded $maxConcurrencyRetries concurrency retries for stream '${prepared.streamId.value}'"
                      )
                    )
                  else appendInTxAttempt(session, ownerId, prepared, attempt + 1)
                case UniqueViolationResolution.IdempotentRetry =>
                  val typeMismatch = prepared.streamType match
                    case Maybe.Present(req) => inspected.streamType != Maybe.Present(req)
                    case Maybe.Absent       => false
                  if typeMismatch then
                    val existingDesc = inspected.streamType.fold("none")(_.value)
                    val requestedDesc = prepared.streamType.fold("none")(_.value)
                    Abort.fail(
                      EventStoreError.InvalidStream(
                        prepared.streamId,
                        s"stream type mismatch: existing '$existingDesc', requested '$requestedDesc'"
                      )
                    )
                  else
                    readCommittedIdempotentResult(
                      session.conn,
                      prepared.streamId,
                      prepared.expectedVersion,
                      prepared.events.length,
                      sessionOpt = Some((session, true))
                    )
                case UniqueViolationResolution.Fail(domainErr) =>
                  Abort.fail(domainErr)
            yield resolved
          case PgErrorClass.UniqueViolation =>
            Abort.fail(PgErrors.toStorageError(sqlErr))
          case PgErrorClass.TransientConcurrency =>
            session.markRollbackOnly.andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
          case PgErrorClass.AbortedTransaction =>
            session.markRollbackOnly.andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
          case PgErrorClass.Other(_, _) =>
            Abort.fail(PgErrors.toStorageError(sqlErr))
      case _ =>
        session.markWireTainted.andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))

  private def runInlineProjectionsOnSession(
      session: PgTxSession,
      expectedExclusiveOwner: Option[Long],
      recordedEvents: Chunk[StoredEvent[Payload]]
  ): Unit < (Async & Abort[EventStoreError]) =
    val total = inlineProjections.length
    def loop(idx: Int): Unit < (Async & Abort[EventStoreError]) =
      if idx >= total then ()
      else
        val projection = inlineProjections(idx)
        Scope
          .run {
            for
              childTx <- PgTx.init(
                session = session,
                allowAppendInTx = false,
                expectedExclusiveOwner = expectedExclusiveOwner
              )
              _ <- Scope.ensure(childTx.revokeAndDrain)
              _ <- projection.apply(childTx, recordedEvents)
            yield ()
          }
          .andThen(loop(idx + 1))
    loop(0)

  private def emitPgNotifyOnSession(
      session: PgTxSession,
      poisonSessionOnAnySqlError: Boolean,
      channel: PgChannelName,
      result: AppendResult,
      effectiveStreamType: Maybe[StreamType]
  ): Unit < (Async & Abort[EventStoreError]) =
    result.lastGlobalPosition match
      case Maybe.Present(lastPos) if result.recordedEvents.nonEmpty =>
        BatchSize.parse(result.recordedEvents.length) match
          case Left(err) =>
            Abort.fail(EventStoreError.StorageError(s"invalid notification batch size: $err"))
          case Right(count) =>
            val payload = EventNotification(
              streamId = result.streamId,
              streamType = effectiveStreamType,
              lastGlobalPosition = lastPos,
              eventCount = count
            ).toJsonString
            PgParam.toBoundValues(
              Chunk(PgParam.Text(channel.asString), PgParam.Text(payload))
            ) match
              case Left(err)    => Abort.fail(err)
              case Right(bound) =>
                session
                  .runWireOp(poisonSessionOnAnySqlError) { conn =>
                    conn.extendedQuery("SELECT pg_notify($1, $2)", bound).unit
                  }
      case _ => ()

  private def runBoundedRawSql[A](
      session: PgTxSession
  )(
      op: Connection => A < (Async & Abort[SqlException])
  ): Result[SqlException, A] < (Async & Abort[EventStoreError]) =
    val timeout = session.queryTimeout
    session.sqlGate.withPermit {
      for
        tainted <- session.isWireTainted
        poisoned <- session.isRollbackOnly
        out <-
          if tainted || poisoned then
            Abort.fail(
              EventStoreError.StorageError(
                "PostgreSQL transaction is marked rollback-only and cannot execute further SQL"
              )
            )
          else
            Scope.run {
              for
                finished <- AtomicBoolean.init(false)
                _ <- Scope.ensure {
                  Async.uninterruptible {
                    finished.get.flatMap { ok =>
                      if ok then ((): Unit < kyo.Sync) else session.markWireTainted
                    }
                  }
                }
                bounded = (
                  if timeout == Duration.Infinity then op(session.conn)
                  else Async.timeout(timeout)(op(session.conn))
                ): A < (Async & Abort[SqlException] & Abort[Timeout])
                res <- Abort.run[Timeout](Abort.run[SqlException](bounded))
                value <- res match
                  case Result.Success(inner @ Result.Success(_)) =>
                    Async.uninterruptible(finished.set(true).andThen(inner))
                  case Result.Success(inner @ Result.Failure(sqlErr)) =>
                    val markEffect: Unit < kyo.Sync =
                      sqlErr match
                        case _: SqlServerException => ()
                        case _                     => session.markWireTainted
                    Async.uninterruptible(finished.set(true).andThen(markEffect).andThen(inner))
                  case Result.Success(inner @ Result.Panic(_)) =>
                    Async.uninterruptible(
                      finished.set(true).andThen(session.markWireTainted).andThen(inner)
                    )
                  case Result.Failure(_) =>
                    Async
                      .uninterruptible(finished.set(true).andThen(session.markWireTainted))
                      .andThen(
                        Abort.fail(
                          EventStoreError.StorageError(
                            s"PostgreSQL append statement timed out after ${timeout.toMillis}ms"
                          )
                        )
                      )
                  case Result.Panic(err) =>
                    Async
                      .uninterruptible(finished.set(true).andThen(session.markWireTainted))
                      .andThen(Abort.panic(err))
              yield value
            }
      yield out
    }

  private def beginOwnedTransaction(
      conn: Connection,
      session: PgTxSession,
      txOpen: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    val timeout = session.queryTimeout
    for
      _ <- Scope.run {
        for
          finished <- AtomicBoolean.init(false)
          _ <- Scope.ensure {
            Async.uninterruptible {
              finished.get.flatMap { ok =>
                if ok then ((): Unit < Async)
                else session.markWireTainted.andThen(Abort.run[SqlException](conn.close).unit)
              }
            }
          }
          beginEff = (
            if timeout == Duration.Infinity then conn.beginTransaction(kyo.Absent, readOnly = false)
            else Async.timeout(timeout)(conn.beginTransaction(kyo.Absent, readOnly = false))
          ): Unit < (Async & Abort[SqlException] & Abort[Timeout])
          res <- Abort.run[Timeout](Abort.run[SqlException](beginEff))
          _ <- res match
            case Result.Success(Result.Success(_)) =>
              Async.uninterruptible(finished.set(true).andThen(txOpen.set(true)))
            case Result.Success(Result.Failure(sqlErr)) =>
              Async
                .uninterruptible(
                  finished
                    .set(true)
                    .andThen(session.markWireTainted)
                    .andThen(Abort.run[SqlException](conn.close).unit)
                )
                .andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
            case Result.Success(Result.Panic(err)) =>
              Async
                .uninterruptible(
                  finished
                    .set(true)
                    .andThen(session.markWireTainted)
                    .andThen(Abort.run[SqlException](conn.close).unit)
                )
                .andThen(Abort.panic(err))
            case Result.Failure(_) =>
              Async
                .uninterruptible(
                  finished
                    .set(true)
                    .andThen(session.markWireTainted)
                    .andThen(Abort.run[SqlException](conn.close).unit)
                )
                .andThen(
                  Abort.fail(
                    EventStoreError.StorageError(
                      s"PostgreSQL transaction BEGIN timed out after ${timeout.toMillis}ms"
                    )
                  )
                )
            case Result.Panic(err) =>
              Async
                .uninterruptible(
                  finished
                    .set(true)
                    .andThen(session.markWireTainted)
                    .andThen(Abort.run[SqlException](conn.close).unit)
                )
                .andThen(Abort.panic(err))
        yield ()
      }
      _ <- session.runWireOp(poisonSessionOnAnySqlError = true)(
        _.simpleExecute("SET LOCAL standard_conforming_strings = on").unit
      )
      _ <- session.runWireOp(poisonSessionOnAnySqlError = true)(
        _.simpleExecute("SET LOCAL array_nulls = on").unit
      )
    yield ()

  private def commitOwnedTransaction(
      conn: Connection,
      session: PgTxSession,
      txOpen: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    val timeout = session.queryTimeout
    Scope.run {
      for
        finished <- AtomicBoolean.init(false)
        _ <- Scope.ensure {
          Async.uninterruptible {
            finished.get.flatMap { ok =>
              if ok then ((): Unit < Async)
              else
                session.markWireTainted
                  .andThen(cleanupTransactionIfOpen(conn, session, txOpen))
            }
          }
        }
        commitEff = (
          if timeout == Duration.Infinity then conn.commitTransaction
          else Async.timeout(timeout)(conn.commitTransaction)
        ): Unit < (Async & Abort[SqlException] & Abort[Timeout])
        res <- Abort.run[Timeout](Abort.run[SqlException](commitEff))
        _ <- res match
          case Result.Success(Result.Success(_)) =>
            Async.uninterruptible(finished.set(true).andThen(txOpen.set(false)))
          case Result.Success(Result.Failure(sqlErr)) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(session.markWireTainted)
                  .andThen(cleanupTransactionIfOpen(conn, session, txOpen))
              )
              .andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
          case Result.Success(Result.Panic(err)) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(session.markWireTainted)
                  .andThen(cleanupTransactionIfOpen(conn, session, txOpen))
              )
              .andThen(Abort.panic(err))
          case Result.Failure(_) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(session.markWireTainted)
                  .andThen(cleanupTransactionIfOpen(conn, session, txOpen))
              )
              .andThen(
                Abort.fail(
                  EventStoreError.StorageError(
                    s"PostgreSQL transaction COMMIT timed out after ${timeout.toMillis}ms"
                  )
                )
              )
          case Result.Panic(err) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(session.markWireTainted)
                  .andThen(cleanupTransactionIfOpen(conn, session, txOpen))
              )
              .andThen(Abort.panic(err))
      yield ()
    }

  private def cleanupTransactionIfOpen(
      conn: Connection,
      session: PgTxSession,
      txOpen: AtomicBoolean
  ): Unit < Async =
    Async.uninterruptible {
      txOpen.get.flatMap { isOpen =>
        if !isOpen then ((): Unit < Async)
        else
          txOpen
            .set(false)
            .andThen(
              session.isWireTainted.flatMap { tainted =>
                if tainted then Abort.run[SqlException](conn.close).unit
                else
                  val rollbackEff: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
                    if session.queryTimeout == Duration.Infinity then conn.rollbackTransaction
                    else Async.timeout(session.queryTimeout)(conn.rollbackTransaction)
                  Abort.run[Timeout](Abort.run[SqlException](rollbackEff)).flatMap {
                    case Result.Success(Result.Success(_)) => ((): Unit < Async)
                    case _ => Abort.run[SqlException](conn.close).unit
                  }
              }
            )
      }
    }

  private def runBoundedSavepointOp(
      session: PgTxSession,
      label: String
  )(
      op: Connection => Unit < (Async & Abort[SqlException])
  ): Unit < (Async & Abort[EventStoreError]) =
    val timeout = session.queryTimeout
    session.sqlGate.withPermit {
      Scope.run {
        for
          finished <- AtomicBoolean.init(false)
          _ <- Scope.ensure {
            Async.uninterruptible {
              finished.get.flatMap { ok =>
                if ok then ((): Unit < kyo.Sync) else session.markWireTainted
              }
            }
          }
          bounded = (
            if timeout == Duration.Infinity then op(session.conn)
            else Async.timeout(timeout)(op(session.conn))
          ): Unit < (Async & Abort[SqlException] & Abort[Timeout])
          res <- Abort.run[Timeout](Abort.run[SqlException](bounded))
          _ <- res match
            case Result.Success(Result.Success(_)) =>
              Async.uninterruptible(finished.set(true))
            case Result.Success(Result.Failure(sqlErr)) =>
              val mark =
                sqlErr match
                  case _: SqlServerException => session.markRollbackOnly
                  case _                     => session.markWireTainted
              Async
                .uninterruptible(finished.set(true).andThen(mark))
                .andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
            case Result.Success(Result.Panic(err)) =>
              Async
                .uninterruptible(finished.set(true).andThen(session.markWireTainted))
                .andThen(Abort.panic(err))
            case Result.Failure(_) =>
              Async
                .uninterruptible(finished.set(true).andThen(session.markWireTainted))
                .andThen(
                  Abort.fail(
                    EventStoreError.StorageError(
                      s"PostgreSQL $label timed out after ${timeout.toMillis}ms"
                    )
                  )
                )
            case Result.Panic(err) =>
              Async
                .uninterruptible(finished.set(true).andThen(session.markWireTainted))
                .andThen(Abort.panic(err))
        yield ()
      }
    }

  private def openAppendSavepoint(
      session: PgTxSession,
      spActive: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    runBoundedSavepointOp(session, "SAVEPOINT")(_.savepoint(appendSavepointName))
      .andThen(Async.uninterruptible(spActive.set(true)))

  private def releaseAppendSavepoint(
      session: PgTxSession,
      spActive: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    runBoundedSavepointOp(session, "RELEASE SAVEPOINT")(_.releaseSavepoint(appendSavepointName))
      .andThen(Async.uninterruptible(spActive.set(false)))

  private def rollbackAndReleaseSavepointConfirmed(
      session: PgTxSession,
      spActive: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    spActive.get.flatMap { active =>
      if !active then ((): Unit < (Async & Abort[EventStoreError]))
      else
        Scope.run {
          for
            _ <- Scope.ensure(Async.uninterruptible(spActive.set(false)))
            _ <- runBoundedSavepointOp(session, "ROLLBACK TO SAVEPOINT")(c =>
              c.rollbackToSavepoint(appendSavepointName)
                .andThen(c.releaseSavepoint(appendSavepointName))
            )
          yield ()
        }
    }

  private def rollbackAndReleaseSavepointQuietly(
      session: PgTxSession,
      spActive: AtomicBoolean
  ): Unit < Async =
    Async.uninterruptible {
      spActive.get.flatMap { active =>
        if !active then ((): Unit < Async)
        else
          spActive
            .set(false)
            .andThen(
              session.isWireTainted.flatMap { tainted =>
                if tainted then ((): Unit < Async)
                else
                  session.sqlGate.withPermit {
                    val rbEff: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
                      val raw = session.conn
                        .rollbackToSavepoint(appendSavepointName)
                        .andThen(session.conn.releaseSavepoint(appendSavepointName))
                      if session.queryTimeout == Duration.Infinity then raw
                      else Async.timeout(session.queryTimeout)(raw)
                    Abort.run[Timeout](Abort.run[SqlException](rbEff)).flatMap {
                      case Result.Success(Result.Success(_)) => ((): Unit < Async)
                      case _                                 => session.markWireTainted
                    }
                  }
              }
            )
      }
    }

  override def readStream(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      query = buildReadStreamQuery(validStreamId, options)
      rows <- pool.query(query)
      events <- decodeEventRows(rows)
    yield events

  override def readAll(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    for
      validStreamType <- Abort.get(
        PgCodec.validateOptionalPgText("stream_type", options.streamType.map(_.value))
      )
      query = buildReadAllQuery(options, validStreamType)
      rows <- pool.query(query)
      events <- decodeEventRows(rows)
    yield events

  override def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      q = PgQuery
        .sql("SELECT version FROM " + layout.streamsTable + " WHERE stream_id = ")
        .param(PgParam.Text(validStreamId))
      rowOpt <- pool.queryOne(q)
      ver <- rowOpt match
        case Maybe.Absent => (Maybe.empty: Maybe[StreamVersion] < (Async & Abort[EventStoreError]))
        case Maybe.Present(row) =>
          PgCodec.readRequiredLong(row, 0).map {
            case Left(err) => Abort.fail(err)
            case Right(v)  => Abort.get(parseOptionalStreamVersion(Maybe.Present(v)))
          }
    yield ver

  /** Marks an existing stream as archived (`is_archived = TRUE`), rejecting subsequent appends to
    * that stream with `EventStoreError.InvalidStream` while keeping historical events readable.
    */
  def archiveStream(streamId: StreamId): Unit < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      now <- config.clock.now
      nowMs <- Abort.get(PgCodec.validatePgTimestamp(now))
      q = PgQuery
        .sql(
          "UPDATE " + layout.streamsTable +
            " SET is_archived = TRUE, updated_at = to_timestamp(("
        )
        .param(PgParam.Int64(nowMs))
        .sql(" / 1000)::double precision) + ((")
        .param(PgParam.Int64(nowMs))
        .sql(" % 1000) * INTERVAL '1 millisecond') WHERE stream_id = ")
        .param(PgParam.Text(validStreamId))
      updated <- pool.execute(q)
      _ <-
        if updated == 0L then
          Abort.fail(EventStoreError.InvalidStream(streamId, "cannot archive non-existent stream"))
        else ((): Unit < (Async & Abort[EventStoreError]))
    yield ()

  /** Returns `true` iff `streamId` exists and is archived (`is_archived = TRUE`). */
  def isStreamArchived(streamId: StreamId): Boolean < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      q = PgQuery
        .sql("SELECT is_archived FROM " + layout.streamsTable + " WHERE stream_id = ")
        .param(PgParam.Text(validStreamId))
      rowOpt <- pool.queryOne(q)
      archived <- rowOpt match
        case Maybe.Absent       => (false: Boolean < (Async & Abort[EventStoreError]))
        case Maybe.Present(row) =>
          PgCodec.readRequiredBool(row, 0).map {
            case Left(err)   => Abort.fail(err)
            case Right(flag) => flag
          }
    yield archived

  private[postgres] final case class PreparedAppend(
      streamId: StreamId,
      streamType: Maybe[StreamType],
      expectedVersion: ExpectedVersion,
      recordedAt: Timestamp,
      recordedAtMs: Long,
      events: Chunk[ProposedEvent],
      incomingEventIds: Chunk[EventId],
      canonicalPayloads: Chunk[Payload],
      arrayParams: Chunk[PgParam]
  )

  private[postgres] def prepareAppend(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): PreparedAppend < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      validStreamType <- Abort.get(
        PgCodec.validateOptionalPgText("stream_type", streamType.map(_.value))
      )
      incomingIds = events.map(_.eventId)
      _ <- PgErrors.findDuplicateEventId(incomingIds) match
        case Maybe.Present(dupId) =>
          Abort.fail(EventStoreError.DuplicateEventId(streamId, dupId))
        case Maybe.Absent =>
          ((): Unit < (Async & Abort[EventStoreError]))
      now <- config.clock.now
      nowMs <- Abort.get(PgCodec.validatePgTimestamp(now))
      encoded <- Abort.get(encodeBatch(events))
      (expectedKind, expectedVerOpt) = PgCodec.encodeExpectedVersion(expectedVersion)
      eventIdsLit <- Abort.get(PgArrayLiteral.encodeTextArray(encoded.eventIds))
      eventTypesLit <- Abort.get(PgArrayLiteral.encodeTextArray(encoded.eventTypes))
      schemaVersLit = PgArrayLiteral.encodeIntArray(encoded.schemaVersions)
      payloadKindsLit <- Abort.get(PgArrayLiteral.encodeTextArray(encoded.payloadKinds))
      dataJsonsLit <- Abort.get(
        PgArrayLiteral.encodeWrappedOptionalJsonbJsonArray(encoded.dataJsons)
      )
      dataBinsLit = PgArrayLiteral.encodeOptionalHexByteaJsonArray(encoded.dataBinaries)
      contentTypesLit <- Abort.get(
        PgArrayLiteral.encodeOptionalTextJsonArray(encoded.contentTypes)
      )
      corrIdsLit <- Abort.get(
        PgArrayLiteral.encodeOptionalTextJsonArray(encoded.correlationIds)
      )
      causIdsLit <- Abort.get(
        PgArrayLiteral.encodeOptionalTextJsonArray(encoded.causationIds)
      )
      metasLit <- Abort.get(
        PgArrayLiteral.encodeOptionalJsonbArray(encoded.metadataJsons.map(Maybe.Present(_)))
      )
      metaRawsLit = PgArrayLiteral.encodeOptionalHexByteaJsonArray(encoded.metadataRaws)
      baseParams = Chunk(
        PgParam.Text(validStreamId),
        PgParam.fromMaybeText(validStreamType),
        PgParam.Text(expectedKind),
        PgParam.fromMaybeLong(expectedVerOpt),
        PgParam.Int64(nowMs),
        PgParam.Text(eventIdsLit),
        PgParam.Text(eventTypesLit),
        PgParam.Text(schemaVersLit),
        PgParam.Text(payloadKindsLit),
        PgParam.Text(dataJsonsLit),
        PgParam.Text(dataBinsLit),
        PgParam.Text(contentTypesLit),
        PgParam.Text(corrIdsLit),
        PgParam.Text(causIdsLit),
        PgParam.Text(metasLit),
        PgParam.Text(metaRawsLit)
      )
    yield PreparedAppend(
      streamId = streamId,
      streamType = streamType,
      expectedVersion = expectedVersion,
      recordedAt = now,
      recordedAtMs = nowMs,
      events = events,
      incomingEventIds = incomingIds,
      canonicalPayloads = encoded.canonicalPayloads,
      arrayParams = baseParams
    )

  private final case class EncodedBatch(
      eventIds: Chunk[String],
      eventTypes: Chunk[String],
      schemaVersions: Chunk[Int],
      payloadKinds: Chunk[String],
      dataJsons: Chunk[Maybe[String]],
      dataBinaries: Chunk[Maybe[Chunk[Byte]]],
      contentTypes: Chunk[Maybe[String]],
      correlationIds: Chunk[Maybe[String]],
      causationIds: Chunk[Maybe[String]],
      metadataJsons: Chunk[String],
      metadataRaws: Chunk[Maybe[Chunk[Byte]]],
      canonicalPayloads: Chunk[Payload]
  )

  private def encodeBatch(events: Chunk[ProposedEvent]): Either[EventStoreError, EncodedBatch] =
    val n = events.length
    @tailrec
    def loop(
        idx: Int,
        eventIds: List[String],
        eventTypes: List[String],
        schemaVersions: List[Int],
        payloadKinds: List[String],
        dataJsons: List[Maybe[String]],
        dataBinaries: List[Maybe[Chunk[Byte]]],
        contentTypes: List[Maybe[String]],
        corrIds: List[Maybe[String]],
        causIds: List[Maybe[String]],
        metaJsons: List[String],
        metaRaws: List[Maybe[Chunk[Byte]]],
        canonPayloads: List[Payload]
    ): Either[EventStoreError, EncodedBatch] =
      if idx >= n then
        Right(
          EncodedBatch(
            eventIds = Chunk.from(eventIds.reverse),
            eventTypes = Chunk.from(eventTypes.reverse),
            schemaVersions = Chunk.from(schemaVersions.reverse),
            payloadKinds = Chunk.from(payloadKinds.reverse),
            dataJsons = Chunk.from(dataJsons.reverse),
            dataBinaries = Chunk.from(dataBinaries.reverse),
            contentTypes = Chunk.from(contentTypes.reverse),
            correlationIds = Chunk.from(corrIds.reverse),
            causationIds = Chunk.from(causIds.reverse),
            metadataJsons = Chunk.from(metaJsons.reverse),
            metadataRaws = Chunk.from(metaRaws.reverse),
            canonicalPayloads = Chunk.from(canonPayloads.reverse)
          )
        )
      else
        val ev = events(idx)
        val encodedEither = for
          evId <- PgCodec.validatePgText("event_id", ev.eventId.value)
          evType <- PgCodec.validatePgText("event_type", ev.eventType.value)
          payload <- PgEncodedPayload.fromPayload(ev.payload)
          meta <- PgEncodedMetadata.fromMetadata(ev.metadata)
        yield (evId, evType, payload, meta)
        encodedEither match
          case Left(err)                            => Left(err)
          case Right((evId, evType, payload, meta)) =>
            loop(
              idx = idx + 1,
              eventIds = evId :: eventIds,
              eventTypes = evType :: eventTypes,
              schemaVersions = ev.schemaVersion.toInt :: schemaVersions,
              payloadKinds = payload.kind.asString :: payloadKinds,
              dataJsons = payload.dataJson :: dataJsons,
              dataBinaries = payload.dataBinary :: dataBinaries,
              contentTypes = payload.contentType :: contentTypes,
              corrIds = meta.correlationId :: corrIds,
              causIds = meta.causationId :: causIds,
              metaJsons = meta.metadataJson :: metaJsons,
              metaRaws = meta.metadataRaw :: metaRaws,
              canonPayloads = payload.canonicalPayload :: canonPayloads
            )

    loop(0, Nil, Nil, Nil, Nil, Nil, Nil, Nil, Nil, Nil, Nil, Nil, Nil)

  private[postgres] def appendOnConnWithOutcome(
      conn: Connection,
      prepared: PreparedAppend,
      txContext: PgTxContext,
      notifyChannel: Maybe[PgChannelName],
      attempt: Int,
      txOpenOpt: Option[AtomicBoolean] = None,
      sessionOpt: Option[PgTxSession] = None
  ): PgAppendOutcome < (Async & Abort[EventStoreError]) =
    val allParams = prepared.arrayParams.append(
      PgParam.fromMaybeText(notifyChannel.map(_.asString))
    )
    for
      bound <- Abort.get(PgParam.toBoundValues(allParams))
      _ <- executeBeforeAttempt(conn, txContext)
      queryRes <- sessionOpt match
        case Some(session) =>
          runBoundedRawSql(session)(_.extendedQuery(appendEventsCallSql, bound))
        case None =>
          pool.runBoundedOnConn(conn)(_.extendedQuery(appendEventsCallSql, bound))
      outcome <- queryRes match
        case Result.Success(rows) =>
          // Release savepoint immediately once append_events finishes cleanly so domain errors
          // raised by interpretAppendRows (Conflict, Archived, DuplicateEventId) never leak it.
          executeOnSuccess(conn, txContext).andThen(
            interpretAppendRows(
              conn,
              prepared,
              rows,
              txContext,
              sessionOpt = sessionOpt.map(s => (s, txContext == PgTxContext.StoreOwnedTx))
            )
          )
        case Result.Failure(sqlErr) =>
          handleAppendSqlError(
            conn,
            prepared,
            txContext,
            notifyChannel,
            attempt,
            sqlErr,
            txOpenOpt,
            sessionOpt
          )
        case Result.Panic(err) =>
          recoverQuietly(conn, txContext, txOpenOpt).andThen(Abort.panic(err))
    yield outcome

  private def handleAppendSqlError(
      conn: Connection,
      prepared: PreparedAppend,
      txContext: PgTxContext,
      notifyChannel: Maybe[PgChannelName],
      attempt: Int,
      sqlErr: SqlException,
      txOpenOpt: Option[AtomicBoolean],
      sessionOpt: Option[PgTxSession]
  ): PgAppendOutcome < (Async & Abort[EventStoreError]) =
    sqlErr match
      case server: SqlServerException =>
        val info = PgErrors.fromSqlServerException(server)
        PgErrors.classifyServerError(info) match
          case PgErrorClass.UniqueViolation if PgErrors.isStoreAppendConstraint(info, layout) =>
            for
              _ <- executeOnErrorRecovery(conn, txContext, txOpenOpt)
              inspected <- inspectStreamConflict(
                conn,
                prepared,
                sessionOpt = sessionOpt.map(s => (s, false))
              )
              _ <-
                if inspected.isArchived then
                  Abort.fail(EventStoreError.InvalidStream(prepared.streamId, "stream is archived"))
                else ((): Unit < (Async & Abort[EventStoreError]))
              res <- PgErrors.resolveUniqueViolation(
                streamId = prepared.streamId,
                expected = prepared.expectedVersion,
                incomingEventIds = prepared.incomingEventIds,
                snapshot = inspected.snapshot
              ) match
                case UniqueViolationResolution.RetryAppend =>
                  if attempt + 1 >= maxConcurrencyRetries then
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"PostgreSQL append exceeded $maxConcurrencyRetries concurrency retries for stream '${prepared.streamId.value}'"
                      )
                    )
                  else
                    executeOnRetryPrepare(conn, txContext, txOpenOpt, sessionOpt).andThen(
                      appendOnConnWithOutcome(
                        conn,
                        prepared,
                        txContext,
                        notifyChannel,
                        attempt + 1,
                        txOpenOpt,
                        sessionOpt
                      )
                    )
                case UniqueViolationResolution.IdempotentRetry =>
                  val typeMismatch = prepared.streamType match
                    case Maybe.Present(req) => inspected.streamType != Maybe.Present(req)
                    case Maybe.Absent       => false
                  if typeMismatch then
                    val existingDesc = inspected.streamType.fold("none")(_.value)
                    val requestedDesc = prepared.streamType.fold("none")(_.value)
                    Abort.fail(
                      EventStoreError.InvalidStream(
                        prepared.streamId,
                        s"stream type mismatch: existing '$existingDesc', requested '$requestedDesc'"
                      )
                    )
                  else
                    readCommittedIdempotentResult(
                      conn,
                      prepared.streamId,
                      prepared.expectedVersion,
                      prepared.events.length,
                      sessionOpt = sessionOpt.map(s => (s, false))
                    ).map { result =>
                      val effType =
                        if result.recordedEvents.isEmpty then inspected.streamType
                        else result.recordedEvents(0).streamType
                      PgAppendOutcome(
                        result = result,
                        insertedNewEvents = false,
                        effectiveStreamType = effType,
                        transactionOpen = txContext == PgTxContext.CallerOwnedTxSavepoint
                      )
                    }
                case UniqueViolationResolution.Fail(domainErr) =>
                  Abort.fail(domainErr)
            yield res
          case PgErrorClass.TransientConcurrency
              if txContext != PgTxContext.CallerOwnedTxSavepoint &&
                attempt + 1 < maxConcurrencyRetries =>
            executeOnErrorRecovery(conn, txContext, txOpenOpt)
              .andThen(executeOnRetryPrepare(conn, txContext, txOpenOpt, sessionOpt))
              .andThen(
                appendOnConnWithOutcome(
                  conn,
                  prepared,
                  txContext,
                  notifyChannel,
                  attempt + 1,
                  txOpenOpt,
                  sessionOpt
                )
              )
          case _ =>
            recoverQuietly(conn, txContext, txOpenOpt).andThen(
              Abort.fail(PgErrors.toStorageError(sqlErr))
            )
      case _ =>
        recoverQuietly(conn, txContext, txOpenOpt).andThen(
          Abort.fail(PgErrors.toStorageError(sqlErr))
        )

  private def interpretAppendRows(
      conn: Connection,
      prepared: PreparedAppend,
      rows: Chunk[SqlRow],
      txContext: PgTxContext,
      sessionOpt: Option[(PgTxSession, Boolean)]
  ): PgAppendOutcome < (Async & Abort[EventStoreError]) =
    if rows.isEmpty then
      Abort.fail(EventStoreError.StorageError("append_events returned no status rows"))
    else
      val firstRow = rows(0)
      for
        statusRaw <- PgCodec.readRequiredString(firstRow, 0).flatMap(Abort.get)
        actualVerRaw <- PgCodec.readOptionalLong(firstRow, 1).flatMap(Abort.get)
        collidingRaw <- PgCodec.readOptionalString(firstRow, 2).flatMap(Abort.get)
        firstSeqRaw <- PgCodec.readOptionalLong(firstRow, 3).flatMap(Abort.get)
        streamTypeRaw <- PgCodec.readOptionalString(firstRow, 6).flatMap(Abort.get)
        status <- Abort.get(PgAppendStatus.parse(statusRaw))
        actualVer <- Abort.get(parseOptionalStreamVersion(actualVerRaw))
        effectiveStreamType <- Abort.get(parseOptionalStreamType(streamTypeRaw))
        outcome <- status match
          case PgAppendStatus.Archived =>
            Abort.fail(
              EventStoreError.InvalidStream(prepared.streamId, "stream is archived")
            )
          case PgAppendStatus.InvalidStreamType =>
            val existingDesc = effectiveStreamType.fold("none")(_.value)
            val requestedDesc = prepared.streamType.fold("none")(_.value)
            Abort.fail(
              EventStoreError.InvalidStream(
                prepared.streamId,
                s"stream type mismatch: existing '$existingDesc', requested '$requestedDesc'"
              )
            )
          case PgAppendStatus.Conflict =>
            Abort.fail(
              EventStoreError.ConcurrencyConflict(
                prepared.streamId,
                prepared.expectedVersion,
                actualVer
              )
            )
          case PgAppendStatus.DuplicateEventId =>
            val dupEventId: EventId < (Async & Abort[EventStoreError]) = collidingRaw match
              case Maybe.Present(rawId) =>
                Abort.get(
                  EventId
                    .parse(rawId)
                    .left
                    .map(e =>
                      EventStoreError.StorageError(s"corrupt colliding_event_id '$rawId': $e")
                    )
                )
              case Maybe.Absent =>
                Abort.fail(
                  EventStoreError.StorageError(
                    "duplicate_event_id status missing colliding_event_id"
                  )
                )
            dupEventId.flatMap(id =>
              Abort.fail(EventStoreError.DuplicateEventId(prepared.streamId, id))
            )
          case PgAppendStatus.Idempotent =>
            readCommittedIdempotentResult(
              conn,
              prepared.streamId,
              prepared.expectedVersion,
              prepared.events.length,
              sessionOpt = sessionOpt
            ).map { res =>
              val eff =
                if res.recordedEvents.isEmpty then effectiveStreamType
                else res.recordedEvents(0).streamType
              PgAppendOutcome(
                result = res,
                insertedNewEvents = false,
                effectiveStreamType = eff,
                transactionOpen = txContext != PgTxContext.Autocommit
              )
            }
          case PgAppendStatus.Ok =>
            if prepared.events.isEmpty then
              Abort.get(parseOptionalGlobalPosition(firstSeqRaw)).map { lastPos =>
                PgAppendOutcome(
                  result = AppendResult(
                    streamId = prepared.streamId,
                    nextExpectedVersion = actualVer,
                    lastGlobalPosition = lastPos,
                    recordedEvents = Chunk.empty
                  ),
                  insertedNewEvents = false,
                  effectiveStreamType = effectiveStreamType,
                  transactionOpen = txContext != PgTxContext.Autocommit
                )
              }
            else if rows.length != prepared.events.length then
              Abort.fail(
                EventStoreError.StorageError(
                  s"append_events returned ${rows.length} rows for batch of ${prepared.events.length}"
                )
              )
            else
              buildRecordedEventsFromRows(prepared, rows, effectiveStreamType).map { recorded =>
                val last = recorded(recorded.length - 1)
                PgAppendOutcome(
                  result = AppendResult(
                    streamId = prepared.streamId,
                    nextExpectedVersion = Maybe.Present(last.streamVersion),
                    lastGlobalPosition = Maybe.Present(last.globalPosition),
                    recordedEvents = recorded
                  ),
                  insertedNewEvents = true,
                  effectiveStreamType = effectiveStreamType,
                  transactionOpen = txContext != PgTxContext.Autocommit
                )
              }
      yield outcome

  private def buildRecordedEventsFromRows(
      prepared: PreparedAppend,
      rows: Chunk[SqlRow],
      effectiveStreamType: Maybe[StreamType]
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    def loop(
        idx: Int,
        acc: List[StoredEvent[Payload]]
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      if idx >= rows.length then Chunk.from(acc.reverse)
      else
        val row = rows(idx)
        val prop = prepared.events(idx)
        val canonicalPayload = prepared.canonicalPayloads(idx)
        for
          seqRawOpt <- PgCodec.readOptionalLong(row, 3).flatMap(Abort.get)
          verRawOpt <- PgCodec.readOptionalLong(row, 4).flatMap(Abort.get)
          seqPos <- seqRawOpt match
            case Maybe.Present(v) =>
              Abort.get(
                GlobalPosition
                  .parse(v)
                  .left
                  .map(e => EventStoreError.StorageError(s"corrupt out_seq_id $v: $e"))
              )
            case Maybe.Absent =>
              Abort.fail(EventStoreError.StorageError("append_events ok row missing out_seq_id"))
          streamVer <- verRawOpt match
            case Maybe.Present(v) =>
              Abort.get(
                StreamVersion
                  .parse(v)
                  .left
                  .map(e => EventStoreError.StorageError(s"corrupt out_stream_version $v: $e"))
              )
            case Maybe.Absent =>
              Abort.fail(
                EventStoreError.StorageError("append_events ok row missing out_stream_version")
              )
          stored = StoredEvent(
            eventId = prop.eventId,
            streamId = prepared.streamId,
            streamType = effectiveStreamType,
            streamVersion = streamVer,
            globalPosition = seqPos,
            eventType = prop.eventType,
            schemaVersion = prop.schemaVersion,
            data = canonicalPayload,
            metadata = prop.metadata,
            recordedAt = prepared.recordedAt
          )
          next <- loop(idx + 1, stored :: acc)
        yield next
    loop(0, Nil)

  private def runExtendedQueryOn(
      conn: Connection,
      sessionOpt: Option[(PgTxSession, Boolean)],
      sql: String,
      bound: Chunk[kyo.Sql.BoundValue[?]]
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    sessionOpt match
      case Some((session, poisonOnAnySqlError)) =>
        session.runWireOp(poisonOnAnySqlError)(_.extendedQuery(sql, bound))
      case None =>
        pool.runBoundedOnConn(conn)(_.extendedQuery(sql, bound)).map {
          case Result.Success(r)      => r
          case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
          case Result.Panic(err)      => Abort.panic(err)
        }

  private[postgres] def readCommittedIdempotentResult(
      conn: Connection,
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      count: Int,
      sessionOpt: Option[(PgTxSession, Boolean)] = None
  ): AppendResult < (Async & Abort[EventStoreError]) =
    idempotentStartVersion(expectedVersion) match
      case Maybe.Absent =>
        Abort.fail(
          EventStoreError.StorageError(
            "idempotent status returned for non-idempotent ExpectedVersion"
          )
        )
      case Maybe.Present(startVer) =>
        val sql =
          selectEventsPrefixSql +
            " WHERE e.stream_id = $1 AND e.stream_version >= $2 ORDER BY e.stream_version ASC LIMIT $3"
        val params = Chunk(
          PgParam.Text(streamId.value),
          PgParam.Int64(startVer.toLong),
          PgParam.Int32(count)
        )
        for
          bound <- Abort.get(PgParam.toBoundValues(params))
          rows <- runExtendedQueryOn(conn, sessionOpt, sql, bound)
          stored <- decodeEventRows(rows)
          res <-
            if stored.length != count || stored.isEmpty then
              Abort.fail(
                EventStoreError.StorageError(
                  s"idempotent retry slice length mismatch: expected $count, got ${stored.length}"
                )
              )
            else
              val last = stored(stored.length - 1)
              (AppendResult(
                streamId = streamId,
                nextExpectedVersion = Maybe.Present(last.streamVersion),
                lastGlobalPosition = Maybe.Present(last.globalPosition),
                recordedEvents = stored
              ): AppendResult < (Async & Abort[EventStoreError]))
        yield res

  private final case class InspectedConflict(
      snapshot: StreamConflictSnapshot,
      isArchived: Boolean,
      streamType: Maybe[StreamType]
  )

  private def inspectStreamConflict(
      conn: Connection,
      prepared: PreparedAppend,
      sessionOpt: Option[(PgTxSession, Boolean)]
  ): InspectedConflict < (Async & Abort[EventStoreError]) =
    val streamSql =
      "SELECT version, is_archived, stream_type FROM " + layout.streamsTable + " WHERE stream_id = $1"
    for
      verBound <- Abort.get(PgParam.toBoundValues(Chunk(PgParam.Text(prepared.streamId.value))))
      verRows <- runExtendedQueryOn(conn, sessionOpt, streamSql, verBound)
      streamMeta <-
        if verRows.isEmpty then
          ((Maybe.empty, false, Maybe.empty): (Maybe[StreamVersion], Boolean, Maybe[StreamType]) <
            (Async & Abort[EventStoreError]))
        else
          val row = verRows(0)
          for
            vRaw <- PgCodec.readRequiredLong(row, 0).flatMap(Abort.get)
            v <- Abort.get(parseOptionalStreamVersion(Maybe.Present(vRaw)))
            archived <- PgCodec.readRequiredBool(row, 1).flatMap(Abort.get)
            stRaw <- PgCodec.readOptionalString(row, 2).flatMap(Abort.get)
            st <- Abort.get(parseOptionalStreamType(stRaw))
          yield (v, archived, st)
      (actualVer, isArchived, streamType) = streamMeta
      prefixIds <- idempotentStartVersion(prepared.expectedVersion) match
        case Maybe.Present(startVer) if prepared.events.nonEmpty =>
          val prefixSql =
            "SELECT event_id FROM " + layout.eventsTable +
              " WHERE stream_id = $1 AND stream_version >= $2 ORDER BY stream_version ASC LIMIT $3"
          val pParams = Chunk(
            PgParam.Text(prepared.streamId.value),
            PgParam.Int64(startVer.toLong),
            PgParam.Int32(prepared.events.length)
          )
          for
            bound <- Abort.get(PgParam.toBoundValues(pParams))
            rows <- runExtendedQueryOn(conn, sessionOpt, prefixSql, bound)
            ids <- decodeEventIdColumn(rows)
          yield ids
        case _ =>
          (Chunk.empty: Chunk[EventId] < (Async & Abort[EventStoreError]))
      colliding <-
        if prepared.incomingEventIds.isEmpty then
          (Maybe.empty: Maybe[EventId] < (Async & Abort[EventStoreError]))
        else
          val dupSql =
            "SELECT event_id FROM " + layout.eventsTable +
              " WHERE event_id = ANY($1::text[]) ORDER BY seq_id ASC LIMIT 1"
          for
            idsLit <- Abort.get(
              PgArrayLiteral.encodeTextArray(prepared.incomingEventIds.map(_.value))
            )
            bound <- Abort.get(PgParam.toBoundValues(Chunk(PgParam.Text(idsLit))))
            rows <- runExtendedQueryOn(conn, sessionOpt, dupSql, bound)
            found <-
              if rows.isEmpty then (Maybe.empty: Maybe[EventId] < (Async & Abort[EventStoreError]))
              else
                PgCodec.readRequiredString(rows(0), 0).flatMap {
                  case Left(err)  => Abort.fail(err)
                  case Right(raw) =>
                    Abort
                      .get(
                        EventId
                          .parse(raw)
                          .left
                          .map(e => EventStoreError.StorageError(s"corrupt event_id '$raw': $e"))
                      )
                      .map(Maybe.Present(_))
                }
          yield found
    yield InspectedConflict(
      snapshot = StreamConflictSnapshot(
        actualVersion = actualVer,
        committedPrefixEventIds = prefixIds,
        collidingEventId = colliding
      ),
      isArchived = isArchived,
      streamType = streamType
    )

  private def decodeEventIdColumn(
      rows: Chunk[SqlRow]
  ): Chunk[EventId] < (Async & Abort[EventStoreError]) =
    def loop(idx: Int, acc: List[EventId]): Chunk[EventId] < (Async & Abort[EventStoreError]) =
      if idx >= rows.length then Chunk.from(acc.reverse)
      else
        PgCodec.readRequiredString(rows(idx), 0).flatMap {
          case Left(err)  => Abort.fail(err)
          case Right(raw) =>
            Abort
              .get(
                EventId
                  .parse(raw)
                  .left
                  .map(e => EventStoreError.StorageError(s"corrupt event_id '$raw': $e"))
              )
              .flatMap(id => loop(idx + 1, id :: acc))
        }
    loop(0, Nil)

  private[postgres] def decodeEventRows(
      rows: Chunk[SqlRow],
      offset: Int = 0
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    def loop(
        idx: Int,
        acc: List[StoredEvent[Payload]]
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      if idx >= rows.length then Chunk.from(acc.reverse)
      else
        PgCodec.decodeStoredEventRowAt(rows(idx), offset).flatMap {
          case Left(err) => Abort.fail(err)
          case Right(ev) => loop(idx + 1, ev :: acc)
        }
    loop(0, Nil)

  private def buildReadStreamQuery(streamId: String, options: ReadStreamOptions): PgQuery =
    val base = PgQuery
      .sql(selectEventsPrefixSql + " WHERE e.stream_id = ")
      .param(PgParam.Text(streamId))
    val withBound = options.fromVersion match
      case Maybe.Absent           => base
      case Maybe.Present(fromVer) =>
        val op = options.direction match
          case ReadDirection.Forward  => " AND e.stream_version >= "
          case ReadDirection.Backward => " AND e.stream_version <= "
        base.sql(op).param(PgParam.Int64(fromVer.toLong))
    val orderClause = options.direction match
      case ReadDirection.Forward  => " ORDER BY e.stream_version ASC"
      case ReadDirection.Backward => " ORDER BY e.stream_version DESC"
    val ordered = withBound.sql(orderClause)
    options.batchSize match
      case Maybe.Absent     => ordered
      case Maybe.Present(b) => ordered.sql(" LIMIT ").param(PgParam.Int32(b.toInt))

  private def buildReadAllQuery(
      options: ReadAllOptions,
      validStreamType: Maybe[String]
  ): PgQuery =
    val base = PgQuery.sql(selectEventsPrefixSql + " WHERE TRUE")
    val withAfter = options.afterPosition match
      case Maybe.Absent      => base
      case Maybe.Present(gp) => base.sql(" AND e.seq_id > ").param(PgParam.Int64(gp.toLong))
    val withType = validStreamType match
      case Maybe.Absent     => withAfter
      case Maybe.Present(t) => withAfter.sql(" AND s.stream_type = ").param(PgParam.Text(t))
    val ordered = withType.sql(" ORDER BY e.seq_id ASC")
    options.batchSize match
      case Maybe.Absent     => ordered
      case Maybe.Present(b) => ordered.sql(" LIMIT ").param(PgParam.Int32(b.toInt))

  private def idempotentStartVersion(expected: ExpectedVersion): Maybe[StreamVersion] =
    expected match
      case ExpectedVersion.NoStream => Maybe.Present(StreamVersion.first)
      case ExpectedVersion.Exact(v) => v.next.fold(_ => Maybe.empty, Maybe.Present(_))
      case ExpectedVersion.Any | ExpectedVersion.StreamExists => Maybe.empty

  private def parseOptionalStreamVersion(
      raw: Maybe[Long]
  ): Either[EventStoreError, Maybe[StreamVersion]] =
    raw match
      case Maybe.Absent                => Right(Maybe.empty)
      case Maybe.Present(v) if v == 0L => Right(Maybe.empty)
      case Maybe.Present(v)            =>
        StreamVersion
          .parse(v)
          .left
          .map(e => EventStoreError.StorageError(s"corrupt stream_version $v: $e"))
          .map(Maybe.Present(_))

  private def parseOptionalGlobalPosition(
      raw: Maybe[Long]
  ): Either[EventStoreError, Maybe[GlobalPosition]] =
    raw match
      case Maybe.Absent     => Right(Maybe.empty)
      case Maybe.Present(v) =>
        GlobalPosition
          .parse(v)
          .left
          .map(e => EventStoreError.StorageError(s"corrupt seq_id $v: $e"))
          .map(Maybe.Present(_))

  private def parseOptionalStreamType(
      raw: Maybe[String]
  ): Either[EventStoreError, Maybe[StreamType]] =
    raw match
      case Maybe.Absent     => Right(Maybe.empty)
      case Maybe.Present(s) =>
        StreamType
          .parse(s)
          .left
          .map(e => EventStoreError.StorageError(s"corrupt stream_type '$s': $e"))
          .map(Maybe.Present(_))

  private def executeBeforeAttempt(
      conn: Connection,
      txContext: PgTxContext
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit | PgTxContext.StoreOwnedTx => ()
      case PgTxContext.CallerOwnedTxSavepoint                =>
        runConnUnit(conn)(_.savepoint("eventing_append_sp"))

  private def executeOnSuccess(
      conn: Connection,
      txContext: PgTxContext
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit | PgTxContext.StoreOwnedTx => ()
      case PgTxContext.CallerOwnedTxSavepoint                =>
        runConnUnit(conn)(_.releaseSavepoint("eventing_append_sp"))

  private def executeOnErrorRecovery(
      conn: Connection,
      txContext: PgTxContext,
      txOpenOpt: Option[AtomicBoolean]
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit   => ()
      case PgTxContext.StoreOwnedTx =>
        val timeout = pool.client.config.queryTimeout
        Async
          .uninterruptible {
            val rbEff: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
              if timeout == Duration.Infinity then conn.rollbackTransaction
              else Async.timeout(timeout)(conn.rollbackTransaction)
            txOpenOpt
              .fold((): Unit < kyo.Sync)(_.set(false))
              .andThen(Abort.run[Timeout](Abort.run[SqlException](rbEff)))
              .flatMap {
                case res @ Result.Success(Result.Success(_)) =>
                  (res: Result[Timeout, Result[SqlException, Unit]] < Async)
                case res =>
                  Abort.run[SqlException](conn.close).andThen(res)
              }
          }
          .flatMap {
            case Result.Success(Result.Success(_))      => ()
            case Result.Success(Result.Failure(sqlErr)) =>
              Abort.fail(PgErrors.toStorageError(sqlErr))
            case Result.Success(Result.Panic(err)) => Abort.panic(err)
            case Result.Failure(_)                 =>
              Abort.fail(
                EventStoreError.StorageError(
                  s"PostgreSQL transaction ROLLBACK timed out after ${timeout.toMillis}ms"
                )
              )
            case Result.Panic(err) => Abort.panic(err)
          }
      case PgTxContext.CallerOwnedTxSavepoint =>
        runConnUnit(conn)(_.rollbackToSavepoint(appendSavepointName))
          .andThen(runConnUnit(conn)(_.releaseSavepoint(appendSavepointName)))

  private def executeOnRetryPrepare(
      conn: Connection,
      txContext: PgTxContext,
      txOpenOpt: Option[AtomicBoolean],
      sessionOpt: Option[PgTxSession]
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit | PgTxContext.CallerOwnedTxSavepoint => ()
      case PgTxContext.StoreOwnedTx                                    =>
        sessionOpt match
          case Some(session) =>
            txOpenOpt match
              case Some(txOpen) => beginOwnedTransaction(conn, session, txOpen)
              case None         =>
                for
                  _ <- runConnUnit(conn)(_.beginTransaction(kyo.Absent, readOnly = false))
                  _ <- session.runWireOp(poisonSessionOnAnySqlError = true)(
                    _.simpleExecute("SET LOCAL standard_conforming_strings = on").unit
                  )
                  _ <- session.runWireOp(poisonSessionOnAnySqlError = true)(
                    _.simpleExecute("SET LOCAL array_nulls = on").unit
                  )
                yield ()
          case None =>
            for
              _ <- runConnUnit(conn)(_.beginTransaction(kyo.Absent, readOnly = false))
              _ <- Async.uninterruptible(txOpenOpt.fold((): Unit < kyo.Sync)(_.set(true)))
              _ <- runConnUnit(conn)(
                _.simpleExecute("SET LOCAL standard_conforming_strings = on").unit
              )
              _ <- runConnUnit(conn)(_.simpleExecute("SET LOCAL array_nulls = on").unit)
            yield ()

  private def recoverQuietly(
      conn: Connection,
      txContext: PgTxContext,
      txOpenOpt: Option[AtomicBoolean]
  ): Unit < Async =
    val timeout = pool.client.config.queryTimeout
    Async.uninterruptible {
      txContext match
        case PgTxContext.Autocommit   => ()
        case PgTxContext.StoreOwnedTx =>
          val rbEff: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
            if timeout == Duration.Infinity then conn.rollbackTransaction
            else Async.timeout(timeout)(conn.rollbackTransaction)
          txOpenOpt
            .fold((): Unit < kyo.Sync)(_.set(false))
            .andThen(
              Abort.run[Timeout](Abort.run[SqlException](rbEff)).flatMap {
                case Result.Success(Result.Success(_)) => ((): Unit < Async)
                case _                                 => Abort.run[SqlException](conn.close).unit
              }
            )
        case PgTxContext.CallerOwnedTxSavepoint =>
          val spEff: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
            val raw = conn
              .rollbackToSavepoint(appendSavepointName)
              .andThen(conn.releaseSavepoint(appendSavepointName))
            if timeout == Duration.Infinity then raw
            else Async.timeout(timeout)(raw)
          Abort.run[Timeout](Abort.run[SqlException](spEff)).flatMap {
            case Result.Success(Result.Success(_)) => ((): Unit < Async)
            case _                                 => Abort.run[SqlException](conn.close).unit
          }
    }

  private def runConnUnit(
      conn: Connection
  )(
      op: Connection => Unit < (Async & Abort[SqlException])
  ): Unit < (Async & Abort[EventStoreError]) =
    pool.runBoundedOnConn(conn)(op).map {
      case Result.Success(_)      => ()
      case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
      case Result.Panic(err)      => Abort.panic(err)
    }
end PgEventStore

object PgEventStore:
  /** Constructs a `PgEventStore` over an already-initialized `PgPool` and `PgStoreConfig`. */
  def apply(pool: PgPool, config: PgStoreConfig): PgEventStore =
    new PgEventStore(pool = pool, config = config, layout = PgSchemaLayout.fromConfig(config))

  /** Idempotently bootstraps the configured PostgreSQL schema via `PgSchemaBootstrap.ensureSchema`
    * and returns a ready `PgEventStore`.
    */
  def open(
      pool: PgPool,
      config: PgStoreConfig
  ): PgEventStore < (Async & Abort[EventStoreError]) =
    PgSchemaBootstrap.ensureSchema(pool, config).andThen(PgEventStore(pool, config))
end PgEventStore
