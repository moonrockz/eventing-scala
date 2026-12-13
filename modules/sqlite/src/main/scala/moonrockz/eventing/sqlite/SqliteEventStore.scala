package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.SqlRow
import kyo.SqlServerConstraintViolationException
import kyo.`<`
import kyo.db.Connection
import moonrockz.eventing.AppendResult
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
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

/** Durable SQLite implementation of `EventStore` backed by a `SqliteDatabase`.
  *
  * Executes every `append` inside an explicit `BEGIN IMMEDIATE` transaction with normative
  * `event-store-contract` check ordering, structured `SqlServerConstraintViolationException`
  * (`sqlState == "23505"`) unique-constraint classification without message parsing, and lossless
  * JSON and binary payload persistence.
  */
final class SqliteEventStore private[sqlite] (
    private val db: SqliteDatabase,
    private val inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty
) extends EventStore:
  import SqliteEventStore.*

  /** Returns a new `SqliteEventStore` with `projection` appended to the end of its inline
    * projection hook list, leaving `this` unchanged.
    */
  def withInlineProjection(projection: SqliteInlineProjection): SqliteEventStore =
    new SqliteEventStore(db, inlineProjections.append(projection))

  override def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError]) =
    for
      _ <- Abort.get(checkBatchUniqueEventIds(streamId, events))
      result <- db.withImmediateTransaction { conn =>
        for
          head <- queryStreamHead(conn, streamId)
          (actualVersion, lastStreamPosition, existingType) = head
          outcome <-
            if !expectedVersion.matches(actualVersion) then
              tryMatchIdempotentRetry(
                conn = conn,
                streamId = streamId,
                expectedVersion = expectedVersion,
                actualVersion = actualVersion,
                existingType = existingType,
                suppliedType = streamType,
                events = events
              ).map {
                case Some(reconstructed) =>
                  ImmediateTxOutcome.Rollback(reconstructed)
                case None =>
                  Abort.fail(
                    EventStoreError.ConcurrencyConflict(
                      streamId = streamId,
                      expected = expectedVersion,
                      actual = actualVersion
                    )
                  )
              }
            else
              for
                effectiveStreamType <- Abort.get(
                  resolveStreamType(streamId, actualVersion, existingType, streamType)
                )
                txOut <-
                  if events.isEmpty then
                    ImmediateTxOutcome.Rollback(
                      AppendResult(
                        streamId = streamId,
                        nextExpectedVersion = actualVersion,
                        lastGlobalPosition = lastStreamPosition,
                        recordedEvents = Chunk.empty
                      )
                    ): ImmediateTxOutcome[AppendResult] < (Async & Abort[EventStoreError])
                  else
                    for
                      _ <- checkExistingEventIds(conn, streamId, events)
                      recordedAt <- db.clock.now
                      prepared <- Abort.get(
                        prepareBatch(
                          streamId = streamId,
                          streamType = effectiveStreamType,
                          startAfterVersion = actualVersion,
                          recordedAt = recordedAt,
                          events = events
                        )
                      )
                      recorded <- insertPreparedBatch(
                        conn = conn,
                        streamId = streamId,
                        expectedVersion = expectedVersion,
                        streamType = effectiveStreamType,
                        recordedAt = recordedAt,
                        prepared = prepared
                      )
                      _ <- runInlineProjections(conn, db.closedFlag, inlineProjections, recorded)
                      lastEvent = recorded(recorded.length - 1)
                    yield ImmediateTxOutcome.Commit(
                      AppendResult(
                        streamId = streamId,
                        nextExpectedVersion = Maybe.Present(lastEvent.streamVersion),
                        lastGlobalPosition = Maybe.Present(lastEvent.globalPosition),
                        recordedEvents = recorded
                      )
                    )
              yield txOut
        yield outcome
      }
    yield result

  override def readStream(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    db.withConnection { conn =>
      if SqliteFilePath.hasLoneSurrogate(streamId.value) then Chunk.empty
      else
        val baseParams = List[SqliteValue](SqliteValue.Text(streamId.value))
        val (boundClause, paramsWithBound) = options.fromVersion match
          case Maybe.Present(fromVer) =>
            options.direction match
              case ReadDirection.Forward =>
                (" AND stream_version >= ?", SqliteValue.Integer(fromVer.toLong) :: baseParams)
              case ReadDirection.Backward =>
                (" AND stream_version <= ?", SqliteValue.Integer(fromVer.toLong) :: baseParams)
          case Maybe.Absent =>
            ("", baseParams)
        val orderClause = options.direction match
          case ReadDirection.Forward  => " ORDER BY stream_version ASC"
          case ReadDirection.Backward => " ORDER BY stream_version DESC"
        val (limitClause, finalParams) = options.batchSize match
          case Maybe.Present(batchSize) =>
            (" LIMIT ?", SqliteValue.fromInt(batchSize.toInt) :: paramsWithBound)
          case Maybe.Absent =>
            ("", paramsWithBound)
        val sql =
          s"SELECT ${SqliteRowCodec.selectEventColumnsSql} FROM eventing_events WHERE stream_id = ?$boundClause$orderClause$limitClause"
        for
          rows <- queryConn(conn, sql, Chunk.from(finalParams.reverse))
          decoded <- decodeRows(rows)
        yield decoded
    }

  override def readAll(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    db.withConnection { conn =>
      if options.streamType.exists(st => SqliteFilePath.hasLoneSurrogate(st.value)) then Chunk.empty
      else
        val (clauses1, params1) = options.afterPosition match
          case Maybe.Present(pos) =>
            (List("global_position > ?"), List[SqliteValue](SqliteValue.Integer(pos.toLong)))
          case Maybe.Absent =>
            (Nil, Nil)
        val (clauses2, params2) = options.streamType match
          case Maybe.Present(st) =>
            ("stream_type = ?" :: clauses1, SqliteValue.Text(st.value) :: params1)
          case Maybe.Absent =>
            (clauses1, params1)
        val whereClause =
          if clauses2.nonEmpty then s" WHERE ${clauses2.reverse.mkString(" AND ")}" else ""
        val (limitClause, finalParams) = options.batchSize match
          case Maybe.Present(batchSize) =>
            (" LIMIT ?", SqliteValue.fromInt(batchSize.toInt) :: params2)
          case Maybe.Absent =>
            ("", params2)
        val sql =
          s"SELECT ${SqliteRowCodec.selectEventColumnsSql} FROM eventing_events$whereClause ORDER BY global_position ASC$limitClause"
        for
          rows <- queryConn(conn, sql, Chunk.from(finalParams.reverse))
          decoded <- decodeRows(rows)
        yield decoded
    }

  override def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    db.withConnection { conn =>
      queryStreamHead(conn, streamId).map(_._1)
    }
end SqliteEventStore

private[sqlite] object SqliteEventStore:
  private val uniqueSqlState: String = "23505"

  private val insertEventSql: String =
    """INSERT INTO eventing_events (
      |  event_id, stream_id, stream_type, stream_version, event_type, schema_version,
      |  recorded_at, correlation_id, causation_id, metadata_json, payload_kind,
      |  content_type, payload_json, payload_blob
      |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING global_position""".stripMargin

  private final case class PreparedEvent(
      proposed: ProposedEvent,
      streamVersion: StreamVersion,
      row: SqliteRowCodec.ProposedEventRow
  )

  private def checkBatchUniqueEventIds(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(idx: Int, seen: Set[EventId]): Result[EventStoreError, Unit] =
      if idx >= events.length then Result.unit
      else
        val id = events(idx).eventId
        if seen.contains(id) then Result.fail(EventStoreError.DuplicateEventId(streamId, id))
        else loop(idx + 1, seen + id)
    loop(0, Set.empty)

  private def resolveStreamType(
      streamId: StreamId,
      existingVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType]
  ): Result[EventStoreError, Maybe[StreamType]] =
    existingVersion match
      case Maybe.Absent     => Result.succeed(suppliedType)
      case Maybe.Present(_) =>
        (existingType.toOption, suppliedType.toOption) match
          case (_, None)                        => Result.succeed(existingType)
          case (Some(existing), Some(supplied)) =>
            if existing == supplied then Result.succeed(Maybe.Present(existing))
            else
              Result.fail(
                EventStoreError.InvalidStream(
                  streamId,
                  "stream already exists with a different StreamType"
                )
              )
          case (None, Some(_)) =>
            Result.fail(
              EventStoreError.InvalidStream(
                streamId,
                "stream already exists without a StreamType"
              )
            )

  private def prepareBatch(
      streamId: StreamId,
      streamType: Maybe[StreamType],
      startAfterVersion: Maybe[StreamVersion],
      recordedAt: Timestamp,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Chunk[PreparedEvent]] =
    @tailrec
    def loop(
        idx: Int,
        prevVersion: Maybe[StreamVersion],
        acc: List[PreparedEvent]
    ): Result[EventStoreError, Chunk[PreparedEvent]] =
      if idx >= events.length then Result.succeed(Chunk.from(acc.reverse))
      else
        val nextVersionResult: Result[EventStoreError, StreamVersion] = prevVersion match
          case Maybe.Absent     => Result.succeed(StreamVersion.first)
          case Maybe.Present(v) =>
            v.next.mapFailure(_ => EventStoreError.StorageError("stream version overflow"))
        nextVersionResult match
          case Result.Failure(err) => Result.fail(err)
          case panic: Result.Panic => panic
          case Result.Success(ver) =>
            val event = events(idx)
            SqliteRowCodec.encodeProposedRow(
              streamId = streamId,
              streamType = streamType,
              streamVersion = ver,
              recordedAt = recordedAt,
              event = event
            ) match
              case Result.Failure(err)    => Result.fail(err)
              case panic: Result.Panic    => panic
              case Result.Success(rowDto) =>
                loop(
                  idx + 1,
                  Maybe.Present(ver),
                  PreparedEvent(event, ver, rowDto) :: acc
                )
    loop(0, startAfterVersion, Nil)

  private def queryConn(
      conn: Connection,
      sql: String,
      params: Chunk[SqliteValue]
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(SqliteValue.toBoundValues(params))
      rows <- Abort
        .run[SqlException](conn.extendedQuery(sql, bound))
        .map {
          case Result.Success(r)   => r
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
          case Result.Panic(err)   => Abort.panic(err)
        }
    yield rows

  private def queryStreamHead(
      conn: Connection,
      streamId: StreamId
  ): (Maybe[StreamVersion], Maybe[GlobalPosition], Maybe[StreamType]) <
    (Async & Abort[EventStoreError]) =
    if SqliteFilePath.hasLoneSurrogate(streamId.value) then (Maybe.empty, Maybe.empty, Maybe.empty)
    else
      queryConn(
        conn,
        "SELECT stream_version, global_position, stream_type FROM eventing_events WHERE stream_id = ? ORDER BY stream_version DESC LIMIT 1",
        Chunk(SqliteValue.Text(streamId.value))
      ).map { rows =>
        if rows.isEmpty then (Maybe.empty, Maybe.empty, Maybe.empty)
        else
          val row = rows(0)
          Abort
            .run[SqlException] {
              for
                rawVer <- row.decode[Long](0)
                rawPos <- row.decode[Long](1)
                rawType <- row.decode[Option[String]](2)
              yield (rawVer, rawPos, rawType)
            }
            .map {
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
              case Result.Success((rawVer, rawPos, rawType)) =>
                val parsed = for
                  ver <- StreamVersion
                    .parse(rawVer)
                    .mapFailure(e =>
                      EventStoreError.StorageError(s"corrupt stream_version in SQLite row: $e")
                    )
                  pos <- GlobalPosition
                    .parse(rawPos)
                    .mapFailure(e =>
                      EventStoreError.StorageError(s"corrupt global_position in SQLite row: $e")
                    )
                  st <- rawType match
                    case None    => Result.succeed(Maybe.empty[StreamType])
                    case Some(t) =>
                      StreamType
                        .parse(t)
                        .map(Maybe.Present(_))
                        .mapFailure(e =>
                          EventStoreError.StorageError(s"corrupt stream_type in SQLite row: $e")
                        )
                yield (Maybe.Present(ver), Maybe.Present(pos), st)
                Abort.get(parsed)
            }
      }

  private def eventIdExists(
      conn: Connection,
      eventId: EventId
  ): Boolean < (Async & Abort[EventStoreError]) =
    if SqliteFilePath.hasLoneSurrogate(eventId.value) then false
    else
      queryConn(
        conn,
        "SELECT 1 FROM eventing_events WHERE event_id = ? LIMIT 1",
        Chunk(SqliteValue.Text(eventId.value))
      ).map(_.nonEmpty)

  private def streamVersionExists(
      conn: Connection,
      streamId: StreamId,
      streamVersion: StreamVersion
  ): Boolean < (Async & Abort[EventStoreError]) =
    if SqliteFilePath.hasLoneSurrogate(streamId.value) then false
    else
      queryConn(
        conn,
        "SELECT 1 FROM eventing_events WHERE stream_id = ? AND stream_version = ? LIMIT 1",
        Chunk(SqliteValue.Text(streamId.value), SqliteValue.Integer(streamVersion.toLong))
      ).map(_.nonEmpty)

  private def checkExistingEventIds(
      conn: Connection,
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Unit < (Async & Abort[EventStoreError]) =
    def loop(idx: Int): Unit < (Async & Abort[EventStoreError]) =
      if idx >= events.length then ()
      else
        val id = events(idx).eventId
        eventIdExists(conn, id).map { exists =>
          if exists then Abort.fail(EventStoreError.DuplicateEventId(streamId, id))
          else loop(idx + 1)
        }
    loop(0)

  private def decodeRows(
      rows: Chunk[SqlRow]
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    def loop(
        idx: Int,
        acc: List[StoredEvent[Payload]]
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      if idx >= rows.length then Chunk.from(acc.reverse)
      else
        SqliteRowCodec
          .extractEventRow(rows(idx))
          .map(dtoResult => Abort.get(dtoResult.flatMap(SqliteRowCodec.decodeEventRow)))
          .map(stored => loop(idx + 1, stored :: acc))
    loop(0, Nil)

  private def tryMatchIdempotentRetry(
      conn: Connection,
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      actualVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType],
      events: Chunk[ProposedEvent]
  ): Option[AppendResult] < (Async & Abort[EventStoreError]) =
    if events.isEmpty || actualVersion.isEmpty then None
    else
      val startVersionEffect: Option[StreamVersion] < Abort[EventStoreError] = expectedVersion match
        case ExpectedVersion.NoStream => Some(StreamVersion.first)
        case ExpectedVersion.Exact(v) =>
          v.next match
            case Result.Success(next) => Some(next)
            case Result.Failure(_)    => None
            case panic: Result.Panic  => Abort.panic(panic.exception)
        case ExpectedVersion.Any | ExpectedVersion.StreamExists => None
      startVersionEffect.map {
        case None           => None
        case Some(startVer) =>
          queryConn(
            conn,
            s"SELECT ${SqliteRowCodec.selectEventColumnsSql} FROM eventing_events WHERE stream_id = ? AND stream_version >= ? ORDER BY stream_version ASC LIMIT ?",
            Chunk(
              SqliteValue.Text(streamId.value),
              SqliteValue.Integer(startVer.toLong),
              SqliteValue.fromInt(events.length)
            )
          ).map { rows =>
            if rows.length != events.length then None
            else
              verifyRetrySlice(rows, startVer, events).map { matched =>
                if !matched then None
                else
                  for
                    _ <- Abort.get(
                      resolveStreamType(streamId, actualVersion, existingType, suppliedType)
                    )
                    stored <- decodeRows(rows)
                    last = stored(stored.length - 1)
                  yield Some(
                    AppendResult(
                      streamId = streamId,
                      nextExpectedVersion = Maybe.Present(last.streamVersion),
                      lastGlobalPosition = Maybe.Present(last.globalPosition),
                      recordedEvents = stored
                    )
                  )
              }
          }
      }

  private def verifyRetrySlice(
      rows: Chunk[SqlRow],
      startVer: StreamVersion,
      events: Chunk[ProposedEvent]
  ): Boolean < (Async & Abort[EventStoreError]) =
    def loop(idx: Int, expectedVer: StreamVersion): Boolean < (Async & Abort[EventStoreError]) =
      if idx >= events.length then true
      else
        val row = rows(idx)
        Abort
          .run[SqlException] {
            for
              rowEventId <- row.decode[String](1)
              rowVer <- row.decode[Long](4)
            yield (rowEventId, rowVer)
          }
          .map {
            case Result.Failure(err) =>
              Abort.fail(
                EventStoreError.StorageError(s"failed to read SQLite retry row: ${err.message}")
              )
            case Result.Panic(err)                    => Abort.panic(err)
            case Result.Success((rowEventId, rowVer)) =>
              if rowEventId != events(idx).eventId.value || rowVer != expectedVer.toLong then false
              else if idx + 1 >= events.length then true
              else
                expectedVer.next match
                  case Result.Failure(_)       => false
                  case panic: Result.Panic     => Abort.panic(panic.exception)
                  case Result.Success(nextVer) => loop(idx + 1, nextVer)
          }
    loop(0, startVer)

  /** Classifies a structured SQLite `23505` unique-constraint violation from database state without
    * inspecting error message text.
    */
  private[sqlite] def normalizeInsertError(
      conn: Connection,
      err: SqlException,
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      attemptedVersion: StreamVersion,
      eventId: EventId
  ): EventStoreError < (Async & Abort[EventStoreError]) =
    err match
      case violation: SqlServerConstraintViolationException
          if violation.sqlState == uniqueSqlState =>
        eventIdExists(conn, eventId).map { idCollision =>
          if idCollision then EventStoreError.DuplicateEventId(streamId, eventId)
          else
            streamVersionExists(conn, streamId, attemptedVersion).map { versionCollision =>
              if versionCollision then
                queryStreamHead(conn, streamId).map { case (currentActual, _, _) =>
                  EventStoreError.ConcurrencyConflict(
                    streamId = streamId,
                    expected = expectedVersion,
                    actual = currentActual
                  )
                }
              else EventStoreError.StorageError(violation.message)
            }
        }
      case other =>
        EventStoreError.StorageError(other.message)

  private def insertPreparedBatch(
      conn: Connection,
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      streamType: Maybe[StreamType],
      recordedAt: Timestamp,
      prepared: Chunk[PreparedEvent]
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    def loop(
        idx: Int,
        acc: List[StoredEvent[Payload]]
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      if idx >= prepared.length then Chunk.from(acc.reverse)
      else
        val item = prepared(idx)
        val step = for
          bound <- Abort.get(SqliteValue.toBoundValues(item.row.toInsertParams))
          insertRes <- Abort.run[SqlException](conn.extendedQuery(insertEventSql, bound))
          rows <- (insertRes match
            case Result.Success(r)      => r: Chunk[SqlRow] < (Async & Abort[EventStoreError])
            case Result.Failure(sqlErr) =>
              normalizeInsertError(
                conn = conn,
                err = sqlErr,
                streamId = streamId,
                expectedVersion = expectedVersion,
                attemptedVersion = item.streamVersion,
                eventId = item.proposed.eventId
              ).map(Abort.fail)
            case Result.Panic(err) => Abort.panic(err)
          )
          rawGlobalPos <-
            if rows.length != 1 then
              Abort.fail(
                EventStoreError.StorageError(
                  s"INSERT RETURNING global_position produced ${rows.length} rows (expected 1)"
                )
              )
            else
              Abort
                .run[SqlException](rows(0).decode[Long](0))
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
                  case Result.Panic(err)   => Abort.panic(err)
                }
          globalPos <- Abort.get(
            GlobalPosition
              .parse(rawGlobalPos)
              .mapFailure(e =>
                EventStoreError.StorageError(s"invalid global_position returned by SQLite: $e")
              )
          )
          stored = StoredEvent(
            eventId = item.proposed.eventId,
            streamId = streamId,
            streamType = streamType,
            streamVersion = item.streamVersion,
            globalPosition = globalPos,
            eventType = item.proposed.eventType,
            schemaVersion = item.proposed.schemaVersion,
            recordedAt = recordedAt,
            metadata = item.proposed.metadata,
            data = item.row.canonicalPayload
          )
        yield stored
        step.map(stored => loop(idx + 1, stored :: acc))
    loop(0, Nil)

  private def runInlineProjections(
      conn: Connection,
      dbClosed: AtomicBoolean,
      projections: Chunk[SqliteInlineProjection],
      recorded: Chunk[StoredEvent[Payload]]
  ): Unit < (Async & Abort[EventStoreError]) =
    def loop(idx: Int): Unit < (Async & Abort[EventStoreError]) =
      if idx >= projections.length then ()
      else
        val projection = projections(idx)
        val runOne: Unit < (Async & Abort[EventStoreError]) =
          Scope.run {
            for
              tx <- SqliteTransaction.create(conn, dbClosed)
              _ <- Scope.ensure(tx.revokeAndDrain)
              _ <- projection.apply(tx, recorded)
            yield ()
          }
        runOne.andThen(loop(idx + 1))
    loop(0)
end SqliteEventStore
