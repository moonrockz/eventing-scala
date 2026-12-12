package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.SqlException
import kyo.SqlRow
import kyo.SqlServerException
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
    val layout: PgSchemaLayout
) extends EventStore:

  private val maxConcurrencyRetries: Int = 8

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
      outcome <- pool.withIndependentConnection { conn =>
        appendOnConnWithOutcome(
          conn = conn,
          prepared = prepared,
          txContext = PgTxContext.Autocommit,
          notifyChannel = config.notifyChannel,
          attempt = 0
        )
      }
    yield outcome.result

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
      attempt: Int
  ): PgAppendOutcome < (Async & Abort[EventStoreError]) =
    val allParams = prepared.arrayParams.append(
      PgParam.fromMaybeText(notifyChannel.map(_.asString))
    )
    for
      bound <- Abort.get(PgParam.toBoundValues(allParams))
      _ <- executeBeforeAttempt(conn, txContext)
      queryRes <- Abort.run[SqlException](conn.extendedQuery(appendEventsCallSql, bound))
      outcome <- queryRes match
        case Result.Success(rows) =>
          // Release savepoint immediately once append_events finishes cleanly so domain errors
          // raised by interpretAppendRows (Conflict, Archived, DuplicateEventId) never leak it.
          executeOnSuccess(conn, txContext).andThen(
            interpretAppendRows(conn, prepared, rows, txContext)
          )
        case Result.Failure(sqlErr) =>
          handleAppendSqlError(conn, prepared, txContext, notifyChannel, attempt, sqlErr)
        case Result.Panic(err) =>
          recoverQuietly(conn, txContext).andThen(Abort.panic(err))
    yield outcome

  private def handleAppendSqlError(
      conn: Connection,
      prepared: PreparedAppend,
      txContext: PgTxContext,
      notifyChannel: Maybe[PgChannelName],
      attempt: Int,
      sqlErr: SqlException
  ): PgAppendOutcome < (Async & Abort[EventStoreError]) =
    sqlErr match
      case server: SqlServerException =>
        val info = PgErrors.fromSqlServerException(server)
        PgErrors.classifyServerError(info) match
          case PgErrorClass.UniqueViolation if PgErrors.isStoreAppendConstraint(info, layout) =>
            for
              _ <- executeOnErrorRecovery(conn, txContext)
              inspected <- inspectStreamConflict(conn, prepared)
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
                    executeOnRetryPrepare(conn, txContext).andThen(
                      appendOnConnWithOutcome(
                        conn,
                        prepared,
                        txContext,
                        notifyChannel,
                        attempt + 1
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
                      prepared.events.length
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
            executeOnErrorRecovery(conn, txContext)
              .andThen(executeOnRetryPrepare(conn, txContext))
              .andThen(
                appendOnConnWithOutcome(conn, prepared, txContext, notifyChannel, attempt + 1)
              )
          case _ =>
            recoverQuietly(conn, txContext).andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
      case _ =>
        recoverQuietly(conn, txContext).andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))

  private def interpretAppendRows(
      conn: Connection,
      prepared: PreparedAppend,
      rows: Chunk[SqlRow],
      txContext: PgTxContext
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
              prepared.events.length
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

  private[postgres] def readCommittedIdempotentResult(
      conn: Connection,
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      count: Int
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
          rows <- Abort.run[SqlException](conn.extendedQuery(sql, bound)).map {
            case Result.Success(r)      => r
            case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
            case Result.Panic(err)      => Abort.panic(err)
          }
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
      prepared: PreparedAppend
  ): InspectedConflict < (Async & Abort[EventStoreError]) =
    val streamSql =
      "SELECT version, is_archived, stream_type FROM " + layout.streamsTable + " WHERE stream_id = $1"
    for
      verBound <- Abort.get(PgParam.toBoundValues(Chunk(PgParam.Text(prepared.streamId.value))))
      verRows <- Abort.run[SqlException](conn.extendedQuery(streamSql, verBound)).map {
        case Result.Success(r)      => r
        case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
        case Result.Panic(err)      => Abort.panic(err)
      }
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
            rows <- Abort.run[SqlException](conn.extendedQuery(prefixSql, bound)).map {
              case Result.Success(r)      => r
              case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
              case Result.Panic(err)      => Abort.panic(err)
            }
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
            rows <- Abort.run[SqlException](conn.extendedQuery(dupSql, bound)).map {
              case Result.Success(r)      => r
              case Result.Failure(sqlErr) => Abort.fail(PgErrors.toStorageError(sqlErr))
              case Result.Panic(err)      => Abort.panic(err)
            }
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
        runConnUnit(conn.savepoint("eventing_append_sp"))

  private def executeOnSuccess(
      conn: Connection,
      txContext: PgTxContext
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit | PgTxContext.StoreOwnedTx => ()
      case PgTxContext.CallerOwnedTxSavepoint                =>
        runConnUnit(conn.releaseSavepoint("eventing_append_sp"))

  private def executeOnErrorRecovery(
      conn: Connection,
      txContext: PgTxContext
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit   => ()
      case PgTxContext.StoreOwnedTx =>
        runConnUnit(conn.rollbackTransaction)
      case PgTxContext.CallerOwnedTxSavepoint =>
        runConnUnit(conn.rollbackToSavepoint("eventing_append_sp"))
          .andThen(runConnUnit(conn.releaseSavepoint("eventing_append_sp")))

  private def executeOnRetryPrepare(
      conn: Connection,
      txContext: PgTxContext
  ): Unit < (Async & Abort[EventStoreError]) =
    txContext match
      case PgTxContext.Autocommit | PgTxContext.CallerOwnedTxSavepoint => ()
      case PgTxContext.StoreOwnedTx                                    =>
        runConnUnit(conn.beginTransaction(kyo.Absent, readOnly = false))
          .andThen(runConnUnit(conn.simpleExecute("SET LOCAL array_nulls = on").unit))
          .andThen(
            runConnUnit(conn.simpleExecute("SET LOCAL standard_conforming_strings = on").unit)
          )

  private def recoverQuietly(conn: Connection, txContext: PgTxContext): Unit < Async =
    Async.uninterruptible {
      txContext match
        case PgTxContext.Autocommit   => ()
        case PgTxContext.StoreOwnedTx =>
          Abort.run[SqlException](conn.rollbackTransaction).unit
        case PgTxContext.CallerOwnedTxSavepoint =>
          Abort
            .run[SqlException](
              conn
                .rollbackToSavepoint("eventing_append_sp")
                .andThen(conn.releaseSavepoint("eventing_append_sp"))
            )
            .unit
    }

  private def runConnUnit(
      action: => Unit < (Async & Abort[SqlException])
  ): Unit < (Async & Abort[EventStoreError]) =
    Abort.run[SqlException](action).map {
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
