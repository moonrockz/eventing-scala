package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Json
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.SqlException
import kyo.SqlRow
import kyo.Structure
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.CausationId
import moonrockz.eventing.CodecError
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Pure boundary row DTOs and strict RFC 8259 / SQLite row codec matching `moonrockz/eventing`
  * `v0.5.0` (`eventing_events` and `eventing_snapshots`).
  */
private[sqlite] object SqliteRowCodec:
  /** Maximum JSON nesting depth aligned with Wave C (`JsonlCodec`) for cross-target stack safety.
    */
  val maxJsonDepth: Int = 512

  /** Maximum JSON array elements or object entries per container aligned with Wave C. */
  val maxJsonCollectionEntries: Int = 1_000_000

  /** Maximum decimal scientific exponent magnitude (IEEE-754 finite double range; see design D2).
    */
  val maxJsonExponentAbs: Int = 308

  /** Canonical 15-column projection matching `eventing_events`. */
  val selectEventColumnsSql: String =
    "global_position, event_id, stream_id, stream_type, stream_version, event_type, schema_version, recorded_at, correlation_id, causation_id, metadata_json, payload_kind, content_type, payload_json, payload_blob"

  /** Canonical 8-column projection matching `eventing_snapshots`. */
  val selectSnapshotColumnsSql: String =
    "stream_id, stream_version, schema_version, payload_kind, content_type, payload_json, payload_blob, recorded_at"

  /** Internal boundary DTO representing one `eventing_events` row ready for SQL `INSERT`. */
  final case class ProposedEventRow(
      eventId: String,
      streamId: String,
      streamType: Option[String],
      streamVersion: Long,
      eventType: String,
      schemaVersion: Int,
      recordedAt: Long,
      correlationId: Option[String],
      causationId: Option[String],
      metadataJson: String,
      payloadKind: String,
      contentType: Option[String],
      payloadJson: Option[String],
      payloadBlob: Option[Chunk[Byte]],
      canonicalPayload: Payload
  ):
    def toInsertParams: Chunk[SqliteValue] =
      Chunk(
        SqliteValue.Text(eventId),
        SqliteValue.Text(streamId),
        SqliteValue.fromOptionText(streamType),
        SqliteValue.Integer(streamVersion),
        SqliteValue.Text(eventType),
        SqliteValue.fromInt(schemaVersion),
        SqliteValue.Integer(recordedAt),
        SqliteValue.fromOptionText(correlationId),
        SqliteValue.fromOptionText(causationId),
        SqliteValue.Text(metadataJson),
        SqliteValue.Text(payloadKind),
        SqliteValue.fromOptionText(contentType),
        SqliteValue.fromOptionText(payloadJson),
        SqliteValue.fromOptionBlob(payloadBlob)
      )
  end ProposedEventRow

  /** Internal boundary DTO representing one persisted `eventing_events` row. */
  final case class EventRow(
      globalPosition: Long,
      eventId: String,
      streamId: String,
      streamType: Option[String],
      streamVersion: Long,
      eventType: String,
      schemaVersion: Int,
      recordedAt: Long,
      correlationId: Option[String],
      causationId: Option[String],
      metadataJson: String,
      payloadKind: String,
      contentType: Option[String],
      payloadJson: Option[String],
      payloadBlob: Option[Chunk[Byte]]
  )

  /** Internal boundary DTO representing one `eventing_snapshots` row. */
  final case class SnapshotRow(
      streamId: String,
      streamVersion: Long,
      schemaVersion: Int,
      payloadKind: String,
      contentType: Option[String],
      payloadJson: Option[String],
      payloadBlob: Option[Chunk[Byte]],
      recordedAt: Long
  ):
    def toUpsertParams: Chunk[SqliteValue] =
      Chunk(
        SqliteValue.Text(streamId),
        SqliteValue.Integer(streamVersion),
        SqliteValue.fromInt(schemaVersion),
        SqliteValue.Text(payloadKind),
        SqliteValue.fromOptionText(contentType),
        SqliteValue.fromOptionText(payloadJson),
        SqliteValue.fromOptionBlob(payloadBlob),
        SqliteValue.Integer(recordedAt)
      )
  end SnapshotRow

  private def encodeError(reason: String): EventStoreError =
    EventStoreError.CodecError(CodecError.EncodeFailed(reason))

  private def checkNoSurrogates(field: String, text: String): Result[EventStoreError, Unit] =
    if SqliteFilePath.hasLoneSurrogate(text) then
      Result.fail(encodeError(s"$field contains a lone UTF-16 surrogate"))
    else Result.unit

  private def checkOptionalNoSurrogates(
      field: String,
      value: Option[String]
  ): Result[EventStoreError, Unit] =
    value match
      case None       => Result.unit
      case Some(text) => checkNoSurrogates(field, text)

  /** Encodes and validates a `ProposedEvent` into a `ProposedEventRow`, canonicalizing
    * `Payload.Json` so `AppendResult`, `readStream`, `readAll`, and retries agree identically.
    */
  def encodeProposedRow(
      streamId: StreamId,
      streamType: Maybe[StreamType],
      streamVersion: StreamVersion,
      recordedAt: Timestamp,
      event: ProposedEvent
  ): Result[EventStoreError, ProposedEventRow] =
    val metadata = event.metadata
    val streamTypeOpt = streamType.toOption.map(_.value)
    val corrOpt = metadata.correlationId.toOption.map(_.value)
    val causOpt = metadata.causationId.toOption.map(_.value)
    for
      _ <- checkNoSurrogates("event_id", event.eventId.value)
      _ <- checkNoSurrogates("stream_id", streamId.value)
      _ <- checkOptionalNoSurrogates("stream_type", streamTypeOpt)
      _ <- checkNoSurrogates("event_type", event.eventType.value)
      _ <- checkOptionalNoSurrogates("correlation_id", corrOpt)
      _ <- checkOptionalNoSurrogates("causation_id", causOpt)
      metadataJson <- encodeMetadataJson(metadata)
      encoded <- encodePayload(event.payload)
    yield ProposedEventRow(
      eventId = event.eventId.value,
      streamId = streamId.value,
      streamType = streamTypeOpt,
      streamVersion = streamVersion.toLong,
      eventType = event.eventType.value,
      schemaVersion = event.schemaVersion.toInt,
      recordedAt = recordedAt.epochMillis,
      correlationId = corrOpt,
      causationId = causOpt,
      metadataJson = metadataJson,
      payloadKind = encoded._1,
      contentType = encoded._2,
      payloadJson = encoded._3,
      payloadBlob = encoded._4,
      canonicalPayload = encoded._5
    )

  /** Encodes and validates a `Snapshot` into a `SnapshotRow` before acquiring a write transaction.
    */
  def encodeSnapshotRow(snapshot: Snapshot): Result[EventStoreError, SnapshotRow] =
    for
      _ <- checkNoSurrogates("stream_id", snapshot.streamId.value)
      encoded <- encodePayload(snapshot.payload)
    yield SnapshotRow(
      streamId = snapshot.streamId.value,
      streamVersion = snapshot.streamVersion.toLong,
      schemaVersion = snapshot.schemaVersion.toInt,
      payloadKind = encoded._1,
      contentType = encoded._2,
      payloadJson = encoded._3,
      payloadBlob = encoded._4,
      recordedAt = snapshot.recordedAt.epochMillis
    )

  /** Validates and encodes `Payload`, returning `(kind, contentType, json, blob, canonical)`. */
  private[sqlite] def encodePayload(
      payload: Payload
  ): Result[
    EventStoreError,
    (String, Option[String], Option[String], Option[Chunk[Byte]], Payload)
  ] =
    payload match
      case Payload.Json(value) =>
        for
          _ <- validatePersistableJson(value)
          encoded <- encodeStructureValue(value)
          canonical <- decodeCanonicalJson(encoded)
        yield ("json", None, Some(encoded), None, Payload.Json(canonical))
      case Payload.Binary(bytes, contentType) =>
        checkNoSurrogates("content_type", contentType.value).map { _ =>
          ("binary", Some(contentType.value), None, Some(bytes), payload)
        }

  /** Serializes custom metadata entries as a validated RFC 8259 JSON object string. */
  private[sqlite] def encodeMetadataJson(
      metadata: EventMetadata
  ): Result[EventStoreError, String] =
    val entries = metadata.entries
    if entries.length > maxJsonCollectionEntries then
      Result.fail(
        encodeError(
          s"metadata custom entry count ${entries.length} exceeds maximum $maxJsonCollectionEntries"
        )
      )
    else
      @tailrec
      def loop(
          idx: Int,
          acc: List[(String, Structure.Value)]
      ): Result[EventStoreError, Chunk[(String, Structure.Value)]] =
        if idx >= entries.length then Result.succeed(Chunk.from(acc.reverse))
        else
          val (k, v) = entries(idx)
          if SqliteFilePath.hasLoneSurrogate(k) then
            Result.fail(encodeError("metadata custom key contains a lone UTF-16 surrogate"))
          else if SqliteFilePath.hasLoneSurrogate(v) then
            Result.fail(
              encodeError(s"metadata custom value for '$k' contains a lone UTF-16 surrogate")
            )
          else loop(idx + 1, (k -> Structure.Value.Str(v)) :: acc)

      loop(0, Nil).flatMap(fields => encodeStructureValue(Structure.Value.Record(fields)))

  private def encodeStructureValue(value: Structure.Value): Result[EventStoreError, String] =
    Result.succeed(Json.encode(value))

  private def decodeCanonicalJson(text: String): Result[EventStoreError, Structure.Value] =
    validateStrictJsonText(text)
      .mapFailure(reason => encodeError(s"canonical JSON validation failed: $reason"))
      .flatMap { _ =>
        Json.decode[Structure.Value](text) match
          case Result.Success(v)   => Result.succeed(v)
          case Result.Failure(err) =>
            Result.fail(encodeError(s"canonical JSON decode failed: $err"))
          case Result.Panic(err) =>
            Result.fail(
              encodeError(
                s"canonical JSON decode failed: ${Option(err.getMessage).getOrElse(err.toString)}"
              )
            )
      }

  /** Validates that `value` contains only RFC 8259 persistable JSON nodes within configured depth,
    * collection, exponent, duplicate-key, and UTF-16 surrogate bounds.
    */
  private[sqlite] def validatePersistableJson(
      root: Structure.Value
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(stack: List[(Structure.Value, Int)]): Result[EventStoreError, Unit] =
      stack match
        case Nil                   => Result.unit
        case (node, depth) :: rest =>
          if depth > maxJsonDepth then
            Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
          else
            node match
              case Structure.Value.Null | Structure.Value.Bool(_) | Structure.Value.Integer(_) =>
                loop(rest)
              case Structure.Value.Decimal(d) =>
                if d.isNaN || d.isInfinite then
                  Result.fail(
                    encodeError(s"non-finite decimal value ($d) is not valid RFC 8259 JSON")
                  )
                else loop(rest)
              case Structure.Value.BigNum(bd) =>
                val sciExp = bd.precision.toLong - 1L - bd.scale.toLong
                if math.abs(sciExp) > maxJsonExponentAbs.toLong ||
                  math.abs(bd.scale.toLong) > maxJsonExponentAbs.toLong
                then
                  Result.fail(
                    encodeError(
                      s"JSON number exponent exceeds maximum supported magnitude $maxJsonExponentAbs"
                    )
                  )
                else loop(rest)
              case Structure.Value.Str(s) =>
                if SqliteFilePath.hasLoneSurrogate(s) then
                  Result.fail(encodeError("JSON string contains a lone UTF-16 surrogate"))
                else loop(rest)
              case Structure.Value.Sequence(items) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
                else if items.length > maxJsonCollectionEntries then
                  Result.fail(
                    encodeError(
                      s"JSON array length ${items.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def pushItems(
                      i: Int,
                      acc: List[(Structure.Value, Int)]
                  ): List[(Structure.Value, Int)] =
                    if i < 0 then acc
                    else pushItems(i - 1, (items(i), nextDepth) :: acc)
                  loop(pushItems(items.length - 1, rest))
              case Structure.Value.Record(fields) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
                else if fields.length > maxJsonCollectionEntries then
                  Result.fail(
                    encodeError(
                      s"JSON object entry count ${fields.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def checkFields(
                      i: Int,
                      seen: Set[String],
                      acc: List[(Structure.Value, Int)]
                  ): Result[EventStoreError, List[(Structure.Value, Int)]] =
                    if i >= fields.length then Result.succeed(acc)
                    else
                      val (k, v) = fields(i)
                      if SqliteFilePath.hasLoneSurrogate(k) then
                        Result.fail(
                          encodeError("JSON object key contains a lone UTF-16 surrogate")
                        )
                      else if seen.contains(k) then
                        Result.fail(encodeError(s"JSON object contains duplicate key '$k'"))
                      else checkFields(i + 1, seen + k, (v, nextDepth) :: acc)
                  checkFields(0, Set.empty, rest) match
                    case Result.Failure(err)  => Result.fail(err)
                    case panic: Result.Panic  => panic
                    case Result.Success(next) => loop(next)
              case Structure.Value.Bytes(_) =>
                Result.fail(encodeError("Structure.Value.Bytes is not valid RFC 8259 JSON"))
              case Structure.Value.MapEntries(_) =>
                Result.fail(encodeError("Structure.Value.MapEntries is not valid RFC 8259 JSON"))
              case Structure.Value.VariantCase(_, _) =>
                Result.fail(encodeError("Structure.Value.VariantCase is not valid RFC 8259 JSON"))
              case Structure.Value.Instant(_) =>
                Result.fail(encodeError("Structure.Value.Instant is not valid RFC 8259 JSON"))
              case Structure.Value.Duration(_) =>
                Result.fail(encodeError("Structure.Value.Duration is not valid RFC 8259 JSON"))
    loop(List((root, 0)))

  /** Extracts a 15-column `eventing_events` row from a `kyo.SqlRow`. */
  def extractEventRow(row: SqlRow): Result[EventStoreError, EventRow] < Sync =
    kyo.Abort
      .run[SqlException] {
        for
          globalPos <- row.decode[Long](0)
          eventId <- row.decode[String](1)
          streamId <- row.decode[String](2)
          streamType <- row.decode[Option[String]](3)
          streamVersion <- row.decode[Long](4)
          eventType <- row.decode[String](5)
          schemaVersion <- row.decode[Int](6)
          recordedAt <- row.decode[Long](7)
          correlationId <- row.decode[Option[String]](8)
          causationId <- row.decode[Option[String]](9)
          metadataJson <- row.decode[String](10)
          payloadKind <- row.decode[String](11)
          contentType <- row.decode[Option[String]](12)
          payloadJson <- row.decode[Option[String]](13)
          payloadBlobSpan <- row.decode[Option[Span[Byte]]](14)
        yield EventRow(
          globalPosition = globalPos,
          eventId = eventId,
          streamId = streamId,
          streamType = streamType,
          streamVersion = streamVersion,
          eventType = eventType,
          schemaVersion = schemaVersion,
          recordedAt = recordedAt,
          correlationId = correlationId,
          causationId = causationId,
          metadataJson = metadataJson,
          payloadKind = payloadKind,
          contentType = contentType,
          payloadJson = payloadJson,
          payloadBlob = payloadBlobSpan.map(span => Chunk.from(span.toArray))
        )
      }
      .map {
        case Result.Success(dto) => Result.succeed(dto)
        case Result.Failure(err) =>
          Result.fail(
            EventStoreError.StorageError(s"failed to read SQLite event row: ${err.message}")
          )
        case Result.Panic(err) =>
          Result.fail(
            EventStoreError.StorageError(
              s"failed to read SQLite event row: ${Option(err.getMessage).getOrElse(err.toString)}"
            )
          )
      }

  /** Converts a boundary `EventRow` DTO into a validated domain `StoredEvent[Payload]`. */
  def decodeEventRow(row: EventRow): Result[EventStoreError, StoredEvent[Payload]] =
    for
      globalPos <- GlobalPosition
        .parse(row.globalPosition)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt global_position in SQLite row: $e"))
      eventId <- EventId
        .parse(row.eventId)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt event_id in SQLite row: $e"))
      streamId <- StreamId
        .parse(row.streamId)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_id in SQLite row: $e"))
      streamType <- row.streamType match
        case None       => Result.succeed(Maybe.empty[StreamType])
        case Some(text) =>
          StreamType
            .parse(text)
            .map(Maybe.Present(_))
            .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_type in SQLite row: $e"))
      streamVersion <- StreamVersion
        .parse(row.streamVersion)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_version in SQLite row: $e"))
      eventType <- EventType
        .parse(row.eventType)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt event_type in SQLite row: $e"))
      schemaVersion <- SchemaVersion
        .parse(row.schemaVersion)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt schema_version in SQLite row: $e"))
      recordedAt <- Timestamp
        .parse(row.recordedAt)
        .mapFailure(e => EventStoreError.StorageError(s"corrupt recorded_at in SQLite row: $e"))
      metadata <- decodeMetadata(row.correlationId, row.causationId, row.metadataJson)
      payload <- decodePayload(row.payloadKind, row.contentType, row.payloadJson, row.payloadBlob)
    yield StoredEvent(
      eventId = eventId,
      streamId = streamId,
      streamType = streamType,
      streamVersion = streamVersion,
      globalPosition = globalPos,
      eventType = eventType,
      schemaVersion = schemaVersion,
      recordedAt = recordedAt,
      metadata = metadata,
      data = payload
    )

  /** Extracts an 8-column `eventing_snapshots` row from a `kyo.SqlRow`. */
  def extractSnapshotRow(row: SqlRow): Result[EventStoreError, SnapshotRow] < Sync =
    kyo.Abort
      .run[SqlException] {
        for
          streamId <- row.decode[String](0)
          streamVersion <- row.decode[Long](1)
          schemaVersion <- row.decode[Int](2)
          payloadKind <- row.decode[String](3)
          contentType <- row.decode[Option[String]](4)
          payloadJson <- row.decode[Option[String]](5)
          payloadBlobSpan <- row.decode[Option[Span[Byte]]](6)
          recordedAt <- row.decode[Long](7)
        yield SnapshotRow(
          streamId = streamId,
          streamVersion = streamVersion,
          schemaVersion = schemaVersion,
          payloadKind = payloadKind,
          contentType = contentType,
          payloadJson = payloadJson,
          payloadBlob = payloadBlobSpan.map(span => Chunk.from(span.toArray)),
          recordedAt = recordedAt
        )
      }
      .map {
        case Result.Success(dto) => Result.succeed(dto)
        case Result.Failure(err) =>
          Result.fail(
            EventStoreError.StorageError(s"failed to read SQLite snapshot row: ${err.message}")
          )
        case Result.Panic(err) =>
          Result.fail(
            EventStoreError.StorageError(
              s"failed to read SQLite snapshot row: ${Option(err.getMessage).getOrElse(err.toString)}"
            )
          )
      }

  /** Converts a boundary `SnapshotRow` DTO into a validated domain `Snapshot`. */
  def decodeSnapshotRow(row: SnapshotRow): Result[EventStoreError, Snapshot] =
    for
      streamId <- StreamId
        .parse(row.streamId)
        .mapFailure(e =>
          EventStoreError.StorageError(s"corrupt stream_id in SQLite snapshot row: $e")
        )
      streamVersion <- StreamVersion
        .parse(row.streamVersion)
        .mapFailure(e =>
          EventStoreError.StorageError(s"corrupt stream_version in SQLite snapshot row: $e")
        )
      schemaVersion <- SchemaVersion
        .parse(row.schemaVersion)
        .mapFailure(e =>
          EventStoreError.StorageError(s"corrupt schema_version in SQLite snapshot row: $e")
        )
      recordedAt <- Timestamp
        .parse(row.recordedAt)
        .mapFailure(e =>
          EventStoreError.StorageError(s"corrupt recorded_at in SQLite snapshot row: $e")
        )
      payload <- decodePayload(row.payloadKind, row.contentType, row.payloadJson, row.payloadBlob)
    yield Snapshot(
      streamId = streamId,
      streamVersion = streamVersion,
      schemaVersion = schemaVersion,
      payload = payload,
      recordedAt = recordedAt
    )

  /** Parses persisted metadata columns back into an immutable `EventMetadata`. */
  private[sqlite] def decodeMetadata(
      correlationRaw: Option[String],
      causationRaw: Option[String],
      metadataJson: String
  ): Result[EventStoreError, EventMetadata] =
    for
      corr <- correlationRaw match
        case None       => Result.succeed(Maybe.empty[CorrelationId])
        case Some(text) =>
          CorrelationId
            .parse(text)
            .map(Maybe.Present(_))
            .mapFailure(e =>
              EventStoreError.StorageError(s"corrupt correlation_id in SQLite row: $e")
            )
      caus <- causationRaw match
        case None       => Result.succeed(Maybe.empty[CausationId])
        case Some(text) =>
          CausationId
            .parse(text)
            .map(Maybe.Present(_))
            .mapFailure(e =>
              EventStoreError.StorageError(s"corrupt causation_id in SQLite row: $e")
            )
      parsed <- decodeStoredJson("metadata_json", metadataJson)
      custom <- parsed match
        case Structure.Value.Record(fields) =>
          @tailrec
          def collect(
              idx: Int,
              acc: Map[String, String]
          ): Result[EventStoreError, Map[String, String]] =
            if idx >= fields.length then Result.succeed(acc)
            else
              fields(idx) match
                case (k, Structure.Value.Str(v)) =>
                  collect(idx + 1, acc.updated(k, v))
                case (k, _) =>
                  Result.fail(
                    EventStoreError.StorageError(
                      s"corrupt metadata_json entry '$k': expected string value"
                    )
                  )
          collect(0, Map.empty)
        case _ =>
          Result.fail(EventStoreError.StorageError("corrupt metadata_json: expected JSON object"))
    yield EventMetadata(correlationId = corr, causationId = caus, custom = custom)

  /** Decodes boundary payload columns back into `Payload`. */
  private[sqlite] def decodePayload(
      payloadKind: String,
      contentTypeRaw: Option[String],
      payloadJsonRaw: Option[String],
      payloadBlobRaw: Option[Chunk[Byte]]
  ): Result[EventStoreError, Payload] =
    payloadKind match
      case "json" =>
        (contentTypeRaw, payloadJsonRaw, payloadBlobRaw) match
          case (None, Some(text), None) =>
            decodeStoredJson("payload_json", text).map(Payload.Json.apply)
          case _ =>
            Result.fail(
              EventStoreError.StorageError("inconsistent payload columns for json SQLite row")
            )
      case "binary" =>
        (contentTypeRaw, payloadJsonRaw, payloadBlobRaw) match
          case (Some(ctText), None, Some(bytes)) =>
            ContentType
              .parse(ctText)
              .map(ct => Payload.Binary(bytes, ct))
              .mapFailure(e =>
                EventStoreError.StorageError(s"corrupt content_type in SQLite row: $e")
              )
          case _ =>
            Result.fail(
              EventStoreError.StorageError("inconsistent payload columns for binary SQLite row")
            )
      case other =>
        Result.fail(EventStoreError.StorageError(s"unknown payload_kind in SQLite row: $other"))

  private def decodeStoredJson(
      column: String,
      text: String
  ): Result[EventStoreError, Structure.Value] =
    validateStrictJsonText(text)
      .mapFailure(reason => EventStoreError.StorageError(s"corrupt $column in SQLite row: $reason"))
      .flatMap { _ =>
        Json.decode[Structure.Value](text) match
          case Result.Success(v)   => Result.succeed(v)
          case Result.Failure(err) =>
            Result.fail(EventStoreError.StorageError(s"corrupt $column in SQLite row: $err"))
          case Result.Panic(err) =>
            Result.fail(
              EventStoreError.StorageError(
                s"corrupt $column in SQLite row: ${Option(err.getMessage).getOrElse(err.toString)}"
              )
            )
      }

  /** Strict RFC 8259 JSON lexical, nesting-depth, collection-size, exponent, surrogate, and
    * recursive duplicate-decoded-key validator (aligned with Wave C `JsonlCodec`).
    */
  private[sqlite] def validateStrictJsonText(text: String): Result[String, Unit] =
    val len = text.length

    enum ContainerFrame:
      case ObjExpectKeyOrEnd(keys: Set[String], count: Int)
      case ObjExpectKey(keys: Set[String], count: Int)
      case ObjExpectColon(keys: Set[String], count: Int)
      case ObjExpectCommaOrEnd(keys: Set[String], count: Int)
      case ArrExpectValueOrEnd(count: Int)
      case ArrExpectCommaOrEnd(count: Int)

    @tailrec
    def skipWs(i: Int): Int =
      if i >= len then i
      else
        text.charAt(i) match
          case ' ' | '\t' | '\r' | '\n' => skipWs(i + 1)
          case _                        => i

    def hexDigit(c: Char): Int =
      if c >= '0' && c <= '9' then c - '0'
      else if c >= 'a' && c <= 'f' then 10 + (c - 'a')
      else if c >= 'A' && c <= 'F' then 10 + (c - 'A')
      else -1

    def parseHex4(pos: Int): Result[String, Int] =
      if len - pos < 4 then Result.fail("truncated \\u escape")
      else
        val d0 = hexDigit(text.charAt(pos))
        val d1 = hexDigit(text.charAt(pos + 1))
        val d2 = hexDigit(text.charAt(pos + 2))
        val d3 = hexDigit(text.charAt(pos + 3))
        if d0 < 0 || d1 < 0 || d2 < 0 || d3 < 0 then Result.fail("invalid hex digit in \\u escape")
        else Result.succeed((d0 << 12) | (d1 << 8) | (d2 << 4) | d3)

    /** Parses and unescapes a strict RFC 8259 string starting at opening `"` at `start`. */
    def scanString(start: Int, collectDecoded: Boolean): Result[String, (Int, String)] =
      @tailrec
      def loop(i: Int, acc: List[Char]): Result[String, (Int, String)] =
        if i >= len then Result.fail("unterminated JSON string")
        else
          val c = text.charAt(i)
          if c == '"' then
            val decoded = if collectDecoded then acc.reverse.mkString else ""
            Result.succeed((i + 1, decoded))
          else if c < 0x20 then Result.fail("unescaped control character in JSON string")
          else if c == '\\' then
            if i + 1 >= len then Result.fail("truncated escape sequence in JSON string")
            else
              text.charAt(i + 1) match
                case '"'  => loop(i + 2, if collectDecoded then '"' :: acc else acc)
                case '\\' => loop(i + 2, if collectDecoded then '\\' :: acc else acc)
                case '/'  => loop(i + 2, if collectDecoded then '/' :: acc else acc)
                case 'b'  => loop(i + 2, if collectDecoded then '\b' :: acc else acc)
                case 'f'  => loop(i + 2, if collectDecoded then '\f' :: acc else acc)
                case 'n'  => loop(i + 2, if collectDecoded then '\n' :: acc else acc)
                case 'r'  => loop(i + 2, if collectDecoded then '\r' :: acc else acc)
                case 't'  => loop(i + 2, if collectDecoded then '\t' :: acc else acc)
                case 'u'  =>
                  parseHex4(i + 2) match
                    case Result.Failure(err) => Result.fail(err)
                    case panic: Result.Panic => panic
                    case Result.Success(u)   =>
                      val ch = u.toChar
                      if Character.isHighSurrogate(ch) then
                        if len - (i + 6) >= 6 &&
                          text.charAt(i + 6) == '\\' &&
                          text.charAt(i + 7) == 'u'
                        then
                          parseHex4(i + 8) match
                            case Result.Failure(err) => Result.fail(err)
                            case panic: Result.Panic => panic
                            case Result.Success(u2)  =>
                              val ch2 = u2.toChar
                              if Character.isLowSurrogate(ch2) then
                                val nextAcc = if collectDecoded then ch2 :: ch :: acc else acc
                                loop(i + 12, nextAcc)
                              else Result.fail("lone high surrogate escape in JSON string")
                        else Result.fail("lone high surrogate escape in JSON string")
                      else if Character.isLowSurrogate(ch) then
                        Result.fail("lone low surrogate escape in JSON string")
                      else loop(i + 6, if collectDecoded then ch :: acc else acc)
                case other =>
                  Result.fail(s"invalid escape '\\$other' in JSON string")
          else if Character.isHighSurrogate(c) then
            if i + 1 < len && Character.isLowSurrogate(text.charAt(i + 1)) then
              val nextAcc = if collectDecoded then text.charAt(i + 1) :: c :: acc else acc
              loop(i + 2, nextAcc)
            else Result.fail("lone high surrogate in JSON string")
          else if Character.isLowSurrogate(c) then Result.fail("lone low surrogate in JSON string")
          else loop(i + 1, if collectDecoded then c :: acc else acc)

      loop(start + 1, Nil)

    /** Parses a strict RFC 8259 JSON number starting at `start`. */
    def scanNumber(start: Int): Result[String, Int] =
      @tailrec
      def digits(i: Int): Int =
        if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then digits(i + 1)
        else i

      val i0 = if start < len && text.charAt(start) == '-' then start + 1 else start
      if i0 >= len then Result.fail("expected digit in JSON number")
      else
        val first = text.charAt(i0)
        val afterInt =
          if first == '0' then
            if i0 + 1 < len && text.charAt(i0 + 1) >= '0' && text.charAt(i0 + 1) <= '9' then -1
            else i0 + 1
          else if first >= '1' && first <= '9' then digits(i0 + 1)
          else -1
        if afterInt < 0 then Result.fail("invalid integer part in JSON number")
        else
          val afterFrac =
            if afterInt < len && text.charAt(afterInt) == '.' then
              val dEnd = digits(afterInt + 1)
              if dEnd == afterInt + 1 then -1 else dEnd
            else afterInt
          if afterFrac < 0 then Result.fail("expected fraction digit after '.' in JSON number")
          else if afterFrac < len && (text.charAt(afterFrac) == 'e' || text.charAt(
              afterFrac
            ) == 'E')
          then
            val signPos =
              if afterFrac + 1 < len &&
                (text.charAt(afterFrac + 1) == '+' || text.charAt(afterFrac + 1) == '-')
              then afterFrac + 2
              else afterFrac + 1
            val expEnd = digits(signPos)
            if expEnd == signPos then Result.fail("expected exponent digit in JSON number")
            else
              @tailrec
              def parseExpMag(pos: Int, acc: Long): Long =
                if pos >= expEnd || acc > maxJsonExponentAbs.toLong + 1L then acc
                else parseExpMag(pos + 1, acc * 10L + (text.charAt(pos) - '0').toLong)
              val mag = parseExpMag(signPos, 0L)
              if mag > maxJsonExponentAbs.toLong then
                Result.fail(s"JSON number exponent exceeds maximum magnitude $maxJsonExponentAbs")
              else Result.succeed(expEnd)
          else Result.succeed(afterFrac)

    enum ScanMode:
      case ExpectValue
      case AfterValue
      case StepContainer

    @tailrec
    def runScan(
        mode: ScanMode,
        pos: Int,
        depth: Int,
        stack: List[ContainerFrame]
    ): Result[String, Unit] =
      mode match
        case ScanMode.ExpectValue =>
          val i = skipWs(pos)
          if i >= len then Result.fail("unexpected end of JSON input")
          else
            text.charAt(i) match
              case '{' =>
                if depth + 1 > maxJsonDepth then
                  Result.fail(s"JSON nesting depth exceeds maximum $maxJsonDepth")
                else
                  runScan(
                    ScanMode.StepContainer,
                    i + 1,
                    depth + 1,
                    ContainerFrame.ObjExpectKeyOrEnd(Set.empty, 0) :: stack
                  )
              case '[' =>
                if depth + 1 > maxJsonDepth then
                  Result.fail(s"JSON nesting depth exceeds maximum $maxJsonDepth")
                else
                  runScan(
                    ScanMode.StepContainer,
                    i + 1,
                    depth + 1,
                    ContainerFrame.ArrExpectValueOrEnd(0) :: stack
                  )
              case '"' =>
                scanString(i, collectDecoded = false) match
                  case Result.Failure(err)       => Result.fail(err)
                  case panic: Result.Panic       => panic
                  case Result.Success((next, _)) => runScan(ScanMode.AfterValue, next, depth, stack)
              case 't' =>
                if text.regionMatches(i, "true", 0, 4) then
                  runScan(ScanMode.AfterValue, i + 4, depth, stack)
                else Result.fail("invalid literal in JSON")
              case 'f' =>
                if text.regionMatches(i, "false", 0, 5) then
                  runScan(ScanMode.AfterValue, i + 5, depth, stack)
                else Result.fail("invalid literal in JSON")
              case 'n' =>
                if text.regionMatches(i, "null", 0, 4) then
                  runScan(ScanMode.AfterValue, i + 4, depth, stack)
                else Result.fail("invalid literal in JSON")
              case c if c == '-' || (c >= '0' && c <= '9') =>
                scanNumber(i) match
                  case Result.Failure(err)  => Result.fail(err)
                  case panic: Result.Panic  => panic
                  case Result.Success(next) => runScan(ScanMode.AfterValue, next, depth, stack)
              case other =>
                Result.fail(s"unexpected character '$other' in JSON")
        case ScanMode.AfterValue =>
          stack match
            case Nil =>
              val end = skipWs(pos)
              if end == len then Result.unit
              else Result.fail("trailing characters after JSON value")
            case _ =>
              runScan(ScanMode.StepContainer, pos, depth, stack)
        case ScanMode.StepContainer =>
          stack match
            case Nil => runScan(ScanMode.AfterValue, pos, depth, Nil)
            case ContainerFrame.ObjExpectKeyOrEnd(keys, count) :: rest =>
              val i = skipWs(pos)
              if i >= len then Result.fail("unterminated JSON object")
              else if text.charAt(i) == '}' then
                runScan(ScanMode.AfterValue, i + 1, depth - 1, rest)
              else if text.charAt(i) == '"' then
                if count + 1 > maxJsonCollectionEntries then
                  Result.fail(s"JSON object exceeds maximum $maxJsonCollectionEntries entries")
                else
                  scanString(i, collectDecoded = true) match
                    case Result.Failure(err)         => Result.fail(err)
                    case panic: Result.Panic         => panic
                    case Result.Success((next, key)) =>
                      if keys.contains(key) then Result.fail(s"duplicate JSON object key '$key'")
                      else
                        runScan(
                          ScanMode.StepContainer,
                          next,
                          depth,
                          ContainerFrame.ObjExpectColon(keys + key, count + 1) :: rest
                        )
              else Result.fail("expected string key or '}' in JSON object")
            case ContainerFrame.ObjExpectKey(keys, count) :: rest =>
              val i = skipWs(pos)
              if i >= len then Result.fail("unterminated JSON object")
              else if text.charAt(i) == '"' then
                if count + 1 > maxJsonCollectionEntries then
                  Result.fail(s"JSON object exceeds maximum $maxJsonCollectionEntries entries")
                else
                  scanString(i, collectDecoded = true) match
                    case Result.Failure(err)         => Result.fail(err)
                    case panic: Result.Panic         => panic
                    case Result.Success((next, key)) =>
                      if keys.contains(key) then Result.fail(s"duplicate JSON object key '$key'")
                      else
                        runScan(
                          ScanMode.StepContainer,
                          next,
                          depth,
                          ContainerFrame.ObjExpectColon(keys + key, count + 1) :: rest
                        )
              else Result.fail("expected string key after ',' in JSON object")
            case ContainerFrame.ObjExpectColon(keys, count) :: rest =>
              val i = skipWs(pos)
              if i >= len || text.charAt(i) != ':' then
                Result.fail("expected ':' after JSON object key")
              else
                runScan(
                  ScanMode.ExpectValue,
                  i + 1,
                  depth,
                  ContainerFrame.ObjExpectCommaOrEnd(keys, count) :: rest
                )
            case ContainerFrame.ObjExpectCommaOrEnd(keys, count) :: rest =>
              val i = skipWs(pos)
              if i >= len then Result.fail("unterminated JSON object")
              else
                text.charAt(i) match
                  case ',' =>
                    runScan(
                      ScanMode.StepContainer,
                      i + 1,
                      depth,
                      ContainerFrame.ObjExpectKey(keys, count) :: rest
                    )
                  case '}' =>
                    runScan(ScanMode.AfterValue, i + 1, depth - 1, rest)
                  case _ =>
                    Result.fail("expected ',' or '}' in JSON object")
            case ContainerFrame.ArrExpectValueOrEnd(count) :: rest =>
              val i = skipWs(pos)
              if i >= len then Result.fail("unterminated JSON array")
              else if text.charAt(i) == ']' then
                runScan(ScanMode.AfterValue, i + 1, depth - 1, rest)
              else if count + 1 > maxJsonCollectionEntries then
                Result.fail(s"JSON array exceeds maximum $maxJsonCollectionEntries elements")
              else
                runScan(
                  ScanMode.ExpectValue,
                  i,
                  depth,
                  ContainerFrame.ArrExpectCommaOrEnd(count + 1) :: rest
                )
            case ContainerFrame.ArrExpectCommaOrEnd(count) :: rest =>
              val i = skipWs(pos)
              if i >= len then Result.fail("unterminated JSON array")
              else
                text.charAt(i) match
                  case ',' =>
                    if count + 1 > maxJsonCollectionEntries then
                      Result.fail(s"JSON array exceeds maximum $maxJsonCollectionEntries elements")
                    else
                      runScan(
                        ScanMode.ExpectValue,
                        i + 1,
                        depth,
                        ContainerFrame.ArrExpectCommaOrEnd(count + 1) :: rest
                      )
                  case ']' =>
                    runScan(ScanMode.AfterValue, i + 1, depth - 1, rest)
                  case _ =>
                    Result.fail("expected ',' or ']' in JSON array")

    runScan(ScanMode.ExpectValue, 0, 0, Nil)
end SqliteRowCodec
