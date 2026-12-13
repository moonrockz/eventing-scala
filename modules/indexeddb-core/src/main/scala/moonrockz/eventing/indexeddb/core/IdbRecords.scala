package moonrockz.eventing.indexeddb.core

import kyo.Chunk
import kyo.Json
import kyo.Maybe
import kyo.Result
import kyo.Structure
import moonrockz.eventing.CausationId
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Externally tagged payload DTO persisted in IndexedDB event and snapshot records.
  *
  * JSON payloads are stored as validated RFC 8259 JSON strings so large numeric precision survives
  * JS structured clone, while binary payloads carry immutable `Chunk[Byte]` bytes (copied to/from
  * standalone `Uint8Array` instances on Scala.js).
  */
enum IdbPayloadDto:
  case Json(raw: String)
  case Binary(contentType: String, bytes: Chunk[Byte])

  /** Converts this wire DTO back into a validated domain `Payload`. */
  def toPayload: Result[IndexedDbCodecError, Payload] =
    this match
      case IdbPayloadDto.Json(raw) =>
        IdbJsonCodec.decodeStrictJson(raw).map(Payload.Json.apply)
      case IdbPayloadDto.Binary(contentType, bytes) =>
        for
          _ <- IdbJsonCodec.checkNoLoneSurrogate("content_type", contentType)
          ct <- ContentType
            .parse(contentType)
            .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid content_type: $err"))
        yield Payload.Binary(IdbPayloadDto.cloneBytes(bytes), ct)
end IdbPayloadDto

object IdbPayloadDto:
  /** Returns an isolated defensive copy of `bytes`. */
  def cloneBytes(bytes: Chunk[Byte]): Chunk[Byte] =
    if bytes.isEmpty then Chunk.empty
    else Chunk.from(bytes.toArray.clone())

  /** Validates and encodes a domain `Payload`, returning both the wire `IdbPayloadDto` and the
    * canonical `Payload` (so first append, reads, and retries agree identically).
    */
  def fromPayloadCanonical(
      payload: Payload
  ): Result[IndexedDbCodecError, (IdbPayloadDto, Payload)] =
    payload match
      case Payload.Json(value) =>
        IdbJsonCodec.encodeCanonicalJson(value).map { case (encoded, canonical) =>
          (IdbPayloadDto.Json(encoded), Payload.Json(canonical))
        }
      case Payload.Binary(bytes, contentType) =>
        IdbJsonCodec.checkNoLoneSurrogate("content_type", contentType.value).map { _ =>
          val isolated = cloneBytes(bytes)
          (IdbPayloadDto.Binary(contentType.value, isolated), Payload.Binary(isolated, contentType))
        }

  /** Validates and encodes a domain `Payload` into an `IdbPayloadDto`. */
  def fromPayload(payload: Payload): Result[IndexedDbCodecError, IdbPayloadDto] =
    fromPayloadCanonical(payload).map(_._1)
end IdbPayloadDto

/** Serializable metadata DTO persisted inside an IndexedDB event record. */
final case class IdbMetadataDto(
    correlationId: Maybe[String],
    causationId: Maybe[String],
    custom: Chunk[(String, String)]
):
  /** Converts this DTO back into a validated domain `EventMetadata`. */
  def toMetadata: Result[IndexedDbCodecError, EventMetadata] =
    for
      corr <- correlationId match
        case Maybe.Absent     => Result.succeed(Maybe.empty[CorrelationId])
        case Maybe.Present(s) =>
          CorrelationId
            .parse(s)
            .map(Maybe.Present(_))
            .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid correlation_id: $err"))
      caus <- causationId match
        case Maybe.Absent     => Result.succeed(Maybe.empty[CausationId])
        case Maybe.Present(s) =>
          CausationId
            .parse(s)
            .map(Maybe.Present(_))
            .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid causation_id: $err"))
      customMap <-
        @tailrec
        def loop(
            idx: Int,
            acc: Map[String, String]
        ): Result[IndexedDbCodecError, Map[String, String]] =
          if idx >= custom.length then Result.succeed(acc)
          else
            val (k, v) = custom(idx)
            if IdbJsonCodec.hasLoneSurrogate(k) then
              Result.fail(
                IndexedDbCodecError.InvalidRecord("metadata custom key contains a lone surrogate")
              )
            else if IdbJsonCodec.hasLoneSurrogate(v) then
              Result.fail(
                IndexedDbCodecError.InvalidRecord(
                  s"metadata custom value for '$k' contains a lone surrogate"
                )
              )
            else loop(idx + 1, acc.updated(k, v))
        loop(0, Map.empty)
    yield EventMetadata(correlationId = corr, causationId = caus, custom = customMap)
end IdbMetadataDto

object IdbMetadataDto:
  /** Converts domain `EventMetadata` into a validated `IdbMetadataDto`. */
  def fromMetadata(meta: EventMetadata): Result[IndexedDbCodecError, IdbMetadataDto] =
    val entries = meta.entries
    val corrOpt = meta.correlationId.map(_.value)
    val causOpt = meta.causationId.map(_.value)
    for
      _ <- corrOpt match
        case Maybe.Present(s) => IdbJsonCodec.checkNoLoneSurrogate("correlation_id", s)
        case Maybe.Absent     => Result.unit
      _ <- causOpt match
        case Maybe.Present(s) => IdbJsonCodec.checkNoLoneSurrogate("causation_id", s)
        case Maybe.Absent     => Result.unit
      _ <-
        @tailrec
        def checkEntries(idx: Int): Result[IndexedDbCodecError, Unit] =
          if idx >= entries.length then Result.unit
          else
            val (k, v) = entries(idx)
            if IdbJsonCodec.hasLoneSurrogate(k) then
              Result.fail(
                IndexedDbCodecError.InvalidRecord("metadata custom key contains a lone surrogate")
              )
            else if IdbJsonCodec.hasLoneSurrogate(v) then
              Result.fail(
                IndexedDbCodecError.InvalidRecord(
                  s"metadata custom value for '$k' contains a lone surrogate"
                )
              )
            else checkEntries(idx + 1)
        checkEntries(0)
    yield IdbMetadataDto(correlationId = corrOpt, causationId = causOpt, custom = entries)
end IdbMetadataDto

private[core] object IdbDecimalCodec:
  /** Parses a strict base-10 non-negative `Long` with no leading/trailing whitespace or `+` sign.
    */
  def parseStrictNonNegativeLong(field: String, text: String): Result[IndexedDbCodecError, Long] =
    if text.isEmpty then Result.fail(IndexedDbCodecError.InvalidRecord(s"empty $field"))
    else if text.length > 1 && text.charAt(0) == '0' then
      Result.fail(IndexedDbCodecError.InvalidRecord(s"invalid $field `$text`: leading zero"))
    else
      @tailrec
      def loop(idx: Int, acc: Long): Result[IndexedDbCodecError, Long] =
        if idx >= text.length then Result.succeed(acc)
        else
          val c = text.charAt(idx)
          if c < '0' || c > '9' then
            Result.fail(IndexedDbCodecError.InvalidRecord(s"invalid $field `$text`"))
          else
            val d = (c - '0').toLong
            if acc > (Long.MaxValue - d) / 10L then
              Result.fail(IndexedDbCodecError.InvalidRecord(s"overflow in $field `$text`"))
            else loop(idx + 1, acc * 10L + d)
      loop(0, 0L)
end IdbDecimalCodec

/** Persisted IndexedDB event record DTO stored in `eventing_events`.
  *
  * All 64-bit integer coordinates are carried as decimal strings alongside their 8-byte unsigned
  * big-endian binary keys.
  */
final case class IdbEventRecord(
    globalPosKey: Chunk[Byte],
    globalPosition: String,
    streamId: String,
    streamType: Maybe[String],
    streamVersionKey: Chunk[Byte],
    streamVersion: String,
    eventId: String,
    eventType: String,
    schemaVersion: Int,
    recordedAt: String,
    metadata: IdbMetadataDto,
    payload: IdbPayloadDto
):
  /** Converts this wire record back into a validated domain `StoredEvent[Payload]`. */
  def toStoredEvent: Result[IndexedDbCodecError, StoredEvent[Payload]] =
    for
      gpKeyRaw <- IdbKeys.decodeInt64Key(globalPosKey)
      gpRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("global_position", globalPosition)
      _ <-
        if gpKeyRaw == gpRaw then Result.unit
        else
          Result.fail(
            IndexedDbCodecError.InvalidRecord(
              s"global_pos_key ($gpKeyRaw) does not match global_position ($gpRaw)"
            )
          )
      gp <- GlobalPosition
        .parse(gpRaw)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid global_position: $err"))
      svKeyRaw <- IdbKeys.decodeInt64Key(streamVersionKey)
      svRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("stream_version", streamVersion)
      _ <-
        if svKeyRaw == svRaw then Result.unit
        else
          Result.fail(
            IndexedDbCodecError.InvalidRecord(
              s"stream_version_key ($svKeyRaw) does not match stream_version ($svRaw)"
            )
          )
      sv <- StreamVersion
        .parse(svRaw)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid stream_version: $err"))
      sid <- StreamId
        .parse(streamId)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid stream_id: $err"))
      st <- streamType match
        case Maybe.Absent     => Result.succeed(Maybe.empty[StreamType])
        case Maybe.Present(s) =>
          StreamType
            .parse(s)
            .map(Maybe.Present(_))
            .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid stream_type: $err"))
      eid <- EventId
        .parse(eventId)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid event_id: $err"))
      et <- EventType
        .parse(eventType)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid event_type: $err"))
      schVer <- SchemaVersion
        .parse(schemaVersion)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid schema_version: $err"))
      tsRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("recorded_at", recordedAt)
      ts <- Timestamp
        .parse(tsRaw)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid recorded_at: $err"))
      meta <- metadata.toMetadata
      data <- payload.toPayload
    yield StoredEvent(
      eventId = eid,
      streamId = sid,
      streamType = st,
      streamVersion = sv,
      globalPosition = gp,
      eventType = et,
      schemaVersion = schVer,
      recordedAt = ts,
      metadata = meta,
      data = data
    )
end IdbEventRecord

object IdbEventRecord:
  /** Encodes a `StoredEvent[Payload]` into an `IdbEventRecord`, returning both the wire record and
    * the canonical `StoredEvent[Payload]`.
    */
  def fromStoredEventCanonical(
      event: StoredEvent[Payload]
  ): Result[IndexedDbCodecError, (IdbEventRecord, StoredEvent[Payload])] =
    val stOpt = event.streamType.map(_.value)
    for
      _ <- IdbJsonCodec.checkNoLoneSurrogate("event_id", event.eventId.value)
      _ <- IdbJsonCodec.checkNoLoneSurrogate("stream_id", event.streamId.value)
      _ <- stOpt match
        case Maybe.Present(s) => IdbJsonCodec.checkNoLoneSurrogate("stream_type", s)
        case Maybe.Absent     => Result.unit
      _ <- IdbJsonCodec.checkNoLoneSurrogate("event_type", event.eventType.value)
      metaDto <- IdbMetadataDto.fromMetadata(event.metadata)
      payloadPair <- IdbPayloadDto.fromPayloadCanonical(event.data)
    yield
      val (payloadDto, canonicalPayload) = payloadPair
      val rec = IdbEventRecord(
        globalPosKey = IdbKeys.globalPositionKey(event.globalPosition),
        globalPosition = event.globalPosition.toLong.toString,
        streamId = event.streamId.value,
        streamType = stOpt,
        streamVersionKey = IdbKeys.streamVersionKey(event.streamVersion),
        streamVersion = event.streamVersion.toLong.toString,
        eventId = event.eventId.value,
        eventType = event.eventType.value,
        schemaVersion = event.schemaVersion.toInt,
        recordedAt = event.recordedAt.epochMillis.toString,
        metadata = metaDto,
        payload = payloadDto
      )
      val canonicalEvent = event.copy(data = canonicalPayload)
      (rec, canonicalEvent)

  /** Encodes a `StoredEvent[Payload]` into an `IdbEventRecord`. */
  def fromStoredEvent(event: StoredEvent[Payload]): Result[IndexedDbCodecError, IdbEventRecord] =
    fromStoredEventCanonical(event).map(_._1)
end IdbEventRecord

/** Persisted IndexedDB checkpoint record DTO stored in `eventing_checkpoints`. */
final case class IdbCheckpointRecord(position: String):
  /** Decodes this DTO back into a validated `GlobalPosition`. */
  def toGlobalPosition: Result[IndexedDbCodecError, GlobalPosition] =
    for
      raw <- IdbDecimalCodec.parseStrictNonNegativeLong("checkpoint.position", position)
      gp <- GlobalPosition
        .parse(raw)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid checkpoint position: $err"))
    yield gp
end IdbCheckpointRecord

object IdbCheckpointRecord:
  /** Encodes a `GlobalPosition` into an `IdbCheckpointRecord`. */
  def fromGlobalPosition(position: GlobalPosition): IdbCheckpointRecord =
    IdbCheckpointRecord(position.toLong.toString)
end IdbCheckpointRecord

/** Persisted IndexedDB snapshot record DTO stored in `eventing_snapshots`. */
final case class IdbSnapshotRecord(
    streamVersion: String,
    schemaVersion: Int,
    recordedAt: String,
    payload: IdbPayloadDto
):
  /** Decodes this DTO for `streamId` back into a validated domain `Snapshot`. */
  def toSnapshot(streamId: StreamId): Result[IndexedDbCodecError, Snapshot] =
    for
      svRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("snapshot.stream_version", streamVersion)
      sv <- StreamVersion
        .parse(svRaw)
        .mapFailure(err =>
          IndexedDbCodecError.InvalidRecord(s"invalid snapshot stream_version: $err")
        )
      schVer <- SchemaVersion
        .parse(schemaVersion)
        .mapFailure(err =>
          IndexedDbCodecError.InvalidRecord(s"invalid snapshot schema_version: $err")
        )
      tsRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("snapshot.recorded_at", recordedAt)
      ts <- Timestamp
        .parse(tsRaw)
        .mapFailure(err => IndexedDbCodecError.InvalidRecord(s"invalid snapshot recorded_at: $err"))
      data <- payload.toPayload
    yield Snapshot(
      streamId = streamId,
      streamVersion = sv,
      schemaVersion = schVer,
      payload = data,
      recordedAt = ts
    )
end IdbSnapshotRecord

object IdbSnapshotRecord:
  /** Validates and encodes a domain `Snapshot` into an `IdbSnapshotRecord`. */
  def fromSnapshot(snapshot: Snapshot): Result[IndexedDbCodecError, IdbSnapshotRecord] =
    for
      _ <- IdbJsonCodec.checkNoLoneSurrogate("stream_id", snapshot.streamId.value)
      payloadDto <- IdbPayloadDto.fromPayload(snapshot.payload)
    yield IdbSnapshotRecord(
      streamVersion = snapshot.streamVersion.toLong.toString,
      schemaVersion = snapshot.schemaVersion.toInt,
      recordedAt = snapshot.recordedAt.epochMillis.toString,
      payload = payloadDto
    )
end IdbSnapshotRecord

/** Value stored in a custom user projection object store (externally tagged on disk). */
enum IdbProjectionValue:
  case Json(value: Structure.Value)
  case Binary(bytes: Chunk[Byte])

  /** Validates and canonicalizes this projection value (returning canonical `Structure.Value` for
    * JSON and an isolated byte copy for Binary).
    */
  def canonicalize: Result[IndexedDbCodecError, IdbProjectionValue] =
    this match
      case IdbProjectionValue.Json(value) =>
        IdbJsonCodec.encodeCanonicalJson(value).map { case (_, canonical) =>
          IdbProjectionValue.Json(canonical)
        }
      case IdbProjectionValue.Binary(bytes) =>
        Result.succeed(IdbProjectionValue.Binary(IdbPayloadDto.cloneBytes(bytes)))
end IdbProjectionValue

/** Identifies a single record in a declared custom projection object store.
  *
  * `key` is free-text ordered by UTF-16 code units in W3C IndexedDB.
  */
final case class IdbProjectionKey(store: ObjectStoreName, key: String)

object IdbProjectionKey:
  given Ordering[IdbProjectionKey] =
    Ordering.by(k => (k.store.asString, k.key))
end IdbProjectionKey

/** Immutable snapshot of pre-fetched projection records passed to
  * `IndexedDbInlineProjection.project`.
  */
final class IdbProjectionSnapshot private (
    private val entries: Map[IdbProjectionKey, IdbProjectionValue]
):
  /** Returns the pre-fetched value for `key`, or `Maybe.empty` if absent. */
  def get(key: IdbProjectionKey): Maybe[IdbProjectionValue] =
    entries.get(key) match
      case Some(IdbProjectionValue.Binary(b)) =>
        Maybe.Present(IdbProjectionValue.Binary(IdbPayloadDto.cloneBytes(b)))
      case Some(v) => Maybe.Present(v)
      case None    => Maybe.empty

  /** Returns the number of present entries in this snapshot. */
  def length: Int = entries.size

  /** Returns whether this snapshot has no present entries. */
  def isEmpty: Boolean = entries.isEmpty
end IdbProjectionSnapshot

object IdbProjectionSnapshot:
  /** Empty projection snapshot. */
  val empty: IdbProjectionSnapshot = new IdbProjectionSnapshot(Map.empty)

  /** Builds an immutable `IdbProjectionSnapshot` from key-value pairs. */
  def fromEntries(
      items: Chunk[(IdbProjectionKey, Maybe[IdbProjectionValue])]
  ): IdbProjectionSnapshot =
    @tailrec
    def loop(
        idx: Int,
        acc: Map[IdbProjectionKey, IdbProjectionValue]
    ): Map[IdbProjectionKey, IdbProjectionValue] =
      if idx >= items.length then acc
      else
        val (k, opt) = items(idx)
        opt match
          case Maybe.Present(IdbProjectionValue.Binary(b)) =>
            loop(idx + 1, acc.updated(k, IdbProjectionValue.Binary(IdbPayloadDto.cloneBytes(b))))
          case Maybe.Present(v) =>
            loop(idx + 1, acc.updated(k, v))
          case Maybe.Absent =>
            loop(idx + 1, acc)
    new IdbProjectionSnapshot(loop(0, Map.empty))
end IdbProjectionSnapshot

/** Declarative write operation emitted by an `IndexedDbInlineProjection` inside an append
  * transaction.
  */
enum IdbProjectionOp:
  case Put(store: ObjectStoreName, key: String, value: IdbProjectionValue)
  case Delete(store: ObjectStoreName, key: String)

/** Pure declarative transactional inline projection executed sequentially inside the same
  * `readwrite` IndexedDB transaction as `EventStore.append`.
  */
trait IndexedDbInlineProjection:
  /** Keys to read from declared projection stores before `project` executes. */
  def keysToRead(events: Chunk[StoredEvent[Payload]]): Chunk[IdbProjectionKey] =
    val _ = events
    Chunk.empty

  /** Computes declarative `Put` and `Delete` operations from the committed batch and pre-fetched
    * snapshot without async suspension or side effects.
    *
    * Returning `Result.Failure(err)` aborts the enclosing IndexedDB `readwrite` transaction
    * atomically and preserves `err`. Returning `Result.Panic(cause)` also aborts the transaction
    * atomically and normalizes into `EventStoreError.StorageError` for W3C IndexedDB callback
    * parity across `InMemoryIdbBackend` and `BrowserIdbBackend`.
    */
  def project(
      events: Chunk[StoredEvent[Payload]],
      snapshot: IdbProjectionSnapshot
  ): Result[EventStoreError, Chunk[IdbProjectionOp]]
end IndexedDbInlineProjection

object IndexedDbInlineProjection:
  /** Constructs an `IndexedDbInlineProjection` from pure `keysToRead` (optional) and `project`
    * functions.
    */
  def apply(
      keysToRead: Chunk[StoredEvent[Payload]] => Chunk[IdbProjectionKey] = _ => Chunk.empty,
      project: (
          Chunk[StoredEvent[Payload]],
          IdbProjectionSnapshot
      ) => Result[EventStoreError, Chunk[IdbProjectionOp]]
  ): IndexedDbInlineProjection =
    val keysFn = keysToRead
    val projectFn = project
    new IndexedDbInlineProjection:
      override def keysToRead(events: Chunk[StoredEvent[Payload]]): Chunk[IdbProjectionKey] =
        keysFn(events)

      override def project(
          events: Chunk[StoredEvent[Payload]],
          snapshot: IdbProjectionSnapshot
      ): Result[EventStoreError, Chunk[IdbProjectionOp]] =
        projectFn(events, snapshot)
end IndexedDbInlineProjection

/** Notification emitted strictly after a non-empty newly committed batch completes `tx.oncomplete`.
  *
  * Enforces `firstPosition <= lastPosition` at construction time.
  */
final case class CommitNotification private (
    database: IndexedDbName,
    streamId: StreamId,
    streamType: Maybe[StreamType],
    firstPosition: GlobalPosition,
    lastPosition: GlobalPosition,
    streamVersion: StreamVersion
):
  /** Serializes this notification to a wire JSON string for `BroadcastChannel`. */
  def toJsonString: String =
    val base = Chunk(
      "database" -> Structure.Value.Str(database.asString),
      "stream_id" -> Structure.Value.Str(streamId.value),
      "first_position" -> Structure.Value.Str(firstPosition.toLong.toString),
      "last_position" -> Structure.Value.Str(lastPosition.toLong.toString),
      "stream_version" -> Structure.Value.Str(streamVersion.toLong.toString)
    )
    val fields = streamType match
      case Maybe.Present(st) => base.append("stream_type" -> Structure.Value.Str(st.value))
      case Maybe.Absent      => base
    Json.encode(Structure.Value.Record(fields))
end CommitNotification

object CommitNotification:
  /** Parses and validates a `CommitNotification`, rejecting `firstPosition > lastPosition`. */
  def parse(
      database: IndexedDbName,
      streamId: StreamId,
      streamType: Maybe[StreamType] = Maybe.empty,
      firstPosition: GlobalPosition,
      lastPosition: GlobalPosition,
      streamVersion: StreamVersion
  ): Result[IndexedDbCodecError, CommitNotification] =
    if firstPosition.toLong > lastPosition.toLong then
      Result.fail(IndexedDbCodecError.InvalidCommitRange(firstPosition, lastPosition))
    else
      Result.succeed(
        new CommitNotification(
          database = database,
          streamId = streamId,
          streamType = streamType,
          firstPosition = firstPosition,
          lastPosition = lastPosition,
          streamVersion = streamVersion
        )
      )

  /** Parses an untrusted wire JSON string from `BroadcastChannel` into a validated
    * `CommitNotification`, returning `Maybe.empty` on malformed JSON, missing fields, invalid
    * coordinates, or reversed position ranges.
    */
  def parseUntrusted(text: String): Maybe[CommitNotification] =
    IdbJsonCodec.decodeStrictJson(text) match
      case Result.Success(Structure.Value.Record(fields)) =>
        val map = fields.toMap
        val parsed: Result[IndexedDbCodecError, CommitNotification] =
          for
            dbStr <- requireStringField(map, "database")
            sidStr <- requireStringField(map, "stream_id")
            fpStr <- requireStringField(map, "first_position")
            lpStr <- requireStringField(map, "last_position")
            svStr <- requireStringField(map, "stream_version")
            stOpt <- optionalStringField(map, "stream_type")
            db <- IndexedDbName
              .parse(dbStr)
              .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            sid <- StreamId
              .parse(sidStr)
              .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            st <- stOpt match
              case Maybe.Absent     => Result.succeed(Maybe.empty[StreamType])
              case Maybe.Present(s) =>
                StreamType
                  .parse(s)
                  .map(Maybe.Present(_))
                  .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            fpRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("first_position", fpStr)
            lpRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("last_position", lpStr)
            svRaw <- IdbDecimalCodec.parseStrictNonNegativeLong("stream_version", svStr)
            fp <- GlobalPosition
              .parse(fpRaw)
              .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            lp <- GlobalPosition
              .parse(lpRaw)
              .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            sv <- StreamVersion
              .parse(svRaw)
              .mapFailure(e => IndexedDbCodecError.InvalidRecord(e.toString))
            notif <- parse(
              database = db,
              streamId = sid,
              streamType = st,
              firstPosition = fp,
              lastPosition = lp,
              streamVersion = sv
            )
          yield notif
        parsed match
          case Result.Success(n) => Maybe.Present(n)
          case Result.Failure(_) => Maybe.empty
          case _: Result.Panic   => Maybe.empty
      case _ =>
        Maybe.empty

  private def requireStringField(
      map: Map[String, Structure.Value],
      key: String
  ): Result[IndexedDbCodecError, String] =
    map.get(key) match
      case Some(Structure.Value.Str(s)) => Result.succeed(s)
      case _                            =>
        Result.fail(IndexedDbCodecError.InvalidRecord(s"missing or non-string field '$key'"))

  private def optionalStringField(
      map: Map[String, Structure.Value],
      key: String
  ): Result[IndexedDbCodecError, Maybe[String]] =
    map.get(key) match
      case None | Some(Structure.Value.Null) => Result.succeed(Maybe.empty)
      case Some(Structure.Value.Str(s))      => Result.succeed(Maybe.Present(s))
      case _                                 =>
        Result.fail(IndexedDbCodecError.InvalidRecord(s"non-string field '$key'"))
end CommitNotification
