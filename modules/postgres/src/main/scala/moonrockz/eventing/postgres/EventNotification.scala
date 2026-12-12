package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Structure
import moonrockz.eventing.BatchSize
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType

/** Parse failure returned when decoding a PostgreSQL `NOTIFY` JSON payload into an
  * `EventNotification`.
  */
enum EventNotificationError derives CanEqual:
  case InvalidJson(reason: String)
  case ExpectedJsonObject
  case MissingField(field: String)
  case InvalidFieldType(field: String, expected: String)
  case InvalidStreamId(input: String)
  case InvalidStreamType(input: String)
  case InvalidGlobalPosition(value: Long)
  case InvalidEventCount(value: Int)
end EventNotificationError

/** Typed PostgreSQL `LISTEN`/`NOTIFY` wake-up payload emitted by `append_events` and deferred
  * transactional notifications.
  */
final case class EventNotification(
    streamId: StreamId,
    streamType: Maybe[StreamType],
    lastGlobalPosition: GlobalPosition,
    eventCount: BatchSize
) derives CanEqual:

  /** Serializes this notification into compact JSON matching `append_events` `jsonb_build_object`
    * semantic fields (`stream_id`, `stream_type`, `last_seq_id`, `event_count`).
    */
  def toJsonString: String =
    val streamTypeVal: Structure.Value = streamType match
      case Maybe.Present(st) => Structure.Value.Str(st.value)
      case Maybe.Absent      => Structure.Value.Null
    PgCodec.encodeCanonicalJson(
      Structure.Value.Record(
        Chunk(
          "stream_id" -> Structure.Value.Str(streamId.value),
          "stream_type" -> streamTypeVal,
          "last_seq_id" -> Structure.Value.Integer(lastGlobalPosition.toLong),
          "event_count" -> Structure.Value.Integer(eventCount.toInt.toLong)
        )
      )
    )
end EventNotification

object EventNotification:
  /** Parses a raw PostgreSQL `NOTIFY` JSON payload into a validated `EventNotification`.
    *
    * Enforces strict RFC 8259 numeric syntax (rejecting leading zeros such as `01`, decimals,
    * strings, or out-of-range integers), accepts missing or `null` `stream_type`, and matches the
    * four semantic fields regardless of PostgreSQL `jsonb::text` key ordering or whitespace.
    */
  def parseJson(raw: String): Either[EventNotificationError, EventNotification] =
    PgCodec.decodeCanonicalJson(raw).left.map(EventNotificationError.InvalidJson.apply).flatMap {
      case Structure.Value.Record(fields) =>
        val map = fields.toMap
        for
          streamIdVal <- map
            .get("stream_id")
            .toRight(EventNotificationError.MissingField("stream_id"))
          streamIdStr <- streamIdVal match
            case Structure.Value.Str(s) => Right(s)
            case _ => Left(EventNotificationError.InvalidFieldType("stream_id", "string"))
          streamId <- StreamId
            .parse(streamIdStr)
            .left
            .map(_ => EventNotificationError.InvalidStreamId(streamIdStr))
          streamType <- map.get("stream_type") match
            case None | Some(Structure.Value.Null) => Right(Maybe.empty)
            case Some(Structure.Value.Str(s))      =>
              StreamType
                .parse(s)
                .left
                .map(_ => EventNotificationError.InvalidStreamType(s))
                .map(Maybe.Present(_))
            case Some(_) =>
              Left(EventNotificationError.InvalidFieldType("stream_type", "string or null"))
          lastSeqVal <- map
            .get("last_seq_id")
            .toRight(EventNotificationError.MissingField("last_seq_id"))
          lastSeqLong <- extractExactLong("last_seq_id", lastSeqVal)
          lastPos <- GlobalPosition
            .parse(lastSeqLong)
            .left
            .map(_ => EventNotificationError.InvalidGlobalPosition(lastSeqLong))
          eventCountVal <- map
            .get("event_count")
            .toRight(EventNotificationError.MissingField("event_count"))
          eventCountLong <- extractExactLong("event_count", eventCountVal)
          eventCountInt <-
            if eventCountLong < Int.MinValue.toLong || eventCountLong > Int.MaxValue.toLong then
              Left(EventNotificationError.InvalidFieldType("event_count", "32-bit integer"))
            else Right(eventCountLong.toInt)
          eventCount <- BatchSize
            .parse(eventCountInt)
            .left
            .map(_ => EventNotificationError.InvalidEventCount(eventCountInt))
        yield EventNotification(
          streamId = streamId,
          streamType = streamType,
          lastGlobalPosition = lastPos,
          eventCount = eventCount
        )
      case _ =>
        Left(EventNotificationError.ExpectedJsonObject)
    }

  private def extractExactLong(
      field: String,
      value: Structure.Value
  ): Either[EventNotificationError, Long] =
    value match
      case Structure.Value.Integer(n) => Right(n)
      case Structure.Value.BigNum(_)  =>
        Left(EventNotificationError.InvalidFieldType(field, "64-bit integer"))
      case _ =>
        Left(EventNotificationError.InvalidFieldType(field, "integer"))
end EventNotification
