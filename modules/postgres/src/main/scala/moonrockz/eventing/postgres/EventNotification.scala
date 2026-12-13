package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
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
  def parseJson(raw: String): Result[EventNotificationError, EventNotification] =
    PgCodec.decodeCanonicalJson(raw).mapFailure(EventNotificationError.InvalidJson.apply).flatMap {
      case Structure.Value.Record(fields) =>
        val map = fields.toMap
        for
          streamIdVal <- requireField(map, "stream_id")
          streamIdStr <- streamIdVal match
            case Structure.Value.Str(s) => Result.succeed(s)
            case _ => Result.fail(EventNotificationError.InvalidFieldType("stream_id", "string"))
          streamId <- StreamId
            .parse(streamIdStr)
            .mapFailure(_ => EventNotificationError.InvalidStreamId(streamIdStr))
          streamType <- map.get("stream_type") match
            case None | Some(Structure.Value.Null) => Result.succeed(Maybe.empty)
            case Some(Structure.Value.Str(s))      =>
              StreamType
                .parse(s)
                .mapFailure(_ => EventNotificationError.InvalidStreamType(s))
                .map(Maybe.Present(_))
            case Some(_) =>
              Result.fail(EventNotificationError.InvalidFieldType("stream_type", "string or null"))
          lastSeqVal <- requireField(map, "last_seq_id")
          lastSeqLong <- extractExactLong("last_seq_id", lastSeqVal)
          lastPos <- GlobalPosition
            .parse(lastSeqLong)
            .mapFailure(_ => EventNotificationError.InvalidGlobalPosition(lastSeqLong))
          eventCountVal <- requireField(map, "event_count")
          eventCountLong <- extractExactLong("event_count", eventCountVal)
          eventCountInt <-
            if eventCountLong < Int.MinValue.toLong || eventCountLong > Int.MaxValue.toLong then
              Result.fail(EventNotificationError.InvalidFieldType("event_count", "32-bit integer"))
            else Result.succeed(eventCountLong.toInt)
          eventCount <- BatchSize
            .parse(eventCountInt)
            .mapFailure(_ => EventNotificationError.InvalidEventCount(eventCountInt))
        yield EventNotification(
          streamId = streamId,
          streamType = streamType,
          lastGlobalPosition = lastPos,
          eventCount = eventCount
        )
      case _ =>
        Result.fail(EventNotificationError.ExpectedJsonObject)
    }

  private def requireField(
      map: Map[String, Structure.Value],
      field: String
  ): Result[EventNotificationError, Structure.Value] =
    map.get(field) match
      case Some(v) => Result.succeed(v)
      case None    => Result.fail(EventNotificationError.MissingField(field))

  private def extractExactLong(
      field: String,
      value: Structure.Value
  ): Result[EventNotificationError, Long] =
    value match
      case Structure.Value.Integer(n) => Result.succeed(n)
      case Structure.Value.BigNum(_)  =>
        Result.fail(EventNotificationError.InvalidFieldType(field, "64-bit integer"))
      case _ =>
        Result.fail(EventNotificationError.InvalidFieldType(field, "integer"))
end EventNotification
