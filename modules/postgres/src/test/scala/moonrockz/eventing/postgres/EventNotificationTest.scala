package moonrockz.eventing.postgres

import kyo.Maybe
import kyo.Result
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType

class EventNotificationTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  "EventNotification" - {
    "round-trips with present, absent, and null stream_type and parses PostgreSQL jsonb::text formatting" in {
      val withType = EventNotification(
        streamId = unwrap(StreamId.parse("account-42")),
        streamType = Maybe.Present(unwrap(StreamType.parse("account"))),
        lastGlobalPosition = unwrap(GlobalPosition.parse(Long.MaxValue)),
        eventCount = unwrap(BatchSize.parse(Int.MaxValue))
      )
      assert(EventNotification.parseJson(withType.toJsonString) == Result.Success(withType))

      val withoutType = EventNotification(
        streamId = unwrap(StreamId.parse("account-42")),
        streamType = Maybe.empty,
        lastGlobalPosition = unwrap(GlobalPosition.parse(1L)),
        eventCount = unwrap(BatchSize.parse(1))
      )
      assert(EventNotification.parseJson(withoutType.toJsonString) == Result.Success(withoutType))

      // PostgreSQL jsonb::text reorders keys and inserts spaces; missing stream_type is accepted.
      val pgJsonbText =
        """{"event_count": 3, "last_seq_id": 9223372036854775807, "stream_id": "acc-9", "stream_type": null}"""
      val parsedPg = unwrap(EventNotification.parseJson(pgJsonbText))
      assert(parsedPg.streamId == unwrap(StreamId.parse("acc-9")))
      assert(parsedPg.streamType.isEmpty)
      assert(parsedPg.lastGlobalPosition == unwrap(GlobalPosition.parse(Long.MaxValue)))
      assert(parsedPg.eventCount == unwrap(BatchSize.parse(3)))

      val omittedType = """{"stream_id":"acc-9","last_seq_id":5,"event_count":2}"""
      assert(
        EventNotification.parseJson(omittedType).map(_.streamType) == Result.Success(Maybe.empty)
      )
    }

    "rejects leading-zero numbers (01), decimals, overflows, missing fields, and invalid domains" in {
      // Strict RFC 8259 rejects leading zeros such as 01.
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":01,"event_count":1}""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidJson])
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":1,"event_count":01}""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidJson])
      )
      assert(
        EventNotification.parseJson("[1,2,3]") == Result.Failure(
          EventNotificationError.ExpectedJsonObject
        )
      )
      assert(
        EventNotification.parseJson("""{"last_seq_id":1,"event_count":1}""") == Result.Failure(
          EventNotificationError.MissingField("stream_id")
        )
      )
      assert(
        EventNotification.parseJson("""{"stream_id":"a","event_count":1}""") == Result.Failure(
          EventNotificationError.MissingField("last_seq_id")
        )
      )
      assert(
        EventNotification.parseJson("""{"stream_id":"a","last_seq_id":1}""") == Result.Failure(
          EventNotificationError.MissingField("event_count")
        )
      )
      assert(
        EventNotification.parseJson(
          """{"stream_id":"a","last_seq_id":0,"event_count":1}"""
        ) == Result.Failure(
          EventNotificationError.InvalidGlobalPosition(0L)
        )
      )
      assert(
        EventNotification.parseJson(
          """{"stream_id":"a","last_seq_id":1,"event_count":0}"""
        ) == Result.Failure(
          EventNotificationError.InvalidEventCount(0)
        )
      )
      // Overflow past Long.MaxValue or Int.MaxValue is rejected.
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":9223372036854775808,"event_count":1}""")
          .isFailure
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":1,"event_count":2147483648}""")
          .isFailure
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":1.5,"event_count":1}""")
          .isFailure
      )
      // BigNum-backed decimals / scientific notation above 2^53 must be rejected.
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":9007199254740993.0,"event_count":1}""") ==
          Result.Failure(EventNotificationError.InvalidFieldType("last_seq_id", "64-bit integer"))
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":9223372036854775807.0,"event_count":1}""") ==
          Result.Failure(EventNotificationError.InvalidFieldType("last_seq_id", "64-bit integer"))
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":9007199254740993e0,"event_count":1}""") ==
          Result.Failure(EventNotificationError.InvalidFieldType("last_seq_id", "64-bit integer"))
      )
      // Negative numbers, duplicate keys, trailing garbage, control chars, and invalid domain strings.
      assert(
        EventNotification.parseJson("""{"stream_id":"a","last_seq_id":-1,"event_count":1}""") ==
          Result.Failure(EventNotificationError.InvalidGlobalPosition(-1L))
      )
      assert(
        EventNotification.parseJson("""{"stream_id":"a","last_seq_id":1,"event_count":-1}""") ==
          Result.Failure(EventNotificationError.InvalidEventCount(-1))
      )
      assert(
        EventNotification.parseJson(
          """{"stream_id":"a","last_seq_id":1,"event_count":-2147483649}"""
        ) == Result.Failure(
          EventNotificationError.InvalidFieldType("event_count", "32-bit integer")
        )
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","stream_id":"b","last_seq_id":1,"event_count":1}""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidJson])
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","last_seq_id":1,"event_count":1} trailing""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidJson])
      )
      assert(
        EventNotification
          .parseJson("{\"stream_id\":\"a\u0001b\",\"last_seq_id\":1,\"event_count\":1}")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidJson])
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"   ","last_seq_id":1,"event_count":1}""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidStreamId])
      )
      assert(
        EventNotification
          .parseJson("""{"stream_id":"a","stream_type":"   ","last_seq_id":1,"event_count":1}""")
          .failure
          .exists(_.isInstanceOf[EventNotificationError.InvalidStreamType])
      )
      assert(
        EventNotification
          .parseJson(
            """{"stream_id":"a","stream_type":42,"last_seq_id":1,"event_count":1}"""
          ) == Result.Failure(
          EventNotificationError.InvalidFieldType("stream_type", "string or null")
        )
      )

      // Escaped JSON quotes, backslashes, and Unicode in streamId round-trip safely through toJsonString.
      val escaped = EventNotification(
        streamId = unwrap(StreamId.parse("acc\"\\/é-42")),
        streamType = Maybe.empty,
        lastGlobalPosition = unwrap(GlobalPosition.parse(7L)),
        eventCount = unwrap(BatchSize.parse(2))
      )
      assert(escaped.toJsonString.contains("\\\""))
      assert(EventNotification.parseJson(escaped.toJsonString) == Result.Success(escaped))
    }

    "formats search_path entries consistently with kyo.PostgresConfig" in {
      assert(PgNotificationListener.formatSearchPath(kyo.Chunk.empty) == kyo.Absent)
      assert(
        PgNotificationListener.formatSearchPath(
          kyo.Chunk("$user", "public", "MySchema", "tenant-1", "a\"b")
        ) ==
          kyo.Present("""$user,public,"MySchema","tenant-1","a""b"""")
      )
    }
  }
end EventNotificationTest
