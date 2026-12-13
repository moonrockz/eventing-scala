package moonrockz.eventing

import kyo.Chunk
import kyo.Json
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*

class EventsTest extends Test[Any]:
  "Payload, ProposedEvent, and StoredEvent" - {
    "preserve payload kinds, equality, defaults, coordinates, and map" in {
      val jsonPayload = Payload.Json(
        Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(50L)))
      )
      assert(jsonPayload.kind == PayloadKind.Json)

      val result =
        for
          ct <- ContentType.parse("application/octet-stream")
          eventId <- EventId.parse("evt-1")
          eventType <- EventType.parse("account.deposited.v1")
          schemaVersion <- SchemaVersion.parse(2)
          corr <- CorrelationId.parse("corr-1")
          caus <- CausationId.parse("caus-1")
          streamId <- StreamId.parse("account-1")
          streamType <- StreamType.parse("account")
          recordedAt <- Timestamp.parse(12_345L)
        yield
          val bytes = Chunk[Byte](1, 2, 3)
          val binPayload = Payload.Binary(bytes, ct)
          assert(binPayload.kind == PayloadKind.Binary)
          assert(binPayload == Payload.Binary(Chunk[Byte](1, 2, 3), ct))
          assert(binPayload != Payload.Binary(Chunk[Byte](1, 2, 4), ct))

          val metadata = EventMetadata(
            correlationId = Maybe.Present(corr),
            causationId = Maybe.Present(caus),
            custom = Map("tenant" -> "acme")
          )

          val proposedDefault = ProposedEvent(
            eventId = eventId,
            eventType = eventType,
            payload = jsonPayload
          )
          assert(proposedDefault.schemaVersion == SchemaVersion.first)
          assert(proposedDefault.metadata == EventMetadata.empty)

          val proposed = ProposedEvent(
            eventId = eventId,
            eventType = eventType,
            schemaVersion = schemaVersion,
            payload = jsonPayload,
            metadata = metadata
          )
          assert(proposed.eventId == eventId)
          assert(proposed.eventType == eventType)
          assert(proposed.schemaVersion == schemaVersion)
          assert(proposed.payload == jsonPayload)
          assert(proposed.metadata == metadata)

          val streamVersion = StreamVersion.first
          val globalPosition = GlobalPosition.first

          val storedDefault = StoredEvent(
            eventId = eventId,
            streamId = streamId,
            streamVersion = streamVersion,
            globalPosition = globalPosition,
            eventType = eventType,
            recordedAt = recordedAt,
            data = binPayload
          )
          assert(storedDefault.streamType == Maybe.empty)
          assert(storedDefault.schemaVersion == SchemaVersion.first)
          assert(storedDefault.metadata == EventMetadata.empty)

          val stored = StoredEvent(
            eventId = eventId,
            streamId = streamId,
            streamType = Maybe.Present(streamType),
            streamVersion = streamVersion,
            globalPosition = globalPosition,
            eventType = eventType,
            schemaVersion = schemaVersion,
            recordedAt = recordedAt,
            metadata = metadata,
            data = binPayload
          )
          assert(stored.eventId == eventId)
          assert(stored.streamId == streamId)
          assert(stored.streamType == Maybe.Present(streamType))
          assert(stored.streamVersion == streamVersion)
          assert(stored.globalPosition == globalPosition)
          assert(stored.eventType == eventType)
          assert(stored.schemaVersion == schemaVersion)
          assert(stored.recordedAt == recordedAt)
          assert(stored.metadata == metadata)
          assert(stored.data == binPayload)

          val mapped = stored.map(_ => "decoded-event")
          assert(mapped.eventId == eventId)
          assert(mapped.streamId == streamId)
          assert(mapped.streamType == Maybe.Present(streamType))
          assert(mapped.streamVersion == streamVersion)
          assert(mapped.globalPosition == globalPosition)
          assert(mapped.eventType == eventType)
          assert(mapped.schemaVersion == schemaVersion)
          assert(mapped.recordedAt == recordedAt)
          assert(mapped.metadata == metadata)
          assert(mapped.data == "decoded-event")
          true

      assert(result == Result.Success(true))
    }

    "round-trips Payload.Json through kyo.Json and keeps exact integer and big number precision" in {
      val n1 = Structure.Value.Integer(9007199254740992L)
      val n2 = Structure.Value.Integer(9007199254740993L)
      assert(n1 != n2)
      assert(Payload.Json(n1) != Payload.Json(n2))

      val big1 = Structure.Value.BigNum(BigDecimal("123456789012345678901234567890"))
      val big2 = Structure.Value.BigNum(BigDecimal("123456789012345678901234567891"))
      assert(big1 != big2)
      assert(Payload.Json(big1) != Payload.Json(big2))

      val tree = Structure.Value.Record(
        Chunk(
          "owner" -> Structure.Value.Str("Ada"),
          "balance" -> n2,
          "ledgerTotal" -> big1,
          "active" -> Structure.Value.Bool(true),
          "note" -> Structure.Value.Null,
          "tags" -> Structure.Value.Sequence(
            Chunk(Structure.Value.Str("vip"), Structure.Value.Decimal(1.5))
          )
        )
      )
      val payload: Payload = Payload.Json(tree)
      payload match
        case Payload.Json(value) =>
          val encoded = Json.encode(value)
          val decoded = Json.decode[Structure.Value](encoded)
          assert(decoded.map(Payload.Json(_)) == Result.Success(payload))
        case Payload.Binary(_, _) =>
          assert(false)
    }

    "supports covariance on StoredEvent[+E]" in {
      enum SampleEvent:
        case Opened(owner: String)

      val result =
        for
          eventId <- EventId.parse("evt-cov")
          streamId <- StreamId.parse("account-cov")
          eventType <- EventType.parse("account.opened.v1")
        yield
          val specific: StoredEvent[SampleEvent.Opened] = StoredEvent(
            eventId = eventId,
            streamId = streamId,
            streamVersion = StreamVersion.first,
            globalPosition = GlobalPosition.first,
            eventType = eventType,
            recordedAt = Timestamp.zero,
            data = SampleEvent.Opened("Ada")
          )
          val widened: StoredEvent[SampleEvent] = specific
          widened.data == SampleEvent.Opened("Ada")

      assert(result == Result.Success(true))
    }
  }
end EventsTest
