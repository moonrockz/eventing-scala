package moonrockz.eventing.memory

import kyo.Chunk
import kyo.Result
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

/** Completes the deferred Wave A store-backed acceptance scenario (`CODEC-4`) from
  * `tests/core-acceptance/features/event_codec_upcasting.feature`: "Historical v1 event decodes as
  * current domain event without mutating the store".
  */
class EventCodecUpcastingStoreAcceptance extends Test[Any]:
  private enum BankEvent:
    case Deposited(amount: Int, currency: String)

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val depositedV1Type = mustEventType("account.deposited.v1")
  private val depositedV2Type = mustEventType("account.deposited.v2")
  private val schemaV2 =
    SchemaVersion.first.next
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val bankCodec: EventCodec[BankEvent] = EventCodec.instance(
    encode = { case BankEvent.Deposited(amount, currency) =>
      Result.succeed(
        EncodedEvent(
          eventType = depositedV2Type,
          schemaVersion = schemaV2,
          payload = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "amount" -> Structure.Value.Integer(amount.toLong),
                "currency" -> Structure.Value.Str(currency)
              )
            )
          )
        )
      )
    },
    decode = (eventType, payload) =>
      (eventType, payload) match
        case (t, Payload.Json(Structure.Value.Record(fields))) if t == depositedV2Type =>
          val amt = fields.collectFirst { case ("amount", Structure.Value.Integer(v)) => v.toInt }
          val cur = fields.collectFirst { case ("currency", Structure.Value.Str(c)) => c }
          (amt, cur) match
            case (Some(a), Some(c)) => Result.succeed(BankEvent.Deposited(a, c))
            case _ => Result.fail(CodecError.MalformedPayload(t, "missing deposit fields"))
        case (t, _) => Result.fail(CodecError.UnknownEventType(t))
  )

  private val depositV1ToV2Upcaster: Upcaster =
    Upcaster.forEventType(
      depositedV1Type,
      {
        case Payload.Json(Structure.Value.Record(fields)) =>
          fields
            .collectFirst { case ("amount", Structure.Value.Integer(v)) =>
              (
                depositedV2Type,
                Payload.Json(
                  Structure.Value.Record(
                    Chunk(
                      "amount" -> Structure.Value.Integer(v),
                      "currency" -> Structure.Value.Str("USD")
                    )
                  )
                )
              )
            } match
            case Some(upcasted) => Result.succeed(upcasted)
            case None => Result.fail(CodecError.UpcastFailed(depositedV1Type, "missing amount"))
        case _ => Result.fail(CodecError.UpcastFailed(depositedV1Type, "expected JSON record"))
      }
    )

  "EventCodec serialization and read-time Upcaster schema evolution (store-backed CODEC-4)" - {
    "Historical v1 event decodes as current domain event without mutating the store" in {
      val sid = mustStreamId("account-42")
      val v1Payload = Payload.Json(
        Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L)))
      )
      val v1Deposit = ProposedEvent(
        eventId = mustEventId("codec4-v1"),
        eventType = depositedV1Type,
        payload = v1Payload
      )
      val upcastingCodec = bankCodec.withUpcaster(depositV1ToV2Upcaster)

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        _ <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(v1Deposit))
        stored <- store.readStreamSync(sid)
        decoded = stored.map(upcastingCodec.decodeStored)
        rawAfter <- store.readStreamSync(sid)
      yield
        assert(decoded.size == 1)
        assert(
          decoded.headOption.map(_.map(_.data)) == Some(
            Result.Success(BankEvent.Deposited(500, "USD"))
          )
        )
        assert(rawAfter.size == 1)
        assert(rawAfter.headOption.map(_.eventType) == Some(depositedV1Type))
        assert(rawAfter.headOption.map(_.schemaVersion) == Some(SchemaVersion.first))
        assert(rawAfter.headOption.map(_.data) == Some(v1Payload))
    }
  }
end EventCodecUpcastingStoreAcceptance
