package moonrockz.eventing

import kyo.Chunk
import kyo.test.*
import scala.collection.immutable.ListMap

class EventCodecUpcastingAcceptance extends Test[Any]:
  private enum AccCurrency:
    case Usd, Eur

  private enum AccBankEvent:
    case AccountOpened(owner: String)
    case MoneyDeposited(amount: Int, currency: AccCurrency)
    case AccountClosed

  private enum AccRenamedLedgerEvent:
    case LedgerOpened(holder: String)

  private def currencyCode(currency: AccCurrency): String = currency match
    case AccCurrency.Usd => "USD"
    case AccCurrency.Eur => "EUR"

  private def parseCurrency(
      eventType: EventType,
      raw: String
  ): Either[CodecError, AccCurrency] = raw match
    case "USD" => Right(AccCurrency.Usd)
    case "EUR" => Right(AccCurrency.Eur)
    case _     => Left(CodecError.MalformedPayload(eventType, "unsupported currency"))

  private def requireObject(
      eventType: EventType,
      payload: Payload
  ): Either[CodecError, ListMap[String, JsonValue]] = payload match
    case Payload.Json(JsonValue.Obj(fields)) => Right(fields)
    case Payload.Json(_)                     =>
      Left(CodecError.MalformedPayload(eventType, "expected JSON object"))
    case Payload.Binary(_, _) =>
      Left(CodecError.PayloadMismatch(eventType, PayloadKind.Json, payload.kind))

  private def requirePositiveInt(
      eventType: EventType,
      fields: ListMap[String, JsonValue],
      key: String
  ): Either[CodecError, Int] = fields.get(key) match
    case Some(JsonValue.Number(num)) =>
      num.toLong.fold(
        Left(CodecError.MalformedPayload(eventType, s"field $key must be a positive integer"))
      ) { value =>
        if value <= 0L || value > Int.MaxValue.toLong then
          Left(CodecError.MalformedPayload(eventType, s"field $key must be a positive integer"))
        else Right(value.toInt)
      }
    case _ =>
      Left(CodecError.MalformedPayload(eventType, s"missing or invalid field $key"))

  private def requireString(
      eventType: EventType,
      fields: ListMap[String, JsonValue],
      key: String
  ): Either[CodecError, String] = fields.get(key) match
    case Some(JsonValue.Str(value)) => Right(value)
    case _                          =>
      Left(CodecError.MalformedPayload(eventType, s"missing or invalid field $key"))

  private def makeBankCodec: Either[IdentifierError | NonPositiveError, EventCodec[AccBankEvent]] =
    for
      openedT <- EventType.parse("account.opened.v1")
      depositedV2T <- EventType.parse("account.deposited.v2")
      closedT <- EventType.parse("account.closed.v1")
      v2 <- SchemaVersion.parse(2)
    yield EventCodec.instance(
      encode = {
        case AccBankEvent.AccountOpened(owner) =>
          Right(
            EncodedEvent(
              eventType = openedT,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(JsonValue.Obj(ListMap("owner" -> JsonValue.Str(owner))))
            )
          )
        case AccBankEvent.MoneyDeposited(amount, currency) =>
          Right(
            EncodedEvent(
              eventType = depositedV2T,
              schemaVersion = v2,
              payload = Payload.Json(
                JsonValue.Obj(
                  ListMap(
                    "amount" -> JsonValue.Number(JsonNumber.fromLong(amount.toLong)),
                    "currency" -> JsonValue.Str(currencyCode(currency))
                  )
                )
              )
            )
          )
        case AccBankEvent.AccountClosed =>
          Right(
            EncodedEvent(
              eventType = closedT,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(JsonValue.Obj(ListMap.empty))
            )
          )
      },
      decode = (eventType, payload) =>
        if eventType == openedT then
          for
            fields <- requireObject(eventType, payload)
            owner <- requireString(eventType, fields, "owner")
          yield AccBankEvent.AccountOpened(owner)
        else if eventType == depositedV2T then
          for
            fields <- requireObject(eventType, payload)
            amount <- requirePositiveInt(eventType, fields, "amount")
            rawCurrency <- requireString(eventType, fields, "currency")
            currency <- parseCurrency(eventType, rawCurrency)
          yield AccBankEvent.MoneyDeposited(amount, currency)
        else if eventType == closedT then
          for _ <- requireObject(eventType, payload)
          yield AccBankEvent.AccountClosed
        else Left(CodecError.UnknownEventType(eventType))
    )

  private def makeRenamedLedgerCodec: Either[IdentifierError, EventCodec[AccRenamedLedgerEvent]] =
    for openedT <- EventType.parse("account.opened.v1")
    yield EventCodec.instance(
      encode = { case AccRenamedLedgerEvent.LedgerOpened(holder) =>
        Right(
          EncodedEvent(
            eventType = openedT,
            payload = Payload.Json(JsonValue.Obj(ListMap("owner" -> JsonValue.Str(holder))))
          )
        )
      },
      decode = (eventType, payload) =>
        if eventType != openedT then Left(CodecError.UnknownEventType(eventType))
        else
          for
            fields <- requireObject(eventType, payload)
            holder <- requireString(eventType, fields, "owner")
          yield AccRenamedLedgerEvent.LedgerOpened(holder)
    )

  private def makeV1ToV2Upcaster: Either[IdentifierError, Upcaster] =
    for
      v1 <- EventType.parse("account.deposited.v1")
      v2 <- EventType.parse("account.deposited.v2")
    yield Upcaster.forEventType(
      v1,
      payload =>
        for
          fields <- requireObject(v1, payload)
          amount <- requirePositiveInt(v1, fields, "amount")
        yield (
          v2,
          Payload.Json(
            JsonValue.Obj(
              ListMap(
                "amount" -> JsonValue.Number(JsonNumber.fromLong(amount.toLong)),
                "currency" -> JsonValue.Str("USD")
              )
            )
          )
        )
    )

  private def makeV2ToV3Upcaster: Either[IdentifierError, Upcaster] =
    for
      v2 <- EventType.parse("account.deposited.v2")
      v3 <- EventType.parse("account.deposited.v3")
    yield Upcaster.forEventType(
      v2,
      payload =>
        for
          fields <- requireObject(v2, payload)
          amount <- requirePositiveInt(v2, fields, "amount")
          currency <- requireString(v2, fields, "currency")
        yield (
          v3,
          Payload.Json(
            JsonValue.Obj(
              ListMap(
                "amount_minor" -> JsonValue.Number(JsonNumber.fromLong(amount.toLong * 100L)),
                "currency" -> JsonValue.Str(currency)
              )
            )
          )
        )
    )

  "EventCodec serialization and read-time Upcaster schema evolution" - {
    "Encoded event round-trips through decode" in {
      val result =
        for codec <- makeBankCodec
        yield
          given EventCodec[AccBankEvent] = codec
          val event = AccBankEvent.MoneyDeposited(500, AccCurrency.Eur)
          val roundTrip =
            for
              encoded <- EventCodec[AccBankEvent].encode(event)
              decoded <- EventCodec[AccBankEvent].decode(encoded.eventType, encoded.payload)
            yield decoded
          assert(roundTrip == Right(event))
          true

      assert(result == Right(true))
    }

    "Renamed internal type retains wire compatibility" in {
      val result =
        for
          bankCodec <- makeBankCodec
          renamedCodec <- makeRenamedLedgerCodec
          expectedType <- EventType.parse("account.opened.v1")
        yield
          given EventCodec[AccBankEvent] = bankCodec
          given EventCodec[AccRenamedLedgerEvent] = renamedCodec
          val encoded = EventCodec[AccBankEvent].encode(AccBankEvent.AccountOpened("Ada"))
          assert(encoded.map(_.eventType) == Right(expectedType))
          assert(
            encoded.flatMap(EventCodec[AccRenamedLedgerEvent].decodeEncoded) == Right(
              AccRenamedLedgerEvent.LedgerOpened("Ada")
            )
          )
          true

      assert(result == Right(true))
    }

    "Unknown event type fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          unknown <- EventType.parse("account.unknown.v9")
        yield
          assert(
            codec.decode(unknown, Payload.Json(JsonValue.Obj(ListMap.empty))) == Left(
              CodecError.UnknownEventType(unknown)
            )
          )
          true

      assert(result == Right(true))
    }

    "Incompatible payload variant fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          openedType <- EventType.parse("account.opened.v1")
          ct <- ContentType.parse("application/octet-stream")
        yield
          assert(
            codec.decode(openedType, Payload.Binary(Chunk[Byte](1, 2), ct)) == Left(
              CodecError.PayloadMismatch(openedType, PayloadKind.Json, PayloadKind.Binary)
            )
          )
          true

      assert(result == Right(true))
    }

    "Malformed payload fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          depositedType <- EventType.parse("account.deposited.v2")
        yield
          val badPayload =
            Payload.Json(JsonValue.Obj(ListMap("currency" -> JsonValue.Str("USD"))))
          codec.decode(depositedType, badPayload) match
            case Left(CodecError.MalformedPayload(actualType, reason)) =>
              assert(actualType == depositedType)
              assert(reason.nonEmpty)
            case other =>
              fail(s"expected MalformedPayload, got $other")
          true

      assert(result == Right(true))
    }

    "Unmatched event passes through unchanged" in {
      val result =
        for
          upcaster <- makeV1ToV2Upcaster
          closedType <- EventType.parse("account.closed.v1")
        yield
          val payload = Payload.Json(JsonValue.Obj(ListMap("closed" -> JsonValue.Bool(true))))
          assert(upcaster(closedType, payload) == Right((closedType, payload)))
          true

      assert(result == Right(true))
    }

    "Multi-step schema evolution chains in order" in {
      val result =
        for
          u1 <- makeV1ToV2Upcaster
          u2 <- makeV2ToV3Upcaster
          v1 <- EventType.parse("account.deposited.v1")
          v3 <- EventType.parse("account.deposited.v3")
        yield
          val pipeline = Upcaster.pipeline(Chunk(u1, u2))
          val input = Payload.Json(
            JsonValue.Obj(ListMap("amount" -> JsonValue.Number(JsonNumber.fromLong(500L))))
          )
          val expected = Payload.Json(
            JsonValue.Obj(
              ListMap(
                "amount_minor" -> JsonValue.Number(JsonNumber.fromLong(50_000L)),
                "currency" -> JsonValue.Str("USD")
              )
            )
          )
          assert(pipeline(v1, input) == Right((v3, expected)))
          true

      assert(result == Right(true))
    }

    "Empty upcaster pipeline acts as identity" in {
      val result =
        for v1 <- EventType.parse("account.deposited.v1")
        yield
          val pipeline = Upcaster.pipeline(Chunk.empty)
          val input = Payload.Json(
            JsonValue.Obj(ListMap("amount" -> JsonValue.Number(JsonNumber.fromLong(250L))))
          )
          assert(pipeline(v1, input) == Right((v1, input)))
          true

      assert(result == Right(true))
    }

    "Historical v1 event decodes as current domain event" in {
      val result =
        for
          baseCodec <- makeBankCodec
          upcaster <- makeV1ToV2Upcaster
          eventId <- EventId.parse("evt-v1-1")
          streamId <- StreamId.parse("account-42")
          v1 <- EventType.parse("account.deposited.v1")
          recordedAt <- Timestamp.parse(1_000L)
        yield
          val codec = baseCodec.withUpcaster(upcaster)
          val v1Payload = Payload.Json(
            JsonValue.Obj(ListMap("amount" -> JsonValue.Number(JsonNumber.fromLong(500L))))
          )
          val storedV1 = StoredEvent(
            eventId = eventId,
            streamId = streamId,
            streamVersion = StreamVersion.first,
            globalPosition = GlobalPosition.first,
            eventType = v1,
            schemaVersion = SchemaVersion.first,
            recordedAt = recordedAt,
            data = v1Payload
          )

          val decoded = codec.decodeStored(storedV1)
          assert(decoded.map(_.data) == Right(AccBankEvent.MoneyDeposited(500, AccCurrency.Usd)))
          assert(decoded.map(_.eventType) == Right(v1))
          assert(decoded.map(_.schemaVersion) == Right(SchemaVersion.first))
          assert(storedV1.eventType == v1)
          assert(storedV1.data == v1Payload)
          true

      assert(result == Right(true))
    }
  }
end EventCodecUpcastingAcceptance
