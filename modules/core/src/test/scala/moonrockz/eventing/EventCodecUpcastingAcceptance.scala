package moonrockz.eventing

import kyo.Chunk
import kyo.Result
import kyo.Structure
import kyo.test.*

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
  ): Result[CodecError, AccCurrency] = raw match
    case "USD" => Result.succeed(AccCurrency.Usd)
    case "EUR" => Result.succeed(AccCurrency.Eur)
    case _     => Result.fail(CodecError.MalformedPayload(eventType, "unsupported currency"))

  private def requireRecord(
      eventType: EventType,
      payload: Payload
  ): Result[CodecError, Chunk[(String, Structure.Value)]] = payload match
    case Payload.Json(Structure.Value.Record(fields)) => Result.succeed(fields)
    case Payload.Json(_)                              =>
      Result.fail(CodecError.MalformedPayload(eventType, "expected JSON object"))
    case Payload.Binary(_, _) =>
      Result.fail(CodecError.PayloadMismatch(eventType, PayloadKind.Json, payload.kind))

  private def findField(
      fields: Chunk[(String, Structure.Value)],
      key: String
  ): Option[Structure.Value] =
    fields.collectFirst { case (k, v) if k == key => v }

  private def requirePositiveInt(
      eventType: EventType,
      fields: Chunk[(String, Structure.Value)],
      key: String
  ): Result[CodecError, Int] = findField(fields, key) match
    case Some(Structure.Value.Integer(value)) =>
      if value <= 0L || value > Int.MaxValue.toLong then
        Result.fail(
          CodecError.MalformedPayload(eventType, s"field $key must be a positive integer")
        )
      else Result.succeed(value.toInt)
    case _ =>
      Result.fail(CodecError.MalformedPayload(eventType, s"missing or invalid field $key"))

  private def requireString(
      eventType: EventType,
      fields: Chunk[(String, Structure.Value)],
      key: String
  ): Result[CodecError, String] = findField(fields, key) match
    case Some(Structure.Value.Str(value)) => Result.succeed(value)
    case _                                =>
      Result.fail(CodecError.MalformedPayload(eventType, s"missing or invalid field $key"))

  private def makeBankCodec: Result[IdentifierError | NonPositiveError, EventCodec[AccBankEvent]] =
    for
      openedT <- EventType.parse("account.opened.v1")
      depositedV2T <- EventType.parse("account.deposited.v2")
      closedT <- EventType.parse("account.closed.v1")
      v2 <- SchemaVersion.parse(2)
    yield EventCodec.instance(
      encode = {
        case AccBankEvent.AccountOpened(owner) =>
          Result.succeed(
            EncodedEvent(
              eventType = openedT,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("owner" -> Structure.Value.Str(owner)))
              )
            )
          )
        case AccBankEvent.MoneyDeposited(amount, currency) =>
          Result.succeed(
            EncodedEvent(
              eventType = depositedV2T,
              schemaVersion = v2,
              payload = Payload.Json(
                Structure.Value.Record(
                  Chunk(
                    "amount" -> Structure.Value.Integer(amount.toLong),
                    "currency" -> Structure.Value.Str(currencyCode(currency))
                  )
                )
              )
            )
          )
        case AccBankEvent.AccountClosed =>
          Result.succeed(
            EncodedEvent(
              eventType = closedT,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(Structure.Value.Record(Chunk.empty))
            )
          )
      },
      decode = (eventType, payload) =>
        if eventType == openedT then
          for
            fields <- requireRecord(eventType, payload)
            owner <- requireString(eventType, fields, "owner")
          yield AccBankEvent.AccountOpened(owner)
        else if eventType == depositedV2T then
          for
            fields <- requireRecord(eventType, payload)
            amount <- requirePositiveInt(eventType, fields, "amount")
            rawCurrency <- requireString(eventType, fields, "currency")
            currency <- parseCurrency(eventType, rawCurrency)
          yield AccBankEvent.MoneyDeposited(amount, currency)
        else if eventType == closedT then
          for _ <- requireRecord(eventType, payload)
          yield AccBankEvent.AccountClosed
        else Result.fail(CodecError.UnknownEventType(eventType))
    )

  private def makeRenamedLedgerCodec: Result[IdentifierError, EventCodec[AccRenamedLedgerEvent]] =
    for openedT <- EventType.parse("account.opened.v1")
    yield EventCodec.instance(
      encode = { case AccRenamedLedgerEvent.LedgerOpened(holder) =>
        Result.succeed(
          EncodedEvent(
            eventType = openedT,
            payload = Payload.Json(
              Structure.Value.Record(Chunk("owner" -> Structure.Value.Str(holder)))
            )
          )
        )
      },
      decode = (eventType, payload) =>
        if eventType != openedT then Result.fail(CodecError.UnknownEventType(eventType))
        else
          for
            fields <- requireRecord(eventType, payload)
            holder <- requireString(eventType, fields, "owner")
          yield AccRenamedLedgerEvent.LedgerOpened(holder)
    )

  private def makeV1ToV2Upcaster: Result[IdentifierError, Upcaster] =
    for
      v1 <- EventType.parse("account.deposited.v1")
      v2 <- EventType.parse("account.deposited.v2")
    yield Upcaster.forEventType(
      v1,
      payload =>
        for
          fields <- requireRecord(v1, payload)
          amount <- requirePositiveInt(v1, fields, "amount")
        yield (
          v2,
          Payload.Json(
            Structure.Value.Record(
              Chunk(
                "amount" -> Structure.Value.Integer(amount.toLong),
                "currency" -> Structure.Value.Str("USD")
              )
            )
          )
        )
    )

  private def makeV2ToV3Upcaster: Result[IdentifierError, Upcaster] =
    for
      v2 <- EventType.parse("account.deposited.v2")
      v3 <- EventType.parse("account.deposited.v3")
    yield Upcaster.forEventType(
      v2,
      payload =>
        for
          fields <- requireRecord(v2, payload)
          amount <- requirePositiveInt(v2, fields, "amount")
          currency <- requireString(v2, fields, "currency")
        yield (
          v3,
          Payload.Json(
            Structure.Value.Record(
              Chunk(
                "amount_minor" -> Structure.Value.Integer(amount.toLong * 100L),
                "currency" -> Structure.Value.Str(currency)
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
          assert(roundTrip == Result.Success(event))
          true

      assert(result == Result.Success(true))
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
          assert(encoded.map(_.eventType) == Result.Success(expectedType))
          assert(
            encoded.flatMap(EventCodec[AccRenamedLedgerEvent].decodeEncoded) == Result.Success(
              AccRenamedLedgerEvent.LedgerOpened("Ada")
            )
          )
          true

      assert(result == Result.Success(true))
    }

    "Unknown event type fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          unknown <- EventType.parse("account.unknown.v9")
        yield
          assert(
            codec.decode(unknown, Payload.Json(Structure.Value.Record(Chunk.empty))) ==
              Result.Failure(
                CodecError.UnknownEventType(unknown)
              )
          )
          true

      assert(result == Result.Success(true))
    }

    "Incompatible payload variant fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          openedType <- EventType.parse("account.opened.v1")
          ct <- ContentType.parse("application/octet-stream")
        yield
          assert(
            codec.decode(openedType, Payload.Binary(Chunk[Byte](1, 2), ct)) == Result.Failure(
              CodecError.PayloadMismatch(openedType, PayloadKind.Json, PayloadKind.Binary)
            )
          )
          true

      assert(result == Result.Success(true))
    }

    "Malformed payload fails with typed error" in {
      val result =
        for
          codec <- makeBankCodec
          depositedType <- EventType.parse("account.deposited.v2")
        yield
          val badPayload =
            Payload.Json(Structure.Value.Record(Chunk("currency" -> Structure.Value.Str("USD"))))
          codec.decode(depositedType, badPayload) match
            case Result.Failure(CodecError.MalformedPayload(actualType, reason)) =>
              assert(actualType == depositedType)
              assert(reason.nonEmpty)
            case other =>
              fail(s"expected MalformedPayload, got $other")
          true

      assert(result == Result.Success(true))
    }

    "Unmatched event passes through unchanged" in {
      val result =
        for
          upcaster <- makeV1ToV2Upcaster
          closedType <- EventType.parse("account.closed.v1")
        yield
          val payload =
            Payload.Json(Structure.Value.Record(Chunk("closed" -> Structure.Value.Bool(true))))
          assert(upcaster(closedType, payload) == Result.Success((closedType, payload)))
          true

      assert(result == Result.Success(true))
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
          val input =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L))))
          val expected = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "amount_minor" -> Structure.Value.Integer(50_000L),
                "currency" -> Structure.Value.Str("USD")
              )
            )
          )
          assert(pipeline(v1, input) == Result.Success((v3, expected)))
          true

      assert(result == Result.Success(true))
    }

    "Empty upcaster pipeline acts as identity" in {
      val result =
        for v1 <- EventType.parse("account.deposited.v1")
        yield
          val pipeline = Upcaster.pipeline(Chunk.empty)
          val input =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(250L))))
          assert(pipeline(v1, input) == Result.Success((v1, input)))
          true

      assert(result == Result.Success(true))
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
          val v1Payload =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L))))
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
          assert(
            decoded.map(_.data) == Result.Success(AccBankEvent.MoneyDeposited(500, AccCurrency.Usd))
          )
          assert(decoded.map(_.eventType) == Result.Success(v1))
          assert(decoded.map(_.schemaVersion) == Result.Success(SchemaVersion.first))
          assert(storedV1.eventType == v1)
          assert(storedV1.data == v1Payload)
          true

      assert(result == Result.Success(true))
    }
  }
end EventCodecUpcastingAcceptance
