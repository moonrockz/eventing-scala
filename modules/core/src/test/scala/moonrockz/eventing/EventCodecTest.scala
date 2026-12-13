package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*

class EventCodecTest extends Test[Any]:
  private enum BankCurrency:
    case Usd, Eur

  private enum BankEvent:
    case AccountOpened(owner: String)
    case MoneyDeposited(amount: Int, currency: BankCurrency)
    case AccountClosed

  private enum RenamedLedgerEvent:
    case LedgerOpened(holder: String)

  private final case class BinaryNote(tag: Byte, content: Chunk[Byte])

  private def currencyCode(currency: BankCurrency): String = currency match
    case BankCurrency.Usd => "USD"
    case BankCurrency.Eur => "EUR"

  private def parseCurrency(
      eventType: EventType,
      raw: String
  ): Result[CodecError, BankCurrency] = raw match
    case "USD" => Result.succeed(BankCurrency.Usd)
    case "EUR" => Result.succeed(BankCurrency.Eur)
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
      name: String
  ): Option[Structure.Value] =
    fields.collectFirst { case (k, v) if k == name => v }

  private def requireStringField(
      eventType: EventType,
      fields: Chunk[(String, Structure.Value)],
      name: String
  ): Result[CodecError, String] = findField(fields, name) match
    case Some(Structure.Value.Str(value)) => Result.succeed(value)
    case Some(_)                          =>
      Result.fail(CodecError.MalformedPayload(eventType, s"field $name must be a string"))
    case None =>
      Result.fail(CodecError.MalformedPayload(eventType, s"missing required field $name"))

  private def requirePositiveIntField(
      eventType: EventType,
      fields: Chunk[(String, Structure.Value)],
      name: String
  ): Result[CodecError, Int] = findField(fields, name) match
    case Some(Structure.Value.Integer(value)) =>
      if value <= 0L || value > Int.MaxValue.toLong then
        Result.fail(
          CodecError.MalformedPayload(eventType, s"field $name must be a positive integer")
        )
      else Result.succeed(value.toInt)
    case Some(_) =>
      Result.fail(CodecError.MalformedPayload(eventType, s"field $name must be a number"))
    case None =>
      Result.fail(CodecError.MalformedPayload(eventType, s"missing required field $name"))

  private def makeBankEventCodec
      : Result[IdentifierError | NonPositiveError, EventCodec[BankEvent]] =
    for
      openedType <- EventType.parse("account.opened.v1")
      depositedV2Type <- EventType.parse("account.deposited.v2")
      closedType <- EventType.parse("account.closed.v1")
      v2 <- SchemaVersion.parse(2)
    yield EventCodec.instance(
      encode = {
        case BankEvent.AccountOpened(owner) =>
          if owner.isEmpty then Result.fail(CodecError.EncodeFailed("owner must not be empty"))
          else
            Result.succeed(
              EncodedEvent(
                eventType = openedType,
                schemaVersion = SchemaVersion.first,
                payload = Payload.Json(
                  Structure.Value.Record(Chunk("owner" -> Structure.Value.Str(owner)))
                )
              )
            )
        case BankEvent.MoneyDeposited(amount, currency) =>
          if amount <= 0 then Result.fail(CodecError.EncodeFailed("amount must be positive"))
          else
            Result.succeed(
              EncodedEvent(
                eventType = depositedV2Type,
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
        case BankEvent.AccountClosed =>
          Result.succeed(
            EncodedEvent(
              eventType = closedType,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(Structure.Value.Record(Chunk.empty))
            )
          )
      },
      decode = (eventType, payload) =>
        if eventType == openedType then
          for
            fields <- requireRecord(eventType, payload)
            owner <- requireStringField(eventType, fields, "owner")
            validOwner <-
              if owner.isEmpty then
                Result.fail(CodecError.MalformedPayload(eventType, "owner must not be empty"))
              else Result.succeed(owner)
          yield BankEvent.AccountOpened(validOwner)
        else if eventType == depositedV2Type then
          for
            fields <- requireRecord(eventType, payload)
            amount <- requirePositiveIntField(eventType, fields, "amount")
            rawCurrency <- requireStringField(eventType, fields, "currency")
            currency <- parseCurrency(eventType, rawCurrency)
          yield BankEvent.MoneyDeposited(amount, currency)
        else if eventType == closedType then
          for _ <- requireRecord(eventType, payload)
          yield BankEvent.AccountClosed
        else Result.fail(CodecError.UnknownEventType(eventType))
    )

  private def makeBinaryNoteCodec: Result[IdentifierError, EventCodec[BinaryNote]] =
    for
      noteType <- EventType.parse("note.recorded.v1")
      contentType <- ContentType.parse("application/vnd.eventing.note")
    yield EventCodec.instance(
      encode = note =>
        val bytes = Chunk(note.tag).concat(note.content)
        Result.succeed(
          EncodedEvent(eventType = noteType, payload = Payload.Binary(bytes, contentType))
        )
      ,
      decode = (eventType, payload) =>
        if eventType != noteType then Result.fail(CodecError.UnknownEventType(eventType))
        else
          payload match
            case Payload.Binary(bytes, actualCt) =>
              if actualCt != contentType then
                Result.fail(CodecError.MalformedPayload(eventType, "unexpected content type"))
              else
                bytes.headOption match
                  case None =>
                    Result.fail(
                      CodecError.MalformedPayload(
                        eventType,
                        "binary note requires at least 1 header byte"
                      )
                    )
                  case Some(tag) =>
                    Result.succeed(BinaryNote(tag, bytes.drop(1)))
            case Payload.Json(_) =>
              Result.fail(CodecError.PayloadMismatch(eventType, PayloadKind.Binary, payload.kind))
    )

  "EventCodec and EncodedEvent" - {
    "Payload.kind and EncodedEvent preserve wire values and convert to ProposedEvent" in {
      val result =
        for
          ct <- ContentType.parse("application/octet-stream")
          eventType <- EventType.parse("account.opened.v1")
          v3 <- SchemaVersion.parse(3)
          eventId <- EventId.parse("evt-10")
          corr <- CorrelationId.parse("corr-10")
        yield
          val jsonPayload =
            Payload.Json(Structure.Value.Record(Chunk("ok" -> Structure.Value.Bool(true))))
          val binPayload = Payload.Binary(Chunk[Byte](1), ct)
          assert(jsonPayload.kind == PayloadKind.Json)
          assert(binPayload.kind == PayloadKind.Binary)

          val defaultEncoded = EncodedEvent(eventType = eventType, payload = jsonPayload)
          assert(defaultEncoded.eventType == eventType)
          assert(defaultEncoded.schemaVersion == SchemaVersion.first)
          assert(defaultEncoded.payload == jsonPayload)

          val adaPayload =
            Payload.Json(Structure.Value.Record(Chunk("owner" -> Structure.Value.Str("Ada"))))
          val encoded = EncodedEvent(
            eventType = eventType,
            schemaVersion = v3,
            payload = adaPayload
          )
          val metadata = EventMetadata(correlationId = Maybe.Present(corr))
          val proposedDefault = encoded.toProposedEvent(eventId)
          assert(proposedDefault.eventId == eventId)
          assert(proposedDefault.eventType == eventType)
          assert(proposedDefault.schemaVersion == v3)
          assert(proposedDefault.metadata == EventMetadata.empty)
          assert(proposedDefault.payload == adaPayload)

          val proposed = encoded.toProposedEvent(eventId, metadata)
          assert(proposed.metadata == metadata)
          assert(proposed.payload == adaPayload)
          true

      assert(result == Result.Success(true))
    }

    "EventCodec round-trips JSON and binary events with explicit wire names independent of type names" in {
      val result =
        for
          codec <- makeBankEventCodec
          binCodec <- makeBinaryNoteCodec
          openedType <- EventType.parse("account.opened.v1")
          depositedV2Type <- EventType.parse("account.deposited.v2")
          v2 <- SchemaVersion.parse(2)
          noteType <- EventType.parse("note.recorded.v1")
        yield
          val opened = BankEvent.AccountOpened("Ada")
          val deposited = BankEvent.MoneyDeposited(500, BankCurrency.Eur)
          val closed = BankEvent.AccountClosed

          val encodedOpened = codec.encode(opened)
          assert(encodedOpened.map(_.eventType) == Result.Success(openedType))
          assert(encodedOpened.map(_.schemaVersion) == Result.Success(SchemaVersion.first))
          assert(encodedOpened.flatMap(codec.decodeEncoded) == Result.Success(opened))

          val encodedDeposited = codec.encode(deposited)
          assert(encodedDeposited.map(_.eventType) == Result.Success(depositedV2Type))
          assert(encodedDeposited.map(_.schemaVersion) == Result.Success(v2))
          assert(
            encodedDeposited.flatMap(e => codec.decode(e.eventType, e.payload)) ==
              Result.Success(deposited)
          )

          assert(codec.encode(closed).flatMap(codec.decodeEncoded) == Result.Success(closed))

          given EventCodec[RenamedLedgerEvent] = EventCodec.instance(
            encode = { case RenamedLedgerEvent.LedgerOpened(holder) =>
              Result.succeed(
                EncodedEvent(
                  eventType = openedType,
                  payload = Payload.Json(
                    Structure.Value.Record(Chunk("owner" -> Structure.Value.Str(holder)))
                  )
                )
              )
            },
            decode = (eventType, payload) =>
              if eventType != openedType then Result.fail(CodecError.UnknownEventType(eventType))
              else
                for
                  fields <- requireRecord(eventType, payload)
                  holder <- requireStringField(eventType, fields, "owner")
                yield RenamedLedgerEvent.LedgerOpened(holder)
          )

          assert(
            encodedOpened.flatMap(EventCodec[RenamedLedgerEvent].decodeEncoded) == Result.Success(
              RenamedLedgerEvent.LedgerOpened("Ada")
            )
          )

          val note = BinaryNote(0x2a.toByte, Chunk[Byte](0x10, 0x20, 0x30))
          val encodedNote = binCodec.encode(note)
          assert(encodedNote.map(_.eventType) == Result.Success(noteType))
          assert(encodedNote.map(_.payload.kind) == Result.Success(PayloadKind.Binary))
          assert(encodedNote.flatMap(binCodec.decodeEncoded) == Result.Success(note))
          true

      assert(result == Result.Success(true))
    }

    "EventCodec reports typed CodecError values without throwing" in {
      val result =
        for
          codec <- makeBankEventCodec
          binCodec <- makeBinaryNoteCodec
          unknown <- EventType.parse("account.unknown.v1")
          openedType <- EventType.parse("account.opened.v1")
          depositedType <- EventType.parse("account.deposited.v2")
          noteType <- EventType.parse("note.recorded.v1")
          octetCt <- ContentType.parse("application/octet-stream")
          noteCt <- ContentType.parse("application/vnd.eventing.note")
        yield
          assert(
            codec.decode(unknown, Payload.Json(Structure.Value.Record(Chunk.empty))) ==
              Result.Failure(
                CodecError.UnknownEventType(unknown)
              )
          )
          assert(
            codec.decode(openedType, Payload.Binary(Chunk[Byte](1, 2), octetCt)) == Result.Failure(
              CodecError.PayloadMismatch(openedType, PayloadKind.Json, PayloadKind.Binary)
            )
          )

          val malformedPayloads = List(
            Payload.Json(Structure.Value.Str("not-an-object")),
            Payload.Json(Structure.Value.Record(Chunk("currency" -> Structure.Value.Str("USD")))),
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount" -> Structure.Value.Integer(-5L),
                  "currency" -> Structure.Value.Str("USD")
                )
              )
            ),
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount" -> Structure.Value.Integer(100L),
                  "currency" -> Structure.Value.Str("JPY")
                )
              )
            )
          )
          malformedPayloads.foreach { badPayload =>
            codec.decode(depositedType, badPayload) match
              case Result.Failure(CodecError.MalformedPayload(actualType, reason)) =>
                assert(actualType == depositedType)
                assert(reason.nonEmpty)
              case other =>
                fail(s"expected MalformedPayload, got $other")
          }

          codec.encode(BankEvent.AccountOpened("")) match
            case Result.Failure(CodecError.EncodeFailed(reason)) => assert(reason.nonEmpty)
            case other => fail(s"expected EncodeFailed, got $other")

          assert(
            binCodec.decode(noteType, Payload.Json(Structure.Value.Record(Chunk.empty))) ==
              Result.Failure(
                CodecError.PayloadMismatch(noteType, PayloadKind.Binary, PayloadKind.Json)
              )
          )
          binCodec.decode(noteType, Payload.Binary(Chunk[Byte](1), octetCt)) match
            case Result.Failure(CodecError.MalformedPayload(actualType, reason)) =>
              assert(actualType == noteType)
              assert(reason.nonEmpty)
            case other => fail(s"expected MalformedPayload, got $other")

          binCodec.decode(noteType, Payload.Binary(Chunk.empty, noteCt)) match
            case Result.Failure(CodecError.MalformedPayload(actualType, reason)) =>
              assert(actualType == noteType)
              assert(reason.nonEmpty)
            case other => fail(s"expected MalformedPayload, got $other")
          true

      assert(result == Result.Success(true))
    }
  }

  "Upcaster and withUpcaster" - {
    "Upcaster identity, forEventType, and ordered v1 -> v2 -> v3 pipeline" in {
      val result =
        for
          v1 <- EventType.parse("account.deposited.v1")
          v2 <- EventType.parse("account.deposited.v2")
          v3 <- EventType.parse("account.deposited.v3")
          other <- EventType.parse("account.closed.v1")
        yield
          val v1Payload =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L))))
          val closedPayload = Payload.Json(Structure.Value.Record(Chunk.empty))

          assert(Upcaster.identity(v1, v1Payload) == Result.Success((v1, v1Payload)))
          assert(Upcaster.pipeline(Chunk.empty)(v1, v1Payload) == Result.Success((v1, v1Payload)))

          val uV1ToV2 = Upcaster.forEventType(
            v1,
            payload =>
              for
                fields <- requireRecord(v1, payload)
                amount <- requirePositiveIntField(v1, fields, "amount")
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

          val uV2ToV3 = Upcaster.forEventType(
            v2,
            payload =>
              for
                fields <- requireRecord(v2, payload)
                amount <- requirePositiveIntField(v2, fields, "amount")
                currency <- requireStringField(v2, fields, "currency")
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

          assert(uV1ToV2(other, closedPayload) == Result.Success((other, closedPayload)))

          val pipeline = Upcaster.pipeline(Chunk(uV1ToV2, uV2ToV3))
          val expectedV3Payload = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "amount_minor" -> Structure.Value.Integer(50_000L),
                "currency" -> Structure.Value.Str("USD")
              )
            )
          )
          assert(pipeline(v1, v1Payload) == Result.Success((v3, expectedV3Payload)))
          assert(
            pipeline(
              v2,
              Payload.Json(
                Structure.Value.Record(
                  Chunk(
                    "amount" -> Structure.Value.Integer(25L),
                    "currency" -> Structure.Value.Str("EUR")
                  )
                )
              )
            ) == Result.Success(
              (
                v3,
                Payload.Json(
                  Structure.Value.Record(
                    Chunk(
                      "amount_minor" -> Structure.Value.Integer(2_500L),
                      "currency" -> Structure.Value.Str("EUR")
                    )
                  )
                )
              )
            )
          )
          assert(pipeline(v3, expectedV3Payload) == Result.Success((v3, expectedV3Payload)))
          assert(pipeline(other, closedPayload) == Result.Success((other, closedPayload)))
          assert(uV1ToV2.andThen(uV2ToV3)(v1, v1Payload) == Result.Success((v3, expectedV3Payload)))

          val reversed = Upcaster.pipeline(Chunk(uV2ToV3, uV1ToV2))
          assert(
            reversed(v1, v1Payload) == Result.Success(
              (
                v2,
                Payload.Json(
                  Structure.Value.Record(
                    Chunk(
                      "amount" -> Structure.Value.Integer(500L),
                      "currency" -> Structure.Value.Str("USD")
                    )
                  )
                )
              )
            )
          )
          true

      assert(result == Result.Success(true))
    }

    "Upcaster pipeline stops immediately and propagates CodecError from failing step" in {
      val result =
        for
          v1 <- EventType.parse("account.deposited.v1")
          v2 <- EventType.parse("account.deposited.v2")
          v3 <- EventType.parse("account.deposited.v3")
        yield
          val step1 = Upcaster.forEventType(v1, payload => Result.succeed((v2, payload)))
          val step2 =
            Upcaster.forEventType(
              v2,
              _ => Result.fail(CodecError.UpcastFailed(v2, "corrupt v2 field"))
            )
          val step3 = Upcaster { (_, _) =>
            assert(false)
            Result.fail(CodecError.UpcastFailed(v3, "step 3 should not run"))
          }
          val pipeline = Upcaster.pipeline(Chunk(step1, step2, step3))
          val input =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(10L))))
          assert(
            pipeline(v1, input) == Result.Failure(CodecError.UpcastFailed(v2, "corrupt v2 field"))
          )
          true

      assert(result == Result.Success(true))
    }

    "Upcaster runs a 50,000-step pipeline without stack overflow" in {
      val result =
        for eventType <- EventType.parse("counter.step.v1")
        yield
          val incStep = Upcaster { (et, payload) =>
            payload match
              case Payload.Json(Structure.Value.Integer(n)) =>
                Result.succeed((et, Payload.Json(Structure.Value.Integer(n + 1L))))
              case _ =>
                Result.fail(CodecError.UpcastFailed(et, "expected integer"))
          }
          val pipeline = Upcaster.pipeline(Chunk.fill(50_000)(incStep))
          val start = Payload.Json(Structure.Value.Integer(0L))
          val expected = Payload.Json(Structure.Value.Integer(50_000L))
          assert(pipeline(eventType, start) == Result.Success((eventType, expected)))
          true

      assert(result == Result.Success(true))
    }

    "EventCodec.withUpcaster upgrades reads, keeps encode unchanged, and preserves stored coordinates" in {
      val result =
        for
          baseCodec <- makeBankEventCodec
          v1 <- EventType.parse("account.deposited.v1")
          v2 <- EventType.parse("account.deposited.v2")
          eventId <- EventId.parse("evt-v1")
          streamId <- StreamId.parse("account-42")
          streamType <- StreamType.parse("account")
          recordedAt <- Timestamp.parse(1_000L)
          corr <- CorrelationId.parse("corr-42")
        yield
          val uV1ToV2 = Upcaster.forEventType(
            v1,
            payload =>
              for
                fields <- requireRecord(v1, payload)
                amount <- requirePositiveIntField(v1, fields, "amount")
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

          val codec = baseCodec.withUpcaster(uV1ToV2)
          val eurDeposit = BankEvent.MoneyDeposited(75, BankCurrency.Eur)
          assert(codec.encode(eurDeposit) == baseCodec.encode(eurDeposit))

          val rawPayload =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L))))
          assert(
            codec.decode(v1, rawPayload) ==
              Result.Success(BankEvent.MoneyDeposited(500, BankCurrency.Usd))
          )

          val stored = StoredEvent(
            eventId = eventId,
            streamId = streamId,
            streamType = Maybe.Present(streamType),
            streamVersion = StreamVersion.first,
            globalPosition = GlobalPosition.first,
            eventType = v1,
            schemaVersion = SchemaVersion.first,
            recordedAt = recordedAt,
            metadata = EventMetadata(correlationId = Maybe.Present(corr)),
            data = rawPayload
          )

          val decodedStored = codec.decodeStored(stored)
          assert(
            decodedStored.map(_.data) ==
              Result.Success(BankEvent.MoneyDeposited(500, BankCurrency.Usd))
          )
          assert(decodedStored.map(_.eventId) == Result.Success(stored.eventId))
          assert(decodedStored.map(_.streamId) == Result.Success(stored.streamId))
          assert(decodedStored.map(_.streamType) == Result.Success(stored.streamType))
          assert(decodedStored.map(_.streamVersion) == Result.Success(stored.streamVersion))
          assert(decodedStored.map(_.globalPosition) == Result.Success(stored.globalPosition))
          assert(decodedStored.map(_.eventType) == Result.Success(v1))
          assert(decodedStored.map(_.schemaVersion) == Result.Success(SchemaVersion.first))
          assert(decodedStored.map(_.recordedAt) == Result.Success(stored.recordedAt))
          assert(decodedStored.map(_.metadata) == Result.Success(stored.metadata))
          assert(stored.eventType == v1)
          assert(stored.data == rawPayload)

          val failingUpcaster =
            Upcaster.forEventType(
              v1,
              _ => Result.fail(CodecError.UpcastFailed(v1, "bad v1 payload"))
            )
          val guardedCodec = EventCodec
            .instance[BankEvent](
              encode = baseCodec.encode,
              decode = (_, _) =>
                assert(false)
                Result.fail(CodecError.UnknownEventType(v1))
            )
            .withUpcaster(failingUpcaster)
          assert(
            guardedCodec.decode(v1, rawPayload) == Result.Failure(
              CodecError.UpcastFailed(v1, "bad v1 payload")
            )
          )

          val unknownStored = stored.copy(data = Payload.Json(Structure.Value.Str("not-an-object")))
          codec.decodeStored(unknownStored) match
            case Result.Failure(CodecError.MalformedPayload(actualType, reason)) =>
              assert(actualType == v1)
              assert(reason.nonEmpty)
            case other =>
              fail(s"expected MalformedPayload from decodeStored, got $other")

          val unknownTypeStored =
            for unknownType <- EventType.parse("account.unknown.v9")
            yield codec.decodeStored(stored.copy(eventType = unknownType)) == Result.Failure(
              CodecError.UnknownEventType(unknownType)
            )
          assert(unknownTypeStored == Result.Success(true))
          true

      assert(result == Result.Success(true))
    }
  }
end EventCodecTest
