package moonrockz.eventing

import kyo.Chunk
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*

class CodecUpcasterLaws extends PropertyTest[Any]:
  private enum LawCurrency:
    case Usd, Eur, Gbp

  private enum LawEvent:
    case Opened(owner: String)
    case Deposited(amountMinor: Int, currency: LawCurrency)
    case Closed

  private final case class LawBinaryFrame(tag: Byte, content: Chunk[Byte])

  private enum LawEvolutionInput:
    case V1Deposit(amount: Int)
    case V2Deposit(amount: Int, currency: LawCurrency)
    case V3Deposit(amountMinor: Int, currency: LawCurrency)
    case V4Deposit(amountMinor: Int, currency: LawCurrency, source: String)
    case UnmatchedEvent(label: String)

  private val edgeChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('-', '_', '.', ':', '+',
      '@')).toIndexedSeq

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val genNonEmptyAscii: Gen[String] =
    genIntRange(1, 24).flatMap(len => Gen.listOfN(len, Gen.oneOf(edgeChars*)).map(_.mkString))

  private val genCurrency: Gen[LawCurrency] =
    Gen.oneOf(LawCurrency.Usd, LawCurrency.Eur, LawCurrency.Gbp)

  private val genLawEvent: Gen[LawEvent] =
    Gen.frequency(
      1 -> genNonEmptyAscii.map(LawEvent.Opened(_)),
      1 -> Gen.zip(genIntRange(1, 50_000), genCurrency).map { case (amt, cur) =>
        LawEvent.Deposited(amt, cur)
      },
      1 -> Gen.const(LawEvent.Closed)
    )

  private val genBinaryFrame: Gen[LawBinaryFrame] =
    for
      tag <- Gen.byteGen
      len <- genIntRange(0, 48)
      bytes <- Gen.listOfN(len, Gen.byteGen)
    yield LawBinaryFrame(tag, bytes)

  private val genEvolutionInput: Gen[LawEvolutionInput] =
    for
      amount <- genIntRange(1, 10_000)
      currency <- genCurrency
      source <- genNonEmptyAscii
      kind <- genIntRange(0, 4)
    yield kind match
      case 0 => LawEvolutionInput.V1Deposit(amount)
      case 1 => LawEvolutionInput.V2Deposit(amount, currency)
      case 2 => LawEvolutionInput.V3Deposit(amount * 100, currency)
      case 3 => LawEvolutionInput.V4Deposit(amount * 100, currency, source)
      case _ => LawEvolutionInput.UnmatchedEvent(source)

  private def currencyCode(currency: LawCurrency): String = currency match
    case LawCurrency.Usd => "USD"
    case LawCurrency.Eur => "EUR"
    case LawCurrency.Gbp => "GBP"

  private def parseCurrency(
      eventType: EventType,
      raw: String
  ): Result[CodecError, LawCurrency] = raw match
    case "USD" => Result.succeed(LawCurrency.Usd)
    case "EUR" => Result.succeed(LawCurrency.Eur)
    case "GBP" => Result.succeed(LawCurrency.Gbp)
    case _     => Result.fail(CodecError.MalformedPayload(eventType, "unknown currency"))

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

  private def requireInt(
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
      Result.fail(CodecError.MalformedPayload(eventType, s"missing or invalid integer field $key"))

  private def requireStr(
      eventType: EventType,
      fields: Chunk[(String, Structure.Value)],
      key: String
  ): Result[CodecError, String] = findField(fields, key) match
    case Some(Structure.Value.Str(value)) => Result.succeed(value)
    case _                                =>
      Result.fail(CodecError.MalformedPayload(eventType, s"missing or invalid string field $key"))

  private def makeJsonCodec: Result[IdentifierError | NonPositiveError, EventCodec[LawEvent]] =
    for
      openedT <- EventType.parse("account.opened.v1")
      depositedV3T <- EventType.parse("account.deposited.v3")
      closedT <- EventType.parse("account.closed.v1")
      v3 <- SchemaVersion.parse(3)
    yield EventCodec.instance(
      encode = {
        case LawEvent.Opened(owner) =>
          Result.succeed(
            EncodedEvent(
              eventType = openedT,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("owner" -> Structure.Value.Str(owner)))
              )
            )
          )
        case LawEvent.Deposited(amountMinor, currency) =>
          Result.succeed(
            EncodedEvent(
              eventType = depositedV3T,
              schemaVersion = v3,
              payload = Payload.Json(
                Structure.Value.Record(
                  Chunk(
                    "amount_minor" -> Structure.Value.Integer(amountMinor.toLong),
                    "currency" -> Structure.Value.Str(currencyCode(currency))
                  )
                )
              )
            )
          )
        case LawEvent.Closed =>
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
            owner <- requireStr(eventType, fields, "owner")
          yield LawEvent.Opened(owner)
        else if eventType == depositedV3T then
          for
            fields <- requireRecord(eventType, payload)
            amountMinor <- requireInt(eventType, fields, "amount_minor")
            rawCur <- requireStr(eventType, fields, "currency")
            currency <- parseCurrency(eventType, rawCur)
          yield LawEvent.Deposited(amountMinor, currency)
        else if eventType == closedT then
          for _ <- requireRecord(eventType, payload)
          yield LawEvent.Closed
        else Result.fail(CodecError.UnknownEventType(eventType))
    )

  private def makeBinaryCodec: Result[IdentifierError, EventCodec[LawBinaryFrame]] =
    for
      frameT <- EventType.parse("frame.recorded.v1")
      ct <- ContentType.parse("application/vnd.eventing.frame")
    yield EventCodec.instance(
      encode = frame =>
        Result.succeed(
          EncodedEvent(
            eventType = frameT,
            payload = Payload.Binary(Chunk(frame.tag).concat(frame.content), ct)
          )
        ),
      decode = (eventType, payload) =>
        if eventType != frameT then Result.fail(CodecError.UnknownEventType(eventType))
        else
          payload match
            case Payload.Binary(bytes, actualCt) =>
              if actualCt != ct then
                Result.fail(CodecError.MalformedPayload(eventType, "unexpected content type"))
              else
                bytes.headOption match
                  case None =>
                    Result.fail(CodecError.MalformedPayload(eventType, "empty binary frame"))
                  case Some(tag) =>
                    Result.succeed(LawBinaryFrame(tag, bytes.drop(1)))
            case Payload.Json(_) =>
              Result.fail(CodecError.PayloadMismatch(eventType, PayloadKind.Binary, payload.kind))
    )

  private def makeUpcasterChain: Result[IdentifierError, (Upcaster, Upcaster, Upcaster)] =
    for
      v1 <- EventType.parse("account.deposited.v1")
      v2 <- EventType.parse("account.deposited.v2")
      v3 <- EventType.parse("account.deposited.v3")
      v4 <- EventType.parse("account.deposited.v4")
    yield
      val u1 = Upcaster.forEventType(
        v1,
        payload =>
          for
            fields <- requireRecord(v1, payload)
            amount <- requireInt(v1, fields, "amount")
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
      val u2 = Upcaster.forEventType(
        v2,
        payload =>
          for
            fields <- requireRecord(v2, payload)
            amount <- requireInt(v2, fields, "amount")
            currency <- requireStr(v2, fields, "currency")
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
      val u3 = Upcaster.forEventType(
        v3,
        payload =>
          for
            fields <- requireRecord(v3, payload)
            amountMinor <- requireInt(v3, fields, "amount_minor")
            currency <- requireStr(v3, fields, "currency")
          yield (
            v4,
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount_minor" -> Structure.Value.Integer(amountMinor.toLong),
                  "currency" -> Structure.Value.Str(currency),
                  "source" -> Structure.Value.Str("legacy")
                )
              )
            )
          )
      )
      (u1, u2, u3)

  private def evolutionToWire(
      input: LawEvolutionInput
  ): Result[IdentifierError, (EventType, Payload)] = input match
    case LawEvolutionInput.V1Deposit(amount) =>
      EventType
        .parse("account.deposited.v1")
        .map(et =>
          (
            et,
            Payload.Json(
              Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amount.toLong)))
            )
          )
        )
    case LawEvolutionInput.V2Deposit(amount, currency) =>
      EventType
        .parse("account.deposited.v2")
        .map(et =>
          (
            et,
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount" -> Structure.Value.Integer(amount.toLong),
                  "currency" -> Structure.Value.Str(currencyCode(currency))
                )
              )
            )
          )
        )
    case LawEvolutionInput.V3Deposit(amountMinor, currency) =>
      EventType
        .parse("account.deposited.v3")
        .map(et =>
          (
            et,
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount_minor" -> Structure.Value.Integer(amountMinor.toLong),
                  "currency" -> Structure.Value.Str(currencyCode(currency))
                )
              )
            )
          )
        )
    case LawEvolutionInput.V4Deposit(amountMinor, currency, source) =>
      EventType
        .parse("account.deposited.v4")
        .map(et =>
          (
            et,
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount_minor" -> Structure.Value.Integer(amountMinor.toLong),
                  "currency" -> Structure.Value.Str(currencyCode(currency)),
                  "source" -> Structure.Value.Str(source)
                )
              )
            )
          )
        )
    case LawEvolutionInput.UnmatchedEvent(label) =>
      EventType
        .parse("account.audit.v1")
        .map(et =>
          (et, Payload.Json(Structure.Value.Record(Chunk("label" -> Structure.Value.Str(label)))))
        )

  "CodecUpcasterLaws" - {
    "JSON EventCodec round-trips domain events with explicit wire EventType names" - {
      forAll(genLawEvent) { event =>
        val check =
          for
            codec <- makeJsonCodec
            openedT <- EventType.parse("account.opened.v1")
            depositedV3T <- EventType.parse("account.deposited.v3")
            closedT <- EventType.parse("account.closed.v1")
          yield
            val expectedType = event match
              case LawEvent.Opened(_)       => openedT
              case LawEvent.Deposited(_, _) => depositedV3T
              case LawEvent.Closed          => closedT
            val roundTrip =
              for
                encoded <- codec.encode(event)
                decodedViaEncoded <- codec.decodeEncoded(encoded)
                decodedViaPair <- codec.decode(encoded.eventType, encoded.payload)
              yield encoded.eventType == expectedType &&
                encoded.payload.kind == PayloadKind.Json &&
                decodedViaEncoded == event &&
                decodedViaPair == event
            roundTrip == Result.Success(true)
        assert(check == Result.Success(true))
      }
    }

    "binary EventCodec round-trips arbitrary byte frames" - {
      forAll(genBinaryFrame) { frame =>
        val check =
          for
            codec <- makeBinaryCodec
            frameT <- EventType.parse("frame.recorded.v1")
          yield
            val roundTrip =
              for
                encoded <- codec.encode(frame)
                decoded <- codec.decodeEncoded(encoded)
              yield encoded.eventType == frameT &&
                encoded.payload.kind == PayloadKind.Binary &&
                decoded == frame
            roundTrip == Result.Success(true)
        assert(check == Result.Success(true))
      }
    }

    "unknown EventType and PayloadKind mismatch always give a typed CodecError" - {
      forAll(genNonEmptyAscii, genBinaryFrame) { (suffix, frame) =>
        val check =
          for
            jsonCodec <- makeJsonCodec
            binCodec <- makeBinaryCodec
            unknownType <- EventType.parse(s"unregistered.$suffix")
            openedT <- EventType.parse("account.opened.v1")
            frameT <- EventType.parse("frame.recorded.v1")
            binCt <- ContentType.parse("application/octet-stream")
          yield jsonCodec.decode(
            unknownType,
            Payload.Json(Structure.Value.Record(Chunk.empty))
          ) == Result.Failure(
            CodecError.UnknownEventType(unknownType)
          ) &&
            jsonCodec.decode(openedT, Payload.Binary(frame.content, binCt)) == Result.Failure(
              CodecError.PayloadMismatch(openedT, PayloadKind.Json, PayloadKind.Binary)
            ) &&
            binCodec.decode(frameT, Payload.Json(Structure.Value.Record(Chunk.empty))) ==
            Result.Failure(
              CodecError.PayloadMismatch(frameT, PayloadKind.Binary, PayloadKind.Json)
            )
        assert(check == Result.Success(true))
      }
    }

    "Upcaster.identity and an empty pipeline are left and right identities" - {
      forAll(genEvolutionInput) { input =>
        val check =
          for
            (u1, u2, _) <- makeUpcasterChain
            (et, payload) <- evolutionToWire(input)
          yield
            val combined = Upcaster.pipeline(Chunk(u1, u2))
            val id = Upcaster.identity
            val empty = Upcaster.pipeline(Chunk.empty)
            val direct = combined(et, payload)
            id(et, payload) == Result.Success((et, payload)) &&
            empty(et, payload) == Result.Success((et, payload)) &&
            Upcaster.pipeline(Chunk(id, combined))(et, payload) == direct &&
            Upcaster.pipeline(Chunk(combined, id))(et, payload) == direct &&
            id.andThen(combined)(et, payload) == direct &&
            combined.andThen(id)(et, payload) == direct
        assert(check == Result.Success(true))
      }
    }

    "Upcaster pipeline and andThen composition are associative" - {
      forAll(genEvolutionInput) { input =>
        val check =
          for
            (u1, u2, u3) <- makeUpcasterChain
            (et, payload) <- evolutionToWire(input)
          yield
            val flat = Upcaster.pipeline(Chunk(u1, u2, u3))
            val leftGrouped = Upcaster.pipeline(Chunk(Upcaster.pipeline(Chunk(u1, u2)), u3))
            val rightGrouped = Upcaster.pipeline(Chunk(u1, Upcaster.pipeline(Chunk(u2, u3))))
            val leftThen = u1.andThen(u2).andThen(u3)
            val rightThen = u1.andThen(u2.andThen(u3))
            val expected = flat(et, payload)
            leftGrouped(et, payload) == expected &&
            rightGrouped(et, payload) == expected &&
            leftThen(et, payload) == expected &&
            rightThen(et, payload) == expected
        assert(check == Result.Success(true))
      }
    }

    "A failed step stops the pipeline" - {
      forAll(genEvolutionInput) { input =>
        val check =
          for
            (et, payload) <- evolutionToWire(input)
            sentinel <- EventType.parse("sentinel.step.v1")
          yield
            val expectedError = CodecError.UpcastFailed(et, "stop here")
            val failing = Upcaster((_, _) => Result.fail(expectedError))
            val later = Upcaster { (_, _) =>
              assert(false)
              Result.fail(CodecError.UpcastFailed(sentinel, "must not run"))
            }
            Upcaster.pipeline(Chunk(Upcaster.identity, failing, later))(et, payload) ==
              Result.Failure(
                expectedError
              ) &&
              failing.andThen(later)(et, payload) == Result.Failure(expectedError)
        assert(check == Result.Success(true))
      }
    }

    "withUpcaster keeps encode, respects pipeline composition, and decodes current and historical events" - {
      forAll(genLawEvent, genEvolutionInput) { (event, evolutionInput) =>
        val check =
          for
            baseCodec <- makeJsonCodec
            (u1, u2, _) <- makeUpcasterChain
            eventId <- EventId.parse("evt-law")
            streamId <- StreamId.parse("account-law")
            (wireType, wirePayload) <- evolutionToWire(evolutionInput)
          yield
            val withId = baseCodec.withUpcaster(Upcaster.identity)
            val withPipe = baseCodec.withUpcaster(Upcaster.pipeline(Chunk(u1, u2)))
            val withNested = baseCodec.withUpcaster(u2).withUpcaster(u1)
            val baseEncoded = baseCodec.encode(event)

            val encodeUnchanged =
              withId.encode(event) == baseEncoded &&
                withPipe.encode(event) == baseEncoded &&
                withNested.encode(event) == baseEncoded

            val currentRoundTrip =
              baseEncoded.flatMap(withId.decodeEncoded) == Result.Success(event) &&
                baseEncoded.flatMap(withPipe.decodeEncoded) == Result.Success(event) &&
                baseEncoded.flatMap(withNested.decodeEncoded) == Result.Success(event)

            val historicalCheck = evolutionInput match
              case LawEvolutionInput.V1Deposit(amount) =>
                val stored = StoredEvent(
                  eventId = eventId,
                  streamId = streamId,
                  streamVersion = StreamVersion.first,
                  globalPosition = GlobalPosition.first,
                  eventType = wireType,
                  schemaVersion = SchemaVersion.first,
                  recordedAt = Timestamp.zero,
                  data = wirePayload
                )
                val decodedPipe = withPipe.decodeStored(stored)
                val decodedNested = withNested.decodeStored(stored)
                decodedPipe == decodedNested &&
                decodedPipe.map(_.data) == Result.Success(
                  LawEvent.Deposited(amount * 100, LawCurrency.Usd)
                ) &&
                decodedPipe.map(_.eventType) == Result.Success(wireType) &&
                decodedPipe.map(_.schemaVersion) == Result.Success(SchemaVersion.first)
              case LawEvolutionInput.V2Deposit(amount, currency) =>
                withPipe.decode(wireType, wirePayload) == Result.Success(
                  LawEvent.Deposited(amount * 100, currency)
                ) &&
                withPipe.decode(wireType, wirePayload) == withNested.decode(wireType, wirePayload)
              case LawEvolutionInput.V3Deposit(amountMinor, currency) =>
                withPipe.decode(wireType, wirePayload) == Result.Success(
                  LawEvent.Deposited(amountMinor, currency)
                ) &&
                withPipe.decode(wireType, wirePayload) == withNested.decode(wireType, wirePayload)
              case LawEvolutionInput.V4Deposit(_, _, _) | LawEvolutionInput.UnmatchedEvent(_) =>
                true

            encodeUnchanged && currentRoundTrip && historicalCheck
        assert(check == Result.Success(true))
      }
    }
  }
end CodecUpcasterLaws
