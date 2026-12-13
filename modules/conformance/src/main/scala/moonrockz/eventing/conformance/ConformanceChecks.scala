package moonrockz.eventing.conformance

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Kyo
import kyo.Maybe
import kyo.Result
import kyo.Structure
import moonrockz.eventing.*
import moonrockz.eventing.testing.SequentialIdGenerator

/** Shared backend-agnostic `EventStore`, `CheckpointStore`, and `SnapshotStore` conformance suite
  * covering all seven contract areas from `moonrockz/eventing`.
  */
object ConformanceChecks:
  private enum BankCommand:
    case Open(amount: Int)
    case Deposit(amount: Int)
    case Withdraw(amount: Int)
    case Close

  private enum BankEvent:
    case Opened(amount: Int)
    case Deposited(amount: Int, currency: String)
    case Withdrawn(amount: Int)
    case Closed

  private enum BankState:
    case Empty
    case Open(balance: Int)
    case Closed(balance: Int)

  private enum BankRejection:
    case AlreadyOpen
    case NotOpen
    case InsufficientFunds(balance: Int, requested: Int)

  private final case class BalanceView(balance: Int, eventCount: Int)

  private final case class BankDomain(
      openedType: EventType,
      depositedV1Type: EventType,
      depositedV2Type: EventType,
      withdrawnType: EventType,
      closedType: EventType,
      schemaV2: SchemaVersion,
      eventCodec: EventCodec[BankEvent],
      upcaster: Upcaster,
      stateCodecV1: SnapshotCodec[BankState],
      stateCodecV2: SnapshotCodec[BankState],
      viewCodecV1: SnapshotCodec[BalanceView],
      viewCodecV2: SnapshotCodec[BalanceView]
  )

  private val bankDecider: Decider[BankCommand, BankState, BankEvent, BankRejection] =
    Decider(
      initial = BankState.Empty,
      decide = (cmd, state) =>
        (cmd, state) match
          case (BankCommand.Open(amt), BankState.Empty) =>
            Result.succeed(Chunk(BankEvent.Opened(amt)))
          case (BankCommand.Open(_), _) =>
            Result.fail(BankRejection.AlreadyOpen)
          case (BankCommand.Deposit(amt), BankState.Open(_)) =>
            Result.succeed(Chunk(BankEvent.Deposited(amt, "USD")))
          case (BankCommand.Deposit(_), _) =>
            Result.fail(BankRejection.NotOpen)
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) if amt <= bal =>
            Result.succeed(Chunk(BankEvent.Withdrawn(amt)))
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) =>
            Result.fail(BankRejection.InsufficientFunds(bal, amt))
          case (BankCommand.Withdraw(_), _) =>
            Result.fail(BankRejection.NotOpen)
          case (BankCommand.Close, BankState.Open(_)) =>
            Result.succeed(Chunk(BankEvent.Closed))
          case (BankCommand.Close, BankState.Closed(_)) =>
            Result.succeed(Chunk.empty)
          case (BankCommand.Close, BankState.Empty) =>
            Result.fail(BankRejection.NotOpen),
      evolve = (state, evt) =>
        (state, evt) match
          case (_, BankEvent.Opened(amt))                     => BankState.Open(amt)
          case (BankState.Open(b), BankEvent.Deposited(a, _)) => BankState.Open(b + a)
          case (BankState.Open(b), BankEvent.Withdrawn(a))    => BankState.Open(b - a)
          case (BankState.Open(b), BankEvent.Closed)          => BankState.Closed(b)
          case (other, _)                                     => other,
      isTerminal = {
        case BankState.Closed(_) => true
        case _                   => false
      }
    )

  private val balanceView: View[BalanceView, BankEvent] =
    View(
      initial = BalanceView(0, 0),
      evolve = (view, evt) =>
        evt match
          case BankEvent.Opened(amt)       => BalanceView(amt, view.eventCount + 1)
          case BankEvent.Deposited(amt, _) => BalanceView(view.balance + amt, view.eventCount + 1)
          case BankEvent.Withdrawn(amt)    => BalanceView(view.balance - amt, view.eventCount + 1)
          case BankEvent.Closed            => BalanceView(view.balance, view.eventCount + 1)
    )

  private def parseOrFail[A, E](result: Result[E, A]): A < Abort[EventStoreError] =
    Abort.get(
      result.mapFailure(err =>
        EventStoreError.StorageError(s"conformance fixture construction failed: $err")
      )
    )

  private def liftCodec[A](result: Result[CodecError, A]): A < Abort[EventStoreError] =
    Abort.get(result.mapFailure(EventStoreError.CodecError(_)))

  private def parseStreamId(raw: String): StreamId < Abort[EventStoreError] =
    parseOrFail(StreamId.parse(raw))

  private def parseStreamType(raw: String): StreamType < Abort[EventStoreError] =
    parseOrFail(StreamType.parse(raw))

  private def parseEventId(raw: String): EventId < Abort[EventStoreError] =
    parseOrFail(EventId.parse(raw))

  private def parseEventType(raw: String): EventType < Abort[EventStoreError] =
    parseOrFail(EventType.parse(raw))

  private def parseProjection(raw: String): ProjectionName < Abort[EventStoreError] =
    parseOrFail(ProjectionName.parse(raw))

  private def parseContentType(raw: String): ContentType < Abort[EventStoreError] =
    parseOrFail(ContentType.parse(raw))

  private def parseCorrelationId(raw: String): CorrelationId < Abort[EventStoreError] =
    parseOrFail(CorrelationId.parse(raw))

  private def parseCausationId(raw: String): CausationId < Abort[EventStoreError] =
    parseOrFail(CausationId.parse(raw))

  private def parseStreamVersion(raw: Long): StreamVersion < Abort[EventStoreError] =
    parseOrFail(StreamVersion.parse(raw))

  private def parseGlobalPosition(raw: Long): GlobalPosition < Abort[EventStoreError] =
    parseOrFail(GlobalPosition.parse(raw))

  private def parseBatchSize(raw: Int): BatchSize < Abort[EventStoreError] =
    parseOrFail(BatchSize.parse(raw))

  private def initBankDomain: BankDomain < Abort[EventStoreError] =
    for
      openedType <- parseEventType("account.opened.v1")
      depositedV1Type <- parseEventType("account.deposited.v1")
      depositedV2Type <- parseEventType("account.deposited.v2")
      withdrawnType <- parseEventType("account.withdrawn.v1")
      closedType <- parseEventType("account.closed.v1")
      schemaV2 <- parseOrFail(SchemaVersion.first.next)
    yield
      val eventCodec: EventCodec[BankEvent] = EventCodec.instance(
        encode = {
          case BankEvent.Opened(amt) =>
            Result.succeed(
              EncodedEvent(
                openedType,
                payload = Payload.Json(
                  Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amt.toLong)))
                )
              )
            )
          case BankEvent.Deposited(amt, currency) =>
            SchemaVersion.first.next
              .mapFailure(err => CodecError.EncodeFailed(err.toString))
              .map { v2 =>
                EncodedEvent(
                  depositedV2Type,
                  schemaVersion = v2,
                  payload = Payload.Json(
                    Structure.Value.Record(
                      Chunk(
                        "amount" -> Structure.Value.Integer(amt.toLong),
                        "currency" -> Structure.Value.Str(currency)
                      )
                    )
                  )
                )
              }
          case BankEvent.Withdrawn(amt) =>
            Result.succeed(
              EncodedEvent(
                withdrawnType,
                payload = Payload.Json(
                  Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amt.toLong)))
                )
              )
            )
          case BankEvent.Closed =>
            Result.succeed(
              EncodedEvent(closedType, payload = Payload.Json(Structure.Value.Record(Chunk.empty)))
            )
        },
        decode = (et, payload) =>
          (et, payload) match
            case (t, Payload.Json(Structure.Value.Record(fields))) if t == openedType =>
              fields
                .collectFirst { case ("amount", Structure.Value.Integer(v)) =>
                  BankEvent.Opened(v.toInt)
                }
                .fold[Result[CodecError, BankEvent]](
                  Result.fail(CodecError.MalformedPayload(t, "missing amount"))
                )(Result.succeed)
            case (t, Payload.Json(Structure.Value.Record(fields))) if t == depositedV2Type =>
              val amtOpt = fields.collectFirst { case ("amount", Structure.Value.Integer(v)) =>
                v.toInt
              }
              val curOpt = fields.collectFirst { case ("currency", Structure.Value.Str(c)) => c }
              (amtOpt, curOpt) match
                case (Some(a), Some(c)) => Result.succeed(BankEvent.Deposited(a, c))
                case _ => Result.fail(CodecError.MalformedPayload(t, "missing deposit fields"))
            case (t, Payload.Json(Structure.Value.Record(fields))) if t == withdrawnType =>
              fields
                .collectFirst { case ("amount", Structure.Value.Integer(v)) =>
                  BankEvent.Withdrawn(v.toInt)
                }
                .fold[Result[CodecError, BankEvent]](
                  Result.fail(CodecError.MalformedPayload(t, "missing amount"))
                )(Result.succeed)
            case (t, Payload.Json(_)) if t == closedType =>
              Result.succeed(BankEvent.Closed)
            case (t, _) =>
              Result.fail(CodecError.UnknownEventType(t))
      )

      val upcaster: Upcaster = Upcaster.forEventType(
        depositedV1Type,
        payload =>
          payload match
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
                }
                .fold[Result[CodecError, (EventType, Payload)]](
                  Result.fail(CodecError.UpcastFailed(depositedV1Type, "missing v1 amount"))
                )(Result.succeed)
            case _ =>
              Result.fail(CodecError.UpcastFailed(depositedV1Type, "expected JSON record"))
      )

      def makeStateCodec(schemaVer: SchemaVersion): SnapshotCodec[BankState] =
        SnapshotCodec.instance[BankState](schemaVersion = schemaVer)(
          encode = {
            case BankState.Empty =>
              Result.succeed(
                Payload.Json(Structure.Value.Record(Chunk("kind" -> Structure.Value.Str("empty"))))
              )
            case BankState.Open(b) =>
              Result.succeed(
                Payload.Json(
                  Structure.Value.Record(
                    Chunk(
                      "kind" -> Structure.Value.Str("open"),
                      "balance" -> Structure.Value.Integer(b.toLong)
                    )
                  )
                )
              )
            case BankState.Closed(b) =>
              Result.succeed(
                Payload.Json(
                  Structure.Value.Record(
                    Chunk(
                      "kind" -> Structure.Value.Str("closed"),
                      "balance" -> Structure.Value.Integer(b.toLong)
                    )
                  )
                )
              )
          },
          decode = {
            case Payload.Json(Structure.Value.Record(fields)) =>
              fields.collectFirst { case ("kind", Structure.Value.Str(k)) => k } match
                case Some("empty") => Result.succeed(BankState.Empty)
                case Some("open")  =>
                  fields
                    .collectFirst { case ("balance", Structure.Value.Integer(b)) =>
                      BankState.Open(b.toInt)
                    }
                    .fold[Result[CodecError, BankState]](
                      Result.fail(CodecError.MalformedPayload(openedType, "missing open balance"))
                    )(Result.succeed)
                case Some("closed") =>
                  fields
                    .collectFirst { case ("balance", Structure.Value.Integer(b)) =>
                      BankState.Closed(b.toInt)
                    }
                    .fold[Result[CodecError, BankState]](
                      Result.fail(CodecError.MalformedPayload(openedType, "missing closed balance"))
                    )(Result.succeed)
                case _ =>
                  Result.fail(CodecError.MalformedPayload(openedType, "unknown snapshot kind"))
            case _ =>
              Result.fail(CodecError.MalformedPayload(openedType, "expected JSON record"))
          }
        )

      def makeViewCodec(schemaVer: SchemaVersion): SnapshotCodec[BalanceView] =
        SnapshotCodec.instance[BalanceView](schemaVersion = schemaVer)(
          encode = v =>
            Result.succeed(
              Payload.Json(
                Structure.Value.Record(
                  Chunk(
                    "balance" -> Structure.Value.Integer(v.balance.toLong),
                    "eventCount" -> Structure.Value.Integer(v.eventCount.toLong)
                  )
                )
              )
            ),
          decode = {
            case Payload.Json(Structure.Value.Record(fields)) =>
              val bOpt =
                fields.collectFirst { case ("balance", Structure.Value.Integer(b)) => b.toInt }
              val cOpt =
                fields.collectFirst { case ("eventCount", Structure.Value.Integer(c)) => c.toInt }
              (bOpt, cOpt) match
                case (Some(b), Some(c)) => Result.succeed(BalanceView(b, c))
                case _                  =>
                  Result.fail(CodecError.MalformedPayload(openedType, "missing view fields"))
            case _ =>
              Result.fail(CodecError.MalformedPayload(openedType, "expected JSON record"))
          }
        )

      BankDomain(
        openedType = openedType,
        depositedV1Type = depositedV1Type,
        depositedV2Type = depositedV2Type,
        withdrawnType = withdrawnType,
        closedType = closedType,
        schemaV2 = schemaV2,
        eventCodec = eventCodec,
        upcaster = upcaster,
        stateCodecV1 = makeStateCodec(SchemaVersion.first),
        stateCodecV2 = makeStateCodec(schemaV2),
        viewCodecV1 = makeViewCodec(SchemaVersion.first),
        viewCodecV2 = makeViewCodec(schemaV2)
      )

  private def encodeBankEvent(
      domain: BankDomain,
      id: String,
      evt: BankEvent
  ): ProposedEvent < Abort[EventStoreError] =
    for
      eid <- parseEventId(id)
      encoded <- liftCodec(domain.eventCodec.encode(evt))
    yield encoded.toProposedEvent(eid)

  private def sampleJsonEvent(
      id: String,
      eventType: String = "sample.recorded.v1",
      n: Long = 1L,
      schemaVersion: SchemaVersion = SchemaVersion.first,
      metadata: EventMetadata = EventMetadata.empty
  ): ProposedEvent < Abort[EventStoreError] =
    for
      eid <- parseEventId(id)
      et <- parseEventType(eventType)
    yield ProposedEvent(
      eventId = eid,
      eventType = et,
      schemaVersion = schemaVersion,
      payload = Payload.Json(
        Structure.Value.Record(Chunk("seq" -> Structure.Value.Integer(n)))
      ),
      metadata = metadata
    )

  /** Conformance check 1: Optimistic concurrency (`NoStream`, `Exact`, `StreamExists`, `Any`),
    * empty batches, `streamVersion`, atomic conflict rejection, and `StreamType` consistency on
    * existing streams.
    */
  def checkOptimisticConcurrency[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore

      for
        sid <- parseStreamId("conf-occ-1")
        accType <- parseStreamType("account")
        ordType <- parseStreamType("order")
        untypedSid <- parseStreamId("conf-occ-untyped")
        v2 <- parseStreamVersion(2L)
        v3 <- parseStreamVersion(3L)
        v4 <- parseStreamVersion(4L)
        v5 <- parseStreamVersion(5L)

        v0 <- store.streamVersion(sid)
        _ = ca.check(v0 == Maybe.empty, s"absent stream must have empty version, got $v0")
        r0 <- store.readStream(sid)
        _ = ca.check(r0.isEmpty, s"absent stream must read empty, got $r0")

        // Empty NoStream append succeeds without creating stream
        emptyNoStream <- store.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk.empty,
          Maybe.Present(accType)
        )
        _ = ca.check(
          emptyNoStream.nextExpectedVersion == Maybe.empty &&
            emptyNoStream.lastGlobalPosition == Maybe.empty &&
            emptyNoStream.recordedEvents.isEmpty,
          s"empty NoStream append must leave absent stream absent, got $emptyNoStream"
        )
        vAfterEmpty <- store.streamVersion(sid)
        _ = ca.check(vAfterEmpty == Maybe.empty, "empty NoStream append must not create stream")

        // Empty Exact(1) and StreamExists on absent stream conflict
        emptyExactRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.Exact(StreamVersion.first), Chunk.empty)
        )
        _ = ca.check(
          emptyExactRes == Result.Failure(
            EventStoreError
              .ConcurrencyConflict(sid, ExpectedVersion.Exact(StreamVersion.first), Maybe.empty)
          ),
          s"empty Exact(1) on absent stream must conflict, got $emptyExactRes"
        )
        absentEvt <- sampleJsonEvent("occ-absent")
        existsAbsentRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.StreamExists, Chunk(absentEvt))
        )
        _ = ca.check(
          existsAbsentRes == Result.Failure(
            EventStoreError.ConcurrencyConflict(sid, ExpectedVersion.StreamExists, Maybe.empty)
          ),
          s"StreamExists on absent stream must conflict, got $existsAbsentRes"
        )

        // NoStream appends 2 events atomically -> version 2
        e1 <- sampleJsonEvent("occ-1", n = 1L)
        e2 <- sampleJsonEvent("occ-2", n = 2L)
        res1 <- store.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk(e1, e2),
          Maybe.Present(accType)
        )
        _ = ca.check(
          res1.nextExpectedVersion == Maybe.Present(v2) &&
            res1.recordedEvents.map(_.streamVersion) == Chunk(StreamVersion.first, v2),
          s"NoStream batch must assign versions 1..2, got $res1"
        )

        // Empty Exact(2) append on existing stream succeeds without advancing version or position
        emptyExisting <- store.append(sid, ExpectedVersion.Exact(v2), Chunk.empty)
        _ = ca.check(
          emptyExisting.nextExpectedVersion == Maybe.Present(v2) &&
            emptyExisting.lastGlobalPosition == res1.lastGlobalPosition &&
            emptyExisting.recordedEvents.isEmpty,
          s"empty Exact(2) on existing stream must return existing tip coordinates, got $emptyExisting"
        )

        // Second NoStream with new IDs conflicts without writing
        dupNoStreamEvt <- sampleJsonEvent("occ-dup-no-stream")
        noStreamConflict <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.NoStream, Chunk(dupNoStreamEvt))
        )
        _ = ca.check(
          noStreamConflict == Result.Failure(
            EventStoreError.ConcurrencyConflict(sid, ExpectedVersion.NoStream, Maybe.Present(v2))
          ),
          s"second NoStream must conflict, got $noStreamConflict"
        )

        // Exact(1) mismatch rejects 2-event batch atomically
        bad1 <- sampleJsonEvent("occ-bad-1")
        bad2 <- sampleJsonEvent("occ-bad-2")
        exactMismatch <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.Exact(StreamVersion.first), Chunk(bad1, bad2))
        )
        _ = ca.check(
          exactMismatch == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.Exact(StreamVersion.first),
              Maybe.Present(v2)
            )
          ),
          s"Exact(1) mismatch must conflict, got $exactMismatch"
        )
        vStill2 <- store.streamVersion(sid)
        _ = ca.check(vStill2 == Maybe.Present(v2), s"stream must remain at v2, got $vStill2")

        // Exact(2) without streamType preserves existing StreamType
        e3 <- sampleJsonEvent("occ-3", n = 3L)
        res2 <- store.append(sid, ExpectedVersion.Exact(v2), Chunk(e3))
        _ = ca.check(
          res2.nextExpectedVersion == Maybe.Present(v3) &&
            res2.recordedEvents.headOption.map(_.streamType).contains(Maybe.Present(accType)),
          s"omitting streamType must preserve existing StreamType, got $res2"
        )

        // Mismatched StreamType fails with InvalidStream
        wrongTypeEvt <- sampleJsonEvent("occ-wrong-type")
        wrongTypeRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.Exact(v3), Chunk(wrongTypeEvt), Maybe.Present(ordType))
        )
        _ = ca.check(
          wrongTypeRes match
            case Result.Failure(EventStoreError.InvalidStream(s, _)) if s == sid => true
            case _                                                               => false,
          s"mismatched StreamType must fail with InvalidStream, got $wrongTypeRes"
        )

        // StreamExists and Any succeed on existing stream
        e4 <- sampleJsonEvent("occ-4", n = 4L)
        res3 <- store.append(
          sid,
          ExpectedVersion.StreamExists,
          Chunk(e4),
          Maybe.Present(accType)
        )
        _ = ca.check(
          res3.nextExpectedVersion == Maybe.Present(v4),
          s"StreamExists failed: $res3"
        )

        e5 <- sampleJsonEvent("occ-5", n = 5L)
        res4 <- store.append(sid, ExpectedVersion.Any, Chunk(e5))
        _ = ca.check(
          res4.nextExpectedVersion == Maybe.Present(v5),
          s"Any failed: $res4"
        )

        // Untyped stream rejects later StreamType
        u1 <- sampleJsonEvent("occ-u1")
        u2 <- sampleJsonEvent("occ-u2")
        _ <- store.append(untypedSid, ExpectedVersion.Any, Chunk(u1))
        untypedWrong <- Abort.run[EventStoreError](
          store.append(
            untypedSid,
            ExpectedVersion.Exact(StreamVersion.first),
            Chunk(u2),
            Maybe.Present(accType)
          )
        )
        _ = ca.check(
          untypedWrong match
            case Result.Failure(EventStoreError.InvalidStream(s, _)) if s == untypedSid => true
            case _                                                                      => false,
          s"supplying StreamType on untyped stream must fail with InvalidStream, got $untypedWrong"
        )
      yield ()
    }

  /** Conformance check 2: Contiguous stream ordering, `Forward` and `Backward` pagination,
    * deterministic `EventClock` timestamping, non-default `SchemaVersion` round-trip, and lossless
    * JSON/Binary payload and `EventMetadata` round-trips.
    */
  def checkStreamOrderingAndPagination[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore
      val clock = fixture.clock

      for
        sid <- parseStreamId("conf-order-1")
        corrId <- parseCorrelationId("corr-1")
        causeId <- parseCausationId("cause-1")
        octetStream <- parseContentType("application/octet-stream")
        schemaV2 <- parseOrFail(SchemaVersion.first.next)
        bs2 <- parseBatchSize(2)
        v2 <- parseStreamVersion(2L)
        v3 <- parseStreamVersion(3L)
        v5 <- parseStreamVersion(5L)
        v99 <- parseStreamVersion(99L)
        ord1Id <- parseEventId("ord-1")
        ord2Id <- parseEventId("ord-2")
        ord1Type <- parseEventType("ord.json.v1")
        ord2Type <- parseEventType("ord.bin.v2")
        e3 <- sampleJsonEvent("ord-3", n = 3L)
        e4 <- sampleJsonEvent("ord-4", n = 4L)
        e5 <- sampleJsonEvent("ord-5", n = 5L)

        meta = EventMetadata.empty
          .withCorrelationId(Maybe.Present(corrId))
          .withCausationId(Maybe.Present(causeId))
          .withCustom("tenant", "acme")
          .withCustom("region", "us")

        richJson = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "name" -> Structure.Value.Str("Ada"),
              "exactInt" -> Structure.Value.Integer(9007199254740993L),
              "decimal" -> Structure.Value.Decimal(1.5),
              "big" -> Structure.Value.BigNum(BigDecimal("123456789012345678901234567890")),
              "flag" -> Structure.Value.Bool(true),
              "empty" -> Structure.Value.Null,
              "items" -> Structure.Value.Sequence(
                Chunk(Structure.Value.Str("a"), Structure.Value.Integer(2L))
              )
            )
          )
        )
        binPayload = Payload.Binary(
          bytes = Chunk[Byte](0, 1, 127, -128, -1),
          contentType = octetStream
        )

        t0 <- clock.now
        batch1 <- store.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk(
            ProposedEvent(ord1Id, ord1Type, payload = richJson, metadata = meta),
            ProposedEvent(ord2Id, ord2Type, schemaVersion = schemaV2, payload = binPayload)
          )
        )
        t1 <- Abort
          .run(clock.advance(5000L))
          .flatMap {
            case Result.Success(ts)  => ts
            case Result.Failure(err) =>
              Abort.fail(EventStoreError.StorageError(s"clock advance failed: $err"))
            case Result.Panic(cause) => Abort.panic(cause)
          }
        batch2 <- store.append(
          sid,
          ExpectedVersion.Exact(v2),
          Chunk(e3, e4, e5)
        )

        fullForward <- store.readStream(sid)
        forwardPages <-
          def loop(
              fromVer: Maybe[StreamVersion],
              pages: Chunk[Chunk[StoredEvent[Payload]]],
              stepsRemaining: Int
          ): Chunk[Chunk[StoredEvent[Payload]]] < (Async & Abort[EventStoreError]) =
            if stepsRemaining <= 0 then
              Abort.fail(EventStoreError.StorageError("forward pagination failed to terminate"))
            else
              val opts = ReadStreamOptions.default
                .withFromVersion(fromVer)
                .withBatchSize(Maybe.Present(bs2))
              store.readStream(sid, opts).flatMap { page =>
                if page.isEmpty then pages
                else
                  ca.check(page.size <= 2, s"forward page exceeded batchSize 2: ${page.size}")
                  val nextPages = pages.append(page)
                  if page.size < 2 then nextPages
                  else
                    page.lastOption.map(_.streamVersion.next) match
                      case Some(Result.Success(nextVer)) =>
                        fromVer.foreach { prev =>
                          ca.check(
                            nextVer.toLong > prev.toLong,
                            s"forward pagination must advance strictly past $prev, got $nextVer"
                          )
                        }
                        loop(Maybe.Present(nextVer), nextPages, stepsRemaining - 1)
                      case _ => nextPages
              }
          loop(Maybe.empty, Chunk.empty, 10)
        fromV3 <- store.readStream(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(v3))
        )
        pastTip <- store.readStream(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(v99))
        )
        fullBackward <- store.readStream(
          sid,
          ReadStreamOptions.default.withDirection(ReadDirection.Backward)
        )
        backFromV3 <- store.readStream(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(v3))
        )
        backPastTip <- store.readStream(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(v99))
        )
        backwardPages <-
          def loop(
              fromVer: Maybe[StreamVersion],
              pages: Chunk[Chunk[StoredEvent[Payload]]],
              stepsRemaining: Int
          ): Chunk[Chunk[StoredEvent[Payload]]] < (Async & Abort[EventStoreError]) =
            if stepsRemaining <= 0 then
              Abort.fail(EventStoreError.StorageError("backward pagination failed to terminate"))
            else
              val opts = ReadStreamOptions.default
                .withDirection(ReadDirection.Backward)
                .withFromVersion(fromVer)
                .withBatchSize(Maybe.Present(bs2))
              store.readStream(sid, opts).flatMap { page =>
                if page.isEmpty then pages
                else
                  ca.check(page.size <= 2, s"backward page exceeded batchSize 2: ${page.size}")
                  val nextPages = pages.append(page)
                  val oldest = page.lastOption.map(_.streamVersion.toLong).getOrElse(1L)
                  if page.size < 2 || oldest <= 1L then nextPages
                  else
                    parseStreamVersion(oldest - 1L).flatMap { prevVer =>
                      fromVer.foreach { prev =>
                        ca.check(
                          prevVer.toLong < prev.toLong,
                          s"backward pagination must move strictly below $prev, got $prevVer"
                        )
                      }
                      loop(Maybe.Present(prevVer), nextPages, stepsRemaining - 1)
                    }
              }
          loop(Maybe.empty, Chunk.empty, 10)
      yield
        ca.check(
          batch1.nextExpectedVersion == Maybe.Present(v2) && batch1.lastGlobalPosition.isDefined,
          s"batch1 AppendResult coordinates invalid: $batch1"
        )
        ca.check(
          batch2.nextExpectedVersion == Maybe.Present(v5) &&
            batch1.lastGlobalPosition.fold(false)(p1 =>
              batch2.lastGlobalPosition.fold(false)(p2 => p2.toLong > p1.toLong)
            ),
          s"batch2 AppendResult must advance version and global position: $batch2"
        )
        ca.check(fullForward.size == 5, s"expected 5 events, got ${fullForward.size}")
        ca.check(
          fullForward.map(_.streamVersion.toLong) == Chunk(1L, 2L, 3L, 4L, 5L),
          s"expected versions 1..5, got ${fullForward.map(_.streamVersion.toLong)}"
        )
        val globalPositions = fullForward.map(_.globalPosition.toLong)
        ca.check(
          globalPositions.zip(globalPositions.drop(1)).forall { case (a, b) => a < b },
          s"stream global positions must strictly increase: $globalPositions"
        )
        ca.check(
          fullForward.take(2).forall(_.recordedAt == t0),
          "first batch timestamps must equal t0"
        )
        ca.check(
          fullForward.drop(2).forall(_.recordedAt == t1),
          "second batch timestamps must equal t1"
        )
        ca.check(
          fullForward.headOption.exists(e => semanticPayloadEquals(e.data, richJson)),
          s"rich JSON payload must round-trip losslessly: got ${fullForward.headOption.map(_.data)}"
        )
        ca.check(
          fullForward.headOption.map(_.metadata).contains(meta),
          "EventMetadata must round-trip losslessly"
        )
        ca.check(
          fullForward.drop(1).headOption.map(_.data).contains(binPayload),
          "binary payload must round-trip losslessly"
        )
        ca.check(
          fullForward.drop(1).headOption.map(_.schemaVersion).contains(schemaV2),
          "non-default SchemaVersion(2) must round-trip losslessly"
        )
        ca.check(
          forwardPages.map(_.map(_.streamVersion.toLong)) == Chunk(
            Chunk(1L, 2L),
            Chunk(3L, 4L),
            Chunk(5L)
          ),
          s"forward page slices mismatch: ${forwardPages.map(_.map(_.streamVersion.toLong))}"
        )
        ca.check(
          forwardPages.flattenChunk == fullForward,
          "forward pagination must match unbounded forward read"
        )
        ca.check(
          fromV3.map(_.streamVersion.toLong) == Chunk(3L, 4L, 5L),
          "forward from v3 must yield 3..5"
        )
        ca.check(pastTip.isEmpty, "forward past tip must be empty")
        ca.check(
          fullBackward.map(_.streamVersion.toLong) == Chunk(5L, 4L, 3L, 2L, 1L),
          "backward must yield 5..1"
        )
        ca.check(
          backFromV3.map(_.streamVersion.toLong) == Chunk(3L, 2L, 1L),
          "backward from v3 must yield 3..1"
        )
        ca.check(backPastTip == fullBackward, "backward past tip must clamp to tip")
        ca.check(
          backwardPages.map(_.map(_.streamVersion.toLong)) == Chunk(
            Chunk(5L, 4L),
            Chunk(3L, 2L),
            Chunk(1L)
          ),
          s"backward page slices mismatch: ${backwardPages.map(_.map(_.streamVersion.toLong))}"
        )
        ca.check(
          backwardPages.flattenChunk == fullBackward,
          "backward pagination must match unbounded backward read"
        )
    }

  /** Conformance check 3: Idempotent `EventId` append retry (at `NoStream` and `Exact(v)`, even
    * after later appends, strict prefix, and cross-batch slice) and atomic
    * `EventStoreError.DuplicateEventId` rejection (including stale-version precedence, tip reuse,
    * mismatched sequence conflict, and `Any`/`StreamExists` non-eligibility).
    */
  def checkIdempotentRetryAndDuplicateIds[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore

      for
        sid <- parseStreamId("conf-idem-1")
        otherSid <- parseStreamId("conf-idem-2")
        accType <- parseStreamType("account")
        ordType <- parseStreamType("order")
        v2 <- parseStreamVersion(2L)
        v3 <- parseStreamVersion(3L)
        v4 <- parseStreamVersion(4L)
        v5 <- parseStreamVersion(5L)
        e1 <- sampleJsonEvent("idem-1", n = 1L)
        e2 <- sampleJsonEvent("idem-2", n = 2L)
        e3 <- sampleJsonEvent("idem-3", n = 3L)
        e4 <- sampleJsonEvent("idem-4", n = 4L)
        e5 <- sampleJsonEvent("idem-5", n = 5L)
        eDifferent <- sampleJsonEvent("idem-different", n = 99L)
        eFresh <- sampleJsonEvent("idem-fresh")

        // Intra-batch duplicate rejected with DuplicateEventId even on absent stream
        dupBatchRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.NoStream, Chunk(e1, e1))
        )
        _ = ca.check(
          dupBatchRes == Result.Failure(EventStoreError.DuplicateEventId(sid, e1.eventId)),
          s"intra-batch duplicate must fail with DuplicateEventId, got $dupBatchRes"
        )
        vEmpty <- store.streamVersion(sid)
        _ = ca.check(vEmpty == Maybe.empty, "intra-batch duplicate must persist zero events")

        // Commit [e1, e2] with NoStream
        first <- store.append(sid, ExpectedVersion.NoStream, Chunk(e1, e2), Maybe.Present(accType))

        // Stale ExpectedVersion + intra-batch duplicate still yields DuplicateEventId (precedence)
        staleDupRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.NoStream, Chunk(e3, e3))
        )
        _ = ca.check(
          staleDupRes == Result.Failure(EventStoreError.DuplicateEventId(sid, e3.eventId)),
          s"intra-batch duplicate must take precedence over stale version, got $staleDupRes"
        )

        // Exact retry of [e1, e2] with NoStream returns original coordinates without duplicating
        retry1 <- store.append(sid, ExpectedVersion.NoStream, Chunk(e1, e2), Maybe.Present(accType))
        _ = ca.check(
          retry1 == first,
          s"idempotent retry must return original AppendResult, got $retry1"
        )

        // Strict prefix retry [e1] with NoStream returns slice [e1] at version 1
        prefixRetry <- store.append(sid, ExpectedVersion.NoStream, Chunk(e1))
        _ = ca.check(
          prefixRetry.nextExpectedVersion == Maybe.Present(StreamVersion.first) &&
            prefixRetry.recordedEvents.map(_.eventId) == Chunk(e1.eventId),
          s"strict prefix retry must return stored slice for [e1], got $prefixRetry"
        )

        // Mismatched StreamType on retry fails with InvalidStream
        retryBadType <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.NoStream, Chunk(e1, e2), Maybe.Present(ordType))
        )
        _ = ca.check(
          retryBadType match
            case Result.Failure(EventStoreError.InvalidStream(s, _)) if s == sid => true
            case _                                                               => false,
          s"retry with mismatched StreamType must fail with InvalidStream, got $retryBadType"
        )

        // Commit [e3, e4] at Exact(2), then [e5] at Exact(4)
        second <- store.append(sid, ExpectedVersion.Exact(v2), Chunk(e3, e4))
        _ <- store.append(sid, ExpectedVersion.Exact(v4), Chunk(e5))

        // Retry [e3, e4] at Exact(2) AFTER e5 was appended still succeeds idempotently
        retry2 <- store.append(sid, ExpectedVersion.Exact(v2), Chunk(e3, e4))
        _ = ca.check(
          retry2 == second,
          s"idempotent retry after later appends must match original slice, got $retry2"
        )

        // Mismatched EventId sequence at stale Exact(2) yields ConcurrencyConflict
        mismatchedSeq <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.Exact(v2), Chunk(e3, eDifferent))
        )
        _ = ca.check(
          mismatchedSeq == Result.Failure(
            EventStoreError.ConcurrencyConflict(sid, ExpectedVersion.Exact(v2), Maybe.Present(v5))
          ),
          s"mismatched EventId sequence at stale version must conflict, got $mismatchedSeq"
        )

        // Slice spanning two separate commits ([e2, e3] at Exact(1)) returns stored slice 2..3
        crossBatchRetry <- store.append(
          sid,
          ExpectedVersion.Exact(StreamVersion.first),
          Chunk(e2, e3)
        )
        _ = ca.check(
          crossBatchRetry.nextExpectedVersion == Maybe.Present(v3) &&
            crossBatchRetry.recordedEvents.map(_.eventId) == Chunk(e2.eventId, e3.eventId),
          s"cross-batch positional retry must return stored slice [e2, e3], got $crossBatchRetry"
        )

        // Conflicting EventId reuse at current stream tip fails with DuplicateEventId
        tipDup <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.Exact(v5), Chunk(e2))
        )
        _ = ca.check(
          tipDup == Result.Failure(EventStoreError.DuplicateEventId(sid, e2.eventId)),
          s"reusing existing EventId at current stream tip must fail with DuplicateEventId, got $tipDup"
        )

        // Any and StreamExists are NOT eligible for idempotent retry -> DuplicateEventId
        anyDup <- Abort.run[EventStoreError](store.append(sid, ExpectedVersion.Any, Chunk(e1)))
        _ = ca.check(
          anyDup == Result.Failure(EventStoreError.DuplicateEventId(sid, e1.eventId)),
          s"Any with existing EventId must fail with DuplicateEventId, got $anyDup"
        )
        existsDup <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.StreamExists, Chunk(e1))
        )
        _ = ca.check(
          existsDup == Result.Failure(EventStoreError.DuplicateEventId(sid, e1.eventId)),
          s"StreamExists with existing EventId must fail with DuplicateEventId, got $existsDup"
        )

        // Cross-stream reuse of e1 fails atomically with DuplicateEventId
        crossStreamDup <- Abort.run[EventStoreError](
          store.append(otherSid, ExpectedVersion.NoStream, Chunk(eFresh, e1))
        )
        _ = ca.check(
          crossStreamDup == Result.Failure(EventStoreError.DuplicateEventId(otherSid, e1.eventId)),
          s"cross-stream EventId reuse must fail with DuplicateEventId, got $crossStreamDup"
        )
        otherVer <- store.streamVersion(otherSid)
        _ = ca.check(
          otherVer == Maybe.empty,
          "failed cross-stream duplicate batch must write zero events"
        )
        finalEvents <- store.readStream(sid)
        _ = ca.check(
          finalEvents.size == 5,
          s"stream must still have exactly 5 events, got ${finalEvents.size}"
        )
      yield ()
    }

  /** Conformance check 4: Global log `readAll` strictly increasing `GlobalPosition` order,
    * exclusive `afterPosition` GlobalPosition pagination, and `StreamType` category filtering
    * across interleaved typed and untyped streams.
    */
  def checkReadAllOrderingAndFiltering[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore

      for
        accType <- parseStreamType("account")
        ordType <- parseStreamType("order")
        sA <- parseStreamId("all-acc-1")
        sB <- parseStreamId("all-ord-1")
        sC <- parseStreamId("all-untyped-1")
        bs2 <- parseBatchSize(2)
        ga1 <- sampleJsonEvent("ga-1")
        go1 <- sampleJsonEvent("go-1")
        gu1 <- sampleJsonEvent("gu-1")
        ga2 <- sampleJsonEvent("ga-2")
        ga3 <- sampleJsonEvent("ga-3")
        go2 <- sampleJsonEvent("go-2")

        emptyAll <- store.readAll()
        _ = ca.check(emptyAll.isEmpty, s"empty store readAll must be empty, got $emptyAll")

        _ <- store.append(sA, ExpectedVersion.NoStream, Chunk(ga1), Maybe.Present(accType))
        _ <- store.append(sB, ExpectedVersion.NoStream, Chunk(go1), Maybe.Present(ordType))
        _ <- store.append(sC, ExpectedVersion.NoStream, Chunk(gu1))
        _ <- store.append(sA, ExpectedVersion.Exact(StreamVersion.first), Chunk(ga2, ga3))
        _ <- store.append(sB, ExpectedVersion.Exact(StreamVersion.first), Chunk(go2))

        all <- store.readAll()
        paginate = (filter: Maybe[StreamType]) =>
          def loop(
              afterPos: Maybe[GlobalPosition],
              pages: Chunk[Chunk[StoredEvent[Payload]]],
              stepsRemaining: Int
          ): Chunk[Chunk[StoredEvent[Payload]]] < (Async & Abort[EventStoreError]) =
            if stepsRemaining <= 0 then
              Abort.fail(EventStoreError.StorageError("readAll pagination failed to terminate"))
            else
              val opts = ReadAllOptions.default
                .withAfterPosition(afterPos)
                .withStreamType(filter)
                .withBatchSize(Maybe.Present(bs2))
              store.readAll(opts).flatMap { page =>
                if page.isEmpty then pages
                else
                  ca.check(page.size <= 2, s"readAll page exceeded batchSize 2: ${page.size}")
                  val nextPages = pages.append(page)
                  if page.size < 2 then nextPages
                  else
                    page.lastOption.map(_.globalPosition) match
                      case Some(pos) =>
                        afterPos.foreach { prev =>
                          ca.check(
                            pos.toLong > prev.toLong,
                            s"readAll pagination must advance strictly past $prev, got $pos"
                          )
                        }
                        loop(Maybe.Present(pos), nextPages, stepsRemaining - 1)
                      case None => nextPages
              }
          loop(Maybe.empty, Chunk.empty, 10)

        allPages <- paginate(Maybe.empty)
        accOnly <- store.readAll(ReadAllOptions.default.withStreamType(Maybe.Present(accType)))
        accPages <- paginate(Maybe.Present(accType))
        lastPos = Maybe.fromOption(all.lastOption.map(_.globalPosition))
        pastEnd <- store.readAll(ReadAllOptions.default.withAfterPosition(lastPos))
      yield
        ca.check(all.size == 6, s"expected 6 global events, got ${all.size}")
        ca.check(
          all.map(_.eventId.value) == Chunk("ga-1", "go-1", "gu-1", "ga-2", "ga-3", "go-2"),
          s"global commit order mismatch: ${all.map(_.eventId.value)}"
        )
        val positions = all.map(_.globalPosition.toLong)
        ca.check(
          positions.zip(positions.drop(1)).forall { case (a, b) => a < b },
          s"global positions must strictly increase: $positions"
        )
        ca.check(
          allPages.map(_.map(_.eventId.value)) == Chunk(
            Chunk("ga-1", "go-1"),
            Chunk("gu-1", "ga-2"),
            Chunk("ga-3", "go-2")
          ),
          s"unfiltered readAll page slices mismatch: ${allPages.map(_.map(_.eventId.value))}"
        )
        ca.check(allPages.flattenChunk == all, "paginated readAll must equal unbounded readAll")
        ca.check(
          accOnly.map(_.eventId.value) == Chunk("ga-1", "ga-2", "ga-3"),
          s"account filter mismatch: ${accOnly.map(_.eventId.value)}"
        )
        ca.check(
          accPages.map(_.map(_.eventId.value)) == Chunk(
            Chunk("ga-1", "ga-2"),
            Chunk("ga-3")
          ),
          s"filtered readAll page slices mismatch: ${accPages.map(_.map(_.eventId.value))}"
        )
        ca.check(
          accPages.flattenChunk == accOnly,
          "filtered paginated readAll must equal filtered unbounded readAll"
        )
        ca.check(pastEnd.isEmpty, "readAll after last persisted GlobalPosition must be empty")
    }

  /** Conformance check 5: Read-time `Upcaster` schema evolution upgrades historical events during
    * direct decoding and Live projection while leaving existing v2 events and the persisted log
    * untouched.
    */
  def checkReadTimeUpcasting[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore

      for
        domain <- initBankDomain
        sid <- parseStreamId("conf-upcast-1")
        v1Id <- parseEventId("up-2")
        openEncoded <- encodeBankEvent(domain, "up-1", BankEvent.Opened(100))
        v2Deposit <- encodeBankEvent(domain, "up-3", BankEvent.Deposited(50, "EUR"))
        v1Payload = Payload.Json(
          Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L)))
        )
        v1Deposit = ProposedEvent(
          eventId = v1Id,
          eventType = domain.depositedV1Type,
          payload = v1Payload
        )
        given EventCodec[BankEvent] = domain.eventCodec
        _ <- store.append(sid, ExpectedVersion.NoStream, Chunk(openEncoded, v1Deposit, v2Deposit))
        projected <- Projections.projectStream(
          store = store,
          streamId = sid,
          view = balanceView,
          upcaster = Maybe.Present(domain.upcaster)
        )
        raw <- store.readStream(sid)
        rawAll <- store.readAll()
        upcastingCodec = domain.eventCodec.withUpcaster(domain.upcaster)
        decoded <- Kyo.foreach(raw)(stored => liftCodec(upcastingCodec.decodeStored(stored)))
      yield
        ca.check(
          projected == BalanceView(650, 3),
          s"expected projected balance 650 across 3 events, got $projected"
        )
        ca.check(
          decoded.map(_.data) == Chunk(
            BankEvent.Opened(100),
            BankEvent.Deposited(500, "USD"),
            BankEvent.Deposited(50, "EUR")
          ),
          s"direct decodeStored with upcaster mismatch: ${decoded.map(_.data)}"
        )
        val rawV1Stream = raw.drop(1).headOption
        ca.check(
          rawV1Stream.map(_.eventType).contains(domain.depositedV1Type) &&
            rawV1Stream.map(_.schemaVersion).contains(SchemaVersion.first) &&
            rawV1Stream.map(_.data).contains(v1Payload),
          s"stored historical event in readStream must remain unmodified v1: $rawV1Stream"
        )
        val rawV1All = rawAll.find(_.eventId == v1Id)
        ca.check(
          rawV1All.map(_.eventType).contains(domain.depositedV1Type) &&
            rawV1All.map(_.schemaVersion).contains(SchemaVersion.first) &&
            rawV1All.map(_.data).contains(v1Payload),
          s"stored historical event in readAll must remain unmodified v1: $rawV1All"
        )
    }

  /** Conformance check 6: `CheckpointStore` persistence, overwrite, and isolation, plus
    * `CatchUpRunner` single-batch `catchUpOnce`, `catchUpAll`, read-time upcasting, category
    * filtering, fresh-runner restart resumption without duplicate delivery, and checkpoint
    * preservation when a handler fails midway.
    */
  def checkCheckpointAndCatchUp[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore
      val checkpoints = fixture.checkpointStore

      for
        domain <- initBankDomain
        accType <- parseStreamType("account")
        ordType <- parseStreamType("order")
        projA <- parseProjection("conf-proj-a")
        projB <- parseProjection("conf-proj-b")
        sAcc <- parseStreamId("conf-cu-acc")
        sOrd <- parseStreamId("conf-cu-ord")
        pos42 <- parseGlobalPosition(42L)
        pos99 <- parseGlobalPosition(99L)
        bs2 <- parseBatchSize(2)
        v3 <- parseStreamVersion(3L)
        cu2Id <- parseEventId("cu-2")
        cu5Id <- parseEventId("cu-5")
        cu1 <- encodeBankEvent(domain, "cu-1", BankEvent.Opened(100))
        cu2V1 = ProposedEvent(
          eventId = cu2Id,
          eventType = domain.depositedV1Type,
          payload = Payload.Json(
            Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(25L)))
          )
        )
        cu3 <- encodeBankEvent(domain, "cu-3", BankEvent.Deposited(25, "USD"))
        cuOrd <- sampleJsonEvent("cu-ord-1")
        cu4 <- encodeBankEvent(domain, "cu-4", BankEvent.Deposited(10, "USD"))
        cu5 <- encodeBankEvent(domain, "cu-5", BankEvent.Deposited(40, "USD"))
        given EventCodec[BankEvent] = domain.eventCodec

        // CheckpointStore persistence, overwrite, and projection isolation
        cpInit <- checkpoints.load(projA)
        _ = ca.check(cpInit == Maybe.empty, "unknown projection must load empty checkpoint")
        _ <- checkpoints.save(projB, pos42)
        cpB1 <- checkpoints.load(projB)
        _ = ca.check(cpB1 == Maybe.Present(pos42), "projB initial checkpoint must round-trip")
        _ <- checkpoints.save(projB, pos99)
        cpB2 <- checkpoints.load(projB)
        cpAStillEmpty <- checkpoints.load(projA)
        _ = ca.check(cpB2 == Maybe.Present(pos99), "projB checkpoint overwrite must persist")
        _ = ca.check(cpAStillEmpty == Maybe.empty, "projA must stay isolated from projB")

        accAppend1 <- store.append(
          sAcc,
          ExpectedVersion.NoStream,
          Chunk(cu1, cu2V1, cu3),
          Maybe.Present(accType)
        )
        posAfter3 = accAppend1.lastGlobalPosition
        _ <- store.append(sOrd, ExpectedVersion.NoStream, Chunk(cuOrd), Maybe.Present(ordType))

        delivered <- AtomicRef.init(Chunk.empty[(EventId, BankEvent)])
        failOnId <- AtomicRef.init(Maybe.empty[EventId])
        handler = ProjectionHandler[BankEvent] { batch =>
          failOnId.get.flatMap { badId =>
            if badId.fold(false)(id => batch.exists(_.eventId == id)) then
              Abort.fail(EventStoreError.StorageError("simulated handler failure"))
            else delivered.updateAndGet(_ ++ batch.map(e => (e.eventId, e.data))).unit
          }
        }
        makeRunner = () =>
          CatchUpRunner[BankEvent](
            store = store,
            checkpoints = checkpoints,
            projectionName = projA,
            batchSize = bs2,
            handler = handler,
            streamType = Maybe.Present(accType),
            upcaster = Maybe.Present(domain.upcaster)
          )

        // Single-batch catchUpOnce processes first 2 account events (including v1 upcast)
        runner1 = makeRunner()
        onceSum <- runner1.catchUpOnce
        _ = ca.check(
          onceSum.eventsProcessed == 2,
          s"catchUpOnce with batchSize 2 must process 2 events, got $onceSum"
        )

        // Remaining catchUpAll finishes the 3rd account event and reaches posAfter3
        restSum <- runner1.catchUpAll
        cp1 <- checkpoints.load(projA)
        _ = ca.check(
          restSum == CatchUpSummary(1, posAfter3),
          s"catchUpAll after catchUpOnce must process 1 event to $posAfter3, got $restSum"
        )
        _ = ca.check(
          cp1 == posAfter3,
          s"checkpoint after first run must equal $posAfter3, got $cp1"
        )

        // Append 2 more account events; fail handler on cu-5 -> checkpoint stays at posAfter3
        accAppend2 <- store.append(sAcc, ExpectedVersion.Exact(v3), Chunk(cu4, cu5))
        posAfter5 = accAppend2.lastGlobalPosition
        _ <- failOnId.set(Maybe.Present(cu5Id))
        failRun <- Abort.run[EventStoreError](runner1.catchUpAll)
        cpAfterFail <- checkpoints.load(projA)
        _ = ca.check(failRun.isFailure, "failed handler batch must abort catchUpAll")
        _ = ca.check(
          cpAfterFail == posAfter3,
          s"failed batch must preserve checkpoint $posAfter3, got $cpAfterFail"
        )

        // Clear failure and restart with a fresh CatchUpRunner -> resumes without duplicates
        _ <- failOnId.set(Maybe.empty)
        restartedRunner = makeRunner()
        sum2 <- restartedRunner.catchUpAll
        cp2 <- checkpoints.load(projA)
        allDelivered <- delivered.get
        _ = ca.check(
          sum2 == CatchUpSummary(2, posAfter5),
          s"restarted catchUpAll mismatch: expected CatchUpSummary(2, $posAfter5), got $sum2"
        )
        _ = ca.check(
          cp2 == posAfter5,
          s"final checkpoint must equal $posAfter5, got $cp2"
        )
        _ = ca.check(
          allDelivered.map(_._1.value) == Chunk("cu-1", "cu-2", "cu-3", "cu-4", "cu-5"),
          s"delivered EventIds must have no duplicates or order events: ${allDelivered.map(_._1.value)}"
        )
        _ = ca.check(
          allDelivered.map(_._2) == Chunk(
            BankEvent.Opened(100),
            BankEvent.Deposited(25, "USD"),
            BankEvent.Deposited(25, "USD"),
            BankEvent.Deposited(10, "USD"),
            BankEvent.Deposited(40, "USD")
          ),
          s"delivered decoded events mismatch (including v1 upcast): ${allDelivered.map(_._2)}"
        )
      yield ()
    }

  /** Conformance check 7: `SnapshotStore` JSON and Binary persistence, overwrite, and stream
    * isolation, plus `DeciderRunner` (read-only, automatic `SnapshotPolicy`, and `SchemaVersion`
    * fallback) and `Projections.projectStream` reload equivalence (including `SchemaVersion`
    * mismatch fallback and `NoOp`/`Rejected` append skipping).
    */
  def checkSnapshotAndReloadEquivalence[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ca: ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    ConformanceHarness.withFixture(harness) { fixture =>
      val store = fixture.eventStore
      val snapshots = fixture.snapshotStore
      val clock = fixture.clock

      for
        domain <- initBankDomain
        sid1 <- parseStreamId("conf-snap-1")
        sid2 <- parseStreamId("conf-snap-2")
        sidAuto <- parseStreamId("conf-snap-auto")
        octetStream <- parseContentType("application/octet-stream")
        v2 <- parseStreamVersion(2L)
        v3 <- parseStreamVersion(3L)
        v5 <- parseStreamVersion(5L)
        v8 <- parseStreamVersion(8L)
        v10 <- parseStreamVersion(10L)
        every3 <- parseOrFail(SnapshotPolicy.every(3))
        given EventCodec[BankEvent] = domain.eventCodec
        given SnapshotCodec[BankState] = domain.stateCodecV1

        // SnapshotStore isolation, JSON & Binary round-trip, and overwrite
        emptySnap <- snapshots.load(sid1)
        _ = ca.check(emptySnap == Maybe.empty, "absent stream snapshot must load empty")
        now <- clock.now
        snap1 <- liftCodec(
          domain.stateCodecV1.encodeSnapshot(sid1, v2, BankState.Open(110), now)
        )
        snap2Json <- liftCodec(
          domain.stateCodecV1.encodeSnapshot(sid2, StreamVersion.first, BankState.Open(999), now)
        )
        snap2Bin = Snapshot(
          streamId = sid2,
          streamVersion = v2,
          schemaVersion = domain.schemaV2,
          payload = Payload.Binary(Chunk[Byte](10, 20, -1, 0, 127), octetStream),
          recordedAt = now
        )
        _ <- snapshots.save(snap1)
        _ <- snapshots.save(snap2Json)
        loaded1 <- snapshots.load(sid1)
        loaded2Json <- snapshots.load(sid2)
        _ = ca.check(
          loaded1.fold(false)(s => semanticSnapshotEquals(s, snap1)),
          s"sid1 snapshot must round-trip: got $loaded1"
        )
        _ = ca.check(
          loaded2Json.fold(false)(s => semanticSnapshotEquals(s, snap2Json)),
          s"sid2 snapshot must stay isolated: got $loaded2Json"
        )
        _ <- snapshots.save(snap2Bin)
        loaded2Bin <- snapshots.load(sid2)
        _ = ca.check(
          loaded2Bin == Maybe.Present(snap2Bin),
          "Binary snapshot overwrite must round-trip losslessly"
        )

        // Seed 8 events on sid1: Opened(100) + 7 * Deposited(10) = 170
        openSeed <- encodeBankEvent(domain, "sn-1", BankEvent.Opened(100))
        depositSeeds <- Kyo.foreach(Chunk.from(2 to 8))(i =>
          encodeBankEvent(domain, s"sn-$i", BankEvent.Deposited(10, "USD"))
        )
        _ <- store.append(sid1, ExpectedVersion.NoStream, Chunk(openSeed) ++ depositSeeds)

        // Overwrite snapshot at version 5 (balance 140)
        snapAt5 <- liftCodec(
          domain.stateCodecV1.encodeSnapshot(sid1, v5, BankState.Open(140), now)
        )
        _ <- snapshots.save(snapAt5)

        idGen <- SequentialIdGenerator.default
        runnerWithSnap = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen.idGenerator,
          snapshots = Maybe.Present(SnapshotConfig.readOnly[BankState](snapshots))
        )
        // Rejection skips append
        rejOut <- runnerWithSnap.execute(sid1, BankCommand.Withdraw(999))
        verAfterRej <- store.streamVersion(sid1)
        _ = ca.check(
          rejOut == CommandOutcome.Rejected(BankRejection.InsufficientFunds(170, 999)),
          s"expected InsufficientFunds(170, 999), got $rejOut"
        )
        _ = ca.check(verAfterRej == Maybe.Present(v8), "rejection must not append")

        // Accepted deposit 30 -> 200 (version 9), matching full replay
        accOut <- runnerWithSnap.execute(sid1, BankCommand.Deposit(30))
        _ = ca.check(
          accOut.state == Maybe.Present(BankState.Open(200)),
          s"expected Open(200), got $accOut"
        )

        // Automatic snapshot persistence via SnapshotPolicy.every(3)
        autoRunner = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen.idGenerator,
          snapshots = Maybe.Present(SnapshotConfig[BankState](snapshots, clock.clock, every3))
        )
        _ <- autoRunner.execute(sidAuto, BankCommand.Open(100))
        snapAfter1 <- snapshots.load(sidAuto)
        _ = ca.check(snapAfter1 == Maybe.empty, "SnapshotPolicy.every(3) must not save at v1")
        _ <- autoRunner.execute(sidAuto, BankCommand.Deposit(20))
        snapAfter2 <- snapshots.load(sidAuto)
        _ = ca.check(snapAfter2 == Maybe.empty, "SnapshotPolicy.every(3) must not save at v2")
        _ <- autoRunner.execute(sidAuto, BankCommand.Deposit(30))
        snapAfter3 <- snapshots.load(sidAuto)
        decodedAutoSnap <- (snapAfter3 match
          case Maybe.Present(s) =>
            liftCodec(domain.stateCodecV1.decodeSnapshot(s))
              .map(st => Maybe.Present((s.streamVersion, st)))
          case Maybe.Absent =>
            Maybe.empty[(StreamVersion, Maybe[BankState])]
        ): Maybe[(StreamVersion, Maybe[BankState])] < Abort[EventStoreError]
        _ = ca.check(
          decodedAutoSnap == Maybe.Present((v3, Maybe.Present(BankState.Open(150)))),
          s"SnapshotPolicy.every(3) must persist Open(150) snapshot at v3, got $decodedAutoSnap"
        )

        // DeciderRunner SchemaVersion v2 mismatch falls back to full replay cleanly
        runnerV2Fallback = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen.idGenerator,
          snapshots = Maybe.Present(
            SnapshotConfig.readOnly[BankState](snapshots)(using domain.stateCodecV2)
          )
        )
        closeOut <- runnerV2Fallback.execute(sid1, BankCommand.Close)
        noOpOut <- runnerV2Fallback.execute(sid1, BankCommand.Close)
        verAfterNoOp <- store.streamVersion(sid1)
        _ = ca.check(
          closeOut.state == Maybe.Present(BankState.Closed(200)),
          s"close after v2 fallback failed: $closeOut"
        )
        _ = ca.check(
          noOpOut == CommandOutcome.NoOp(BankState.Closed(200)),
          s"second close must be NoOp, got $noOpOut"
        )
        _ = ca.check(verAfterNoOp == Maybe.Present(v10), "NoOp must skip append")

        // Live projection with matching v1 snapshot AND v2 SchemaVersion fallback both equal full replay
        viewSnapAt5 <- liftCodec(
          domain.viewCodecV1.encodeSnapshot(sid1, v5, BalanceView(140, 5), now)
        )
        _ <- snapshots.save(viewSnapAt5)
        fullView <- Projections.projectStream(store, sid1, balanceView)
        snapView <- Projections.projectStream(
          store = store,
          streamId = sid1,
          view = balanceView,
          snapshots = Maybe.Present(SnapshotSource(snapshots)(using domain.viewCodecV1))
        )
        fallbackView <- Projections.projectStream(
          store = store,
          streamId = sid1,
          view = balanceView,
          snapshots = Maybe.Present(SnapshotSource(snapshots)(using domain.viewCodecV2))
        )
        _ = ca.check(fullView == BalanceView(200, 10), s"full Live view mismatch: $fullView")
        _ = ca.check(
          snapView == fullView,
          s"snapshot Live view $snapView must equal full view $fullView"
        )
        _ = ca.check(
          fallbackView == fullView,
          s"SchemaVersion mismatch Live view $fallbackView must fall back to full view $fullView"
        )
      yield ()
    }

  /** Executes all seven shared `EventStore`, `CheckpointStore`, and `SnapshotStore` conformance
    * checks sequentially against `harness`, creating a fresh isolated fixture for each check.
    */
  def runAllConformanceChecks[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- checkOptimisticConcurrency(harness)
      _ <- checkStreamOrderingAndPagination(harness)
      _ <- checkIdempotentRetryAndDuplicateIds(harness)
      _ <- checkReadAllOrderingAndFiltering(harness)
      _ <- checkReadTimeUpcasting(harness)
      _ <- checkCheckpointAndCatchUp(harness)
      _ <- checkSnapshotAndReloadEquivalence(harness)
    yield ()
  private def semanticPayloadEquals(a: Payload, b: Payload): Boolean =
    (a, b) match
      case (Payload.Json(ja), Payload.Json(jb))             => semanticJsonEquals(ja, jb)
      case (Payload.Binary(ba, ca), Payload.Binary(bb, cb)) => ba == bb && ca == cb
      case _                                                => false

  private def semanticSnapshotEquals(a: Snapshot, b: Snapshot): Boolean =
    a.streamId == b.streamId &&
      a.streamVersion == b.streamVersion &&
      a.schemaVersion == b.schemaVersion &&
      a.recordedAt == b.recordedAt &&
      semanticPayloadEquals(a.payload, b.payload)

  /** Compares two `Structure.Value` JSON trees according to RFC 8259 semantics: `Record` object
    * members compare independent of key insertion order (so `JSONB` backends such as PostgreSQL
    * that canonicalize object key order round-trip losslessly), while `Sequence` order and exact
    * primitive/numeric variants (`Integer`, `Decimal`, `BigNum`, `Str`, `Bool`, `Null`) compare
    * strictly.
    */
  private def semanticJsonEquals(a: Structure.Value, b: Structure.Value): Boolean =
    @scala.annotation.tailrec
    def loop(pairs: List[(Structure.Value, Structure.Value)]): Boolean =
      pairs match
        case Nil                  => true
        case (left, right) :: rem =>
          (left, right) match
            case (Structure.Value.Record(fa), Structure.Value.Record(fb)) =>
              if fa.length != fb.length then false
              else
                val sortedA = fa.sortBy(_._1)
                val sortedB = fb.sortBy(_._1)
                if sortedA.map(_._1) != sortedB.map(_._1) then false
                else
                  val childPairs =
                    sortedA.zip(sortedB).map { case ((_, va), (_, vb)) => (va, vb) }.toList
                  loop(childPairs ::: rem)
            case (Structure.Value.Sequence(sa), Structure.Value.Sequence(sb)) =>
              if sa.length != sb.length then false
              else loop(sa.zip(sb).toList ::: rem)
            case (x, y) =>
              if x == y then loop(rem) else false
    loop(List((a, b)))

end ConformanceChecks
