package moonrockz.eventing.conformance

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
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

  private val openedType = mustEventType("account.opened.v1")
  private val depositedV1Type = mustEventType("account.deposited.v1")
  private val depositedV2Type = mustEventType("account.deposited.v2")
  private val withdrawnType = mustEventType("account.withdrawn.v1")
  private val closedType = mustEventType("account.closed.v1")

  private val bankDecider: Decider[BankCommand, BankState, BankEvent, BankRejection] =
    Decider(
      initial = BankState.Empty,
      decide = (cmd, state) =>
        (cmd, state) match
          case (BankCommand.Open(amt), BankState.Empty) =>
            Right(Chunk(BankEvent.Opened(amt)))
          case (BankCommand.Open(_), _) =>
            Left(BankRejection.AlreadyOpen)
          case (BankCommand.Deposit(amt), BankState.Open(_)) =>
            Right(Chunk(BankEvent.Deposited(amt, "USD")))
          case (BankCommand.Deposit(_), _) =>
            Left(BankRejection.NotOpen)
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) if amt <= bal =>
            Right(Chunk(BankEvent.Withdrawn(amt)))
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) =>
            Left(BankRejection.InsufficientFunds(bal, amt))
          case (BankCommand.Withdraw(_), _) =>
            Left(BankRejection.NotOpen)
          case (BankCommand.Close, BankState.Open(_)) =>
            Right(Chunk(BankEvent.Closed))
          case (BankCommand.Close, BankState.Closed(_)) =>
            Right(Chunk.empty)
          case (BankCommand.Close, BankState.Empty) =>
            Left(BankRejection.NotOpen),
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

  private given EventCodec[BankEvent] = EventCodec.instance(
    encode = {
      case BankEvent.Opened(amt) =>
        Right(
          EncodedEvent(
            openedType,
            payload = Payload.Json(
              Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amt.toLong)))
            )
          )
        )
      case BankEvent.Deposited(amt, currency) =>
        Right(
          EncodedEvent(
            depositedV2Type,
            schemaVersion = mustSchemaVersion(2),
            payload = Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount" -> Structure.Value.Integer(amt.toLong),
                  "currency" -> Structure.Value.Str(currency)
                )
              )
            )
          )
        )
      case BankEvent.Withdrawn(amt) =>
        Right(
          EncodedEvent(
            withdrawnType,
            payload = Payload.Json(
              Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amt.toLong)))
            )
          )
        )
      case BankEvent.Closed =>
        Right(EncodedEvent(closedType, payload = Payload.Json(Structure.Value.Record(Chunk.empty))))
    },
    decode = (et, payload) =>
      (et, payload) match
        case (t, Payload.Json(Structure.Value.Record(fields))) if t == openedType =>
          fields
            .collectFirst { case ("amount", Structure.Value.Integer(v)) =>
              BankEvent.Opened(v.toInt)
            }
            .toRight(CodecError.MalformedPayload(t, "missing amount"))
        case (t, Payload.Json(Structure.Value.Record(fields))) if t == depositedV2Type =>
          val amtOpt = fields.collectFirst { case ("amount", Structure.Value.Integer(v)) =>
            v.toInt
          }
          val curOpt = fields.collectFirst { case ("currency", Structure.Value.Str(c)) => c }
          (amtOpt, curOpt) match
            case (Some(a), Some(c)) => Right(BankEvent.Deposited(a, c))
            case _ => Left(CodecError.MalformedPayload(t, "missing deposit fields"))
        case (t, Payload.Json(Structure.Value.Record(fields))) if t == withdrawnType =>
          fields
            .collectFirst { case ("amount", Structure.Value.Integer(v)) =>
              BankEvent.Withdrawn(v.toInt)
            }
            .toRight(CodecError.MalformedPayload(t, "missing amount"))
        case (t, Payload.Json(_)) if t == closedType =>
          Right(BankEvent.Closed)
        case (t, _) =>
          Left(CodecError.UnknownEventType(t))
  )

  private val depositV1ToV2Upcaster: Upcaster =
    Upcaster.forEventType(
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
              .toRight(CodecError.UpcastFailed(depositedV1Type, "missing v1 amount"))
          case _ =>
            Left(CodecError.UpcastFailed(depositedV1Type, "expected JSON record"))
    )

  private def bankStateSnapshotCodec(schemaVer: SchemaVersion): SnapshotCodec[BankState] =
    SnapshotCodec.instance[BankState](schemaVersion = schemaVer)(
      encode = {
        case BankState.Empty =>
          Right(Payload.Json(Structure.Value.Record(Chunk("kind" -> Structure.Value.Str("empty")))))
        case BankState.Open(b) =>
          Right(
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
          Right(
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
            case Some("empty") => Right(BankState.Empty)
            case Some("open")  =>
              fields
                .collectFirst { case ("balance", Structure.Value.Integer(b)) =>
                  BankState.Open(b.toInt)
                }
                .toRight(CodecError.MalformedPayload(openedType, "missing open balance"))
            case Some("closed") =>
              fields
                .collectFirst { case ("balance", Structure.Value.Integer(b)) =>
                  BankState.Closed(b.toInt)
                }
                .toRight(CodecError.MalformedPayload(openedType, "missing closed balance"))
            case _ =>
              Left(CodecError.MalformedPayload(openedType, "unknown snapshot kind"))
        case _ =>
          Left(CodecError.MalformedPayload(openedType, "expected JSON record"))
      }
    )

  private def balanceViewSnapshotCodec(schemaVer: SchemaVersion): SnapshotCodec[BalanceView] =
    SnapshotCodec.instance[BalanceView](schemaVersion = schemaVer)(
      encode = v =>
        Right(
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
          val bOpt = fields.collectFirst { case ("balance", Structure.Value.Integer(b)) => b.toInt }
          val cOpt = fields.collectFirst { case ("eventCount", Structure.Value.Integer(c)) =>
            c.toInt
          }
          (bOpt, cOpt) match
            case (Some(b), Some(c)) => Right(BalanceView(b, c))
            case _ => Left(CodecError.MalformedPayload(openedType, "missing view fields"))
        case _ =>
          Left(CodecError.MalformedPayload(openedType, "expected JSON record"))
      }
    )

  private def mustStreamId(raw: String): StreamId =
    StreamId.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamType(raw: String): StreamType =
    StreamType.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventType(raw: String): EventType =
    EventType.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustProjection(raw: String): ProjectionName =
    ProjectionName.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustContentType(raw: String): ContentType =
    ContentType.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustCorrelationId(raw: String): CorrelationId =
    CorrelationId.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustCausationId(raw: String): CausationId =
    CausationId.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustGlobalPosition(raw: Long): GlobalPosition =
    GlobalPosition.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustSchemaVersion(raw: Int): SchemaVersion =
    SchemaVersion.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def mustBatchSize(raw: Int): BatchSize =
    BatchSize.parse(raw).fold(e => throw new AssertionError(e.toString), identity)

  private def sampleJsonEvent(
      id: String,
      eventType: String = "sample.recorded.v1",
      n: Long = 1L,
      metadata: EventMetadata = EventMetadata.empty
  ): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType(eventType),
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
      val sid = mustStreamId("conf-occ-1")
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")
      val untypedSid = mustStreamId("conf-occ-untyped")

      for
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
        existsAbsentRes <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.StreamExists, Chunk(sampleJsonEvent("occ-absent")))
        )
        _ = ca.check(
          existsAbsentRes == Result.Failure(
            EventStoreError.ConcurrencyConflict(sid, ExpectedVersion.StreamExists, Maybe.empty)
          ),
          s"StreamExists on absent stream must conflict, got $existsAbsentRes"
        )

        // NoStream appends 2 events atomically -> version 2
        res1 <- store.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk(sampleJsonEvent("occ-1", n = 1L), sampleJsonEvent("occ-2", n = 2L)),
          Maybe.Present(accType)
        )
        _ = ca.check(
          res1.nextExpectedVersion == Maybe.Present(mustStreamVersion(2L)) &&
            res1.recordedEvents
              .map(_.streamVersion) == Chunk(StreamVersion.first, mustStreamVersion(2L)),
          s"NoStream batch must assign versions 1..2, got $res1"
        )

        // Second NoStream with new IDs conflicts without writing
        noStreamConflict <- Abort.run[EventStoreError](
          store.append(sid, ExpectedVersion.NoStream, Chunk(sampleJsonEvent("occ-dup-no-stream")))
        )
        _ = ca.check(
          noStreamConflict == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.NoStream,
              Maybe.Present(mustStreamVersion(2L))
            )
          ),
          s"second NoStream must conflict, got $noStreamConflict"
        )

        // Exact(1) mismatch rejects 2-event batch atomically
        exactMismatch <- Abort.run[EventStoreError](
          store.append(
            sid,
            ExpectedVersion.Exact(StreamVersion.first),
            Chunk(sampleJsonEvent("occ-bad-1"), sampleJsonEvent("occ-bad-2"))
          )
        )
        _ = ca.check(
          exactMismatch == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.Exact(StreamVersion.first),
              Maybe.Present(mustStreamVersion(2L))
            )
          ),
          s"Exact(1) mismatch must conflict, got $exactMismatch"
        )
        vStill2 <- store.streamVersion(sid)
        _ = ca.check(
          vStill2 == Maybe.Present(mustStreamVersion(2L)),
          s"stream must remain at v2, got $vStill2"
        )

        // Exact(2) without streamType preserves existing StreamType
        res2 <- store.append(
          sid,
          ExpectedVersion.Exact(mustStreamVersion(2L)),
          Chunk(sampleJsonEvent("occ-3", n = 3L))
        )
        _ = ca.check(
          res2.nextExpectedVersion == Maybe.Present(mustStreamVersion(3L)) &&
            res2.recordedEvents.headOption.map(_.streamType).contains(Maybe.Present(accType)),
          s"omitting streamType must preserve existing StreamType, got $res2"
        )

        // Mismatched StreamType fails with InvalidStream
        wrongTypeRes <- Abort.run[EventStoreError](
          store.append(
            sid,
            ExpectedVersion.Exact(mustStreamVersion(3L)),
            Chunk(sampleJsonEvent("occ-wrong-type")),
            Maybe.Present(ordType)
          )
        )
        _ = ca.check(
          wrongTypeRes match
            case Result.Failure(EventStoreError.InvalidStream(s, _)) if s == sid => true
            case _                                                               => false,
          s"mismatched StreamType must fail with InvalidStream, got $wrongTypeRes"
        )

        // StreamExists and Any succeed on existing stream
        res3 <- store.append(
          sid,
          ExpectedVersion.StreamExists,
          Chunk(sampleJsonEvent("occ-4", n = 4L)),
          Maybe.Present(accType)
        )
        _ = ca.check(
          res3.nextExpectedVersion == Maybe.Present(mustStreamVersion(4L)),
          s"StreamExists failed: $res3"
        )

        res4 <- store.append(sid, ExpectedVersion.Any, Chunk(sampleJsonEvent("occ-5", n = 5L)))
        _ = ca.check(
          res4.nextExpectedVersion == Maybe.Present(mustStreamVersion(5L)),
          s"Any failed: $res4"
        )

        // Untyped stream rejects later StreamType
        _ <- store.append(untypedSid, ExpectedVersion.Any, Chunk(sampleJsonEvent("occ-u1")))
        untypedWrong <- Abort.run[EventStoreError](
          store.append(
            untypedSid,
            ExpectedVersion.Exact(StreamVersion.first),
            Chunk(sampleJsonEvent("occ-u2")),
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
    * deterministic `EventClock` timestamping, and lossless JSON/Binary payload and `EventMetadata`
    * round-trips.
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
      val sid = mustStreamId("conf-order-1")
      val meta = EventMetadata.empty
        .withCorrelationId(Maybe.Present(mustCorrelationId("corr-1")))
        .withCausationId(Maybe.Present(mustCausationId("cause-1")))
        .withCustom("tenant", "acme")
        .withCustom("region", "us")

      val richJson = Payload.Json(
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
      val binPayload = Payload.Binary(
        bytes = Chunk[Byte](0, 1, 127, -128, -1),
        contentType = mustContentType("application/octet-stream")
      )

      def readForwardPages(
          cursor: Maybe[StreamVersion],
          acc: Chunk[StoredEvent[Payload]]
      ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
        val opts = ReadStreamOptions.default
          .withFromVersion(cursor)
          .withBatchSize(Maybe.Present(mustBatchSize(2)))
        store.readStream(sid, opts).flatMap { page =>
          if page.isEmpty then acc
          else
            val nextAcc = acc ++ page
            if page.size < 2 then nextAcc
            else
              page.lastOption.map(_.streamVersion.next) match
                case Some(Right(nextVer)) => readForwardPages(Maybe.Present(nextVer), nextAcc)
                case _                    => nextAcc
        }

      def readBackwardPages(
          cursor: Maybe[StreamVersion],
          acc: Chunk[StoredEvent[Payload]]
      ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
        val opts = ReadStreamOptions.default
          .withDirection(ReadDirection.Backward)
          .withFromVersion(cursor)
          .withBatchSize(Maybe.Present(mustBatchSize(2)))
        store.readStream(sid, opts).flatMap { page =>
          if page.isEmpty then acc
          else
            val nextAcc = acc ++ page
            val oldest = page.lastOption.map(_.streamVersion.toLong).getOrElse(1L)
            if page.size < 2 || oldest <= 1L then nextAcc
            else readBackwardPages(Maybe.Present(mustStreamVersion(oldest - 1L)), nextAcc)
        }

      for
        t0 <- clock.now
        _ <- store.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk(
            ProposedEvent(
              mustEventId("ord-1"),
              mustEventType("ord.json.v1"),
              payload = richJson,
              metadata = meta
            ),
            ProposedEvent(mustEventId("ord-2"), mustEventType("ord.bin.v1"), payload = binPayload)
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
        _ <- store.append(
          sid,
          ExpectedVersion.Exact(mustStreamVersion(2L)),
          Chunk(
            sampleJsonEvent("ord-3", n = 3L),
            sampleJsonEvent("ord-4", n = 4L),
            sampleJsonEvent("ord-5", n = 5L)
          )
        )
        fullForward <- store.readStream(sid)
        pagedForward <- readForwardPages(Maybe.empty, Chunk.empty)
        fromV3 <- store.readStream(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(mustStreamVersion(3L)))
        )
        pastTip <- store.readStream(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(mustStreamVersion(99L)))
        )
        fullBackward <- store.readStream(
          sid,
          ReadStreamOptions.default.withDirection(ReadDirection.Backward)
        )
        backFromV3 <- store.readStream(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(mustStreamVersion(3L)))
        )
        backPastTip <- store.readStream(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(mustStreamVersion(99L)))
        )
        pagedBackward <- readBackwardPages(Maybe.empty, Chunk.empty)
      yield
        ca.check(fullForward.size == 5, s"expected 5 events, got ${fullForward.size}")
        ca.check(
          fullForward.map(_.streamVersion.toLong) == Chunk(1L, 2L, 3L, 4L, 5L),
          s"expected versions 1..5, got ${fullForward.map(_.streamVersion.toLong)}"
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
          fullForward.headOption.map(_.data).contains(richJson),
          "rich JSON payload must round-trip losslessly"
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
          pagedForward == fullForward,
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
          pagedBackward == fullBackward,
          "backward pagination must match unbounded backward read"
        )
    }

  /** Conformance check 3: Idempotent `EventId` append retry (at `NoStream` and `Exact(v)`, even
    * after later appends, strict prefix, and cross-batch slice) and atomic
    * `EventStoreError.DuplicateEventId` rejection (including stale-version precedence and
    * `Any`/`StreamExists` non-eligibility).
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
      val sid = mustStreamId("conf-idem-1")
      val otherSid = mustStreamId("conf-idem-2")
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")

      val e1 = sampleJsonEvent("idem-1", n = 1L)
      val e2 = sampleJsonEvent("idem-2", n = 2L)
      val e3 = sampleJsonEvent("idem-3", n = 3L)
      val e4 = sampleJsonEvent("idem-4", n = 4L)
      val e5 = sampleJsonEvent("idem-5", n = 5L)

      for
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
        second <- store.append(sid, ExpectedVersion.Exact(mustStreamVersion(2L)), Chunk(e3, e4))
        _ <- store.append(sid, ExpectedVersion.Exact(mustStreamVersion(4L)), Chunk(e5))

        // Retry [e3, e4] at Exact(2) AFTER e5 was appended still succeeds idempotently
        retry2 <- store.append(sid, ExpectedVersion.Exact(mustStreamVersion(2L)), Chunk(e3, e4))
        _ = ca.check(
          retry2 == second,
          s"idempotent retry after later appends must match original slice, got $retry2"
        )

        // Slice spanning two separate commits ([e2, e3] at Exact(1)) returns stored slice 2..3
        crossBatchRetry <- store.append(
          sid,
          ExpectedVersion.Exact(StreamVersion.first),
          Chunk(e2, e3)
        )
        _ = ca.check(
          crossBatchRetry.nextExpectedVersion == Maybe.Present(mustStreamVersion(3L)) &&
            crossBatchRetry.recordedEvents.map(_.eventId) == Chunk(e2.eventId, e3.eventId),
          s"cross-batch positional retry must return stored slice [e2, e3], got $crossBatchRetry"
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
          store.append(otherSid, ExpectedVersion.NoStream, Chunk(sampleJsonEvent("idem-fresh"), e1))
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
    * exclusive `afterPosition` cursor pagination, and `StreamType` category filtering across
    * interleaved typed and untyped streams.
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
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")
      val sA = mustStreamId("all-acc-1")
      val sB = mustStreamId("all-ord-1")
      val sC = mustStreamId("all-untyped-1")

      def paginateAll(
          after: Maybe[GlobalPosition],
          filter: Maybe[StreamType],
          acc: Chunk[StoredEvent[Payload]]
      ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
        val opts = ReadAllOptions.default
          .withAfterPosition(after)
          .withStreamType(filter)
          .withBatchSize(Maybe.Present(mustBatchSize(2)))
        store.readAll(opts).flatMap { page =>
          if page.isEmpty then acc
          else
            val nextAcc = acc ++ page
            if page.size < 2 then nextAcc
            else
              page.lastOption.map(_.globalPosition) match
                case Some(pos) => paginateAll(Maybe.Present(pos), filter, nextAcc)
                case None      => nextAcc
        }

      for
        _ <- store.append(
          sA,
          ExpectedVersion.NoStream,
          Chunk(sampleJsonEvent("ga-1")),
          Maybe.Present(accType)
        )
        _ <- store.append(
          sB,
          ExpectedVersion.NoStream,
          Chunk(sampleJsonEvent("go-1")),
          Maybe.Present(ordType)
        )
        _ <- store.append(sC, ExpectedVersion.NoStream, Chunk(sampleJsonEvent("gu-1")))
        _ <- store.append(
          sA,
          ExpectedVersion.Exact(StreamVersion.first),
          Chunk(sampleJsonEvent("ga-2"), sampleJsonEvent("ga-3"))
        )
        _ <- store.append(
          sB,
          ExpectedVersion.Exact(StreamVersion.first),
          Chunk(sampleJsonEvent("go-2"))
        )
        all <- store.readAll()
        pagedAll <- paginateAll(Maybe.empty, Maybe.empty, Chunk.empty)
        accOnly <- store.readAll(ReadAllOptions.default.withStreamType(Maybe.Present(accType)))
        pagedAcc <- paginateAll(Maybe.empty, Maybe.Present(accType), Chunk.empty)
        pastEnd <- store.readAll(
          ReadAllOptions.default.withAfterPosition(Maybe.Present(mustGlobalPosition(999L)))
        )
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
        ca.check(pagedAll == all, "paginated readAll must equal unbounded readAll")
        ca.check(
          accOnly.map(_.eventId.value) == Chunk("ga-1", "ga-2", "ga-3"),
          s"account filter mismatch: ${accOnly.map(_.eventId.value)}"
        )
        ca.check(
          pagedAcc == accOnly,
          "filtered paginated readAll must equal filtered unbounded readAll"
        )
        ca.check(pastEnd.isEmpty, "readAll past tip must be empty")
    }

  /** Conformance check 5: Read-time `Upcaster` schema evolution upgrades historical events during
    * decoding and Live projection without mutating the persisted event log.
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
      val sid = mustStreamId("conf-upcast-1")
      val v1Deposit = ProposedEvent(
        eventId = mustEventId("up-2"),
        eventType = depositedV1Type,
        payload = Payload.Json(
          Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L)))
        )
      )
      val openEncoded = summon[EventCodec[BankEvent]]
        .encode(BankEvent.Opened(100))
        .fold(e => throw new AssertionError(e.toString), identity)
        .toProposedEvent(mustEventId("up-1"))

      for
        _ <- store.append(sid, ExpectedVersion.NoStream, Chunk(openEncoded, v1Deposit))
        projected <- Projections.projectStream(
          store = store,
          streamId = sid,
          view = balanceView,
          upcaster = Maybe.Present(depositV1ToV2Upcaster)
        )
        raw <- store.readStream(sid)
      yield
        ca.check(
          projected == BalanceView(600, 2),
          s"expected projected balance 600 across 2 events, got $projected"
        )
        ca.check(
          raw.drop(1).headOption.map(_.eventType).contains(depositedV1Type),
          "stored historical event must remain account.deposited.v1"
        )
    }

  /** Conformance check 6: `CheckpointStore` persistence and isolation, plus `CatchUpRunner`
    * incremental pagination, category filtering, restart resumption without duplicate delivery, and
    * checkpoint preservation when a handler fails midway.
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
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")
      val projA = mustProjection("conf-proj-a")
      val projB = mustProjection("conf-proj-b")
      val sAcc = mustStreamId("conf-cu-acc")
      val sOrd = mustStreamId("conf-cu-ord")
      val codec = summon[EventCodec[BankEvent]]

      def mkBankProposed(id: String, evt: BankEvent): ProposedEvent =
        codec
          .encode(evt)
          .fold(e => throw new AssertionError(e.toString), identity)
          .toProposedEvent(mustEventId(id))

      for
        cpInit <- checkpoints.load(projA)
        _ = ca.check(cpInit == Maybe.empty, "unknown projection must load empty checkpoint")
        _ <- checkpoints.save(projB, mustGlobalPosition(99L))
        cpB <- checkpoints.load(projB)
        cpAStillEmpty <- checkpoints.load(projA)
        _ = ca.check(
          cpB == Maybe.Present(mustGlobalPosition(99L)),
          "projB checkpoint must round-trip"
        )
        _ = ca.check(cpAStillEmpty == Maybe.empty, "projA must stay isolated from projB")

        _ <- store.append(
          sAcc,
          ExpectedVersion.NoStream,
          Chunk(
            mkBankProposed("cu-1", BankEvent.Opened(100)),
            mkBankProposed("cu-2", BankEvent.Deposited(25, "USD")),
            mkBankProposed("cu-3", BankEvent.Deposited(25, "USD"))
          ),
          Maybe.Present(accType)
        )
        _ <- store.append(
          sOrd,
          ExpectedVersion.NoStream,
          Chunk(sampleJsonEvent("cu-ord-1")),
          Maybe.Present(ordType)
        )

        delivered <- AtomicRef.init(Chunk.empty[GlobalPosition])
        failOnPos <- AtomicRef.init(Maybe.empty[GlobalPosition])
        handler = ProjectionHandler[BankEvent] { batch =>
          failOnPos.get.flatMap { badPos =>
            if badPos.fold(false)(p => batch.exists(_.globalPosition == p)) then
              Abort.fail(EventStoreError.StorageError("simulated handler failure"))
            else delivered.updateAndGet(_ ++ batch.map(_.globalPosition)).unit
          }
        }
        runner = CatchUpRunner[BankEvent](
          store = store,
          checkpoints = checkpoints,
          projectionName = projA,
          batchSize = mustBatchSize(2),
          handler = handler,
          streamType = Maybe.Present(accType)
        )
        sum1 <- runner.catchUpAll
        cp1 <- checkpoints.load(projA)
        _ = ca.check(
          sum1.eventsProcessed == 3,
          s"first catchUpAll must process 3 account events, got $sum1"
        )
        _ = ca.check(
          cp1 == Maybe.Present(mustGlobalPosition(3L)),
          s"checkpoint after first run must be 3, got $cp1"
        )

        // Append 2 more account events; fail handler on position 6 -> checkpoint stays at 3
        _ <- store.append(
          sAcc,
          ExpectedVersion.Exact(mustStreamVersion(3L)),
          Chunk(
            mkBankProposed("cu-4", BankEvent.Deposited(10, "USD")),
            mkBankProposed("cu-5", BankEvent.Deposited(40, "USD"))
          )
        )
        _ <- failOnPos.set(Maybe.Present(mustGlobalPosition(6L)))
        failRun <- Abort.run[EventStoreError](runner.catchUpAll)
        cpAfterFail <- checkpoints.load(projA)
        _ = ca.check(failRun.isFailure, "failed handler batch must abort catchUpAll")
        _ = ca.check(
          cpAfterFail == Maybe.Present(mustGlobalPosition(3L)),
          s"failed batch must preserve checkpoint 3, got $cpAfterFail"
        )

        // Clear failure and resume -> processes only positions 5 and 6
        _ <- failOnPos.set(Maybe.empty)
        sum2 <- runner.catchUpAll
        cp2 <- checkpoints.load(projA)
        allDelivered <- delivered.get
        _ = ca.check(
          sum2 == CatchUpSummary(2, Maybe.Present(mustGlobalPosition(6L))),
          s"second catchUpAll mismatch: $sum2"
        )
        _ = ca.check(
          cp2 == Maybe.Present(mustGlobalPosition(6L)),
          s"final checkpoint must be 6, got $cp2"
        )
        _ = ca.check(
          allDelivered.map(_.toLong) == Chunk(1L, 2L, 3L, 5L, 6L),
          s"delivered positions must have no duplicates or order events: ${allDelivered.map(_.toLong)}"
        )
      yield ()
    }

  /** Conformance check 7: `SnapshotStore` persistence, overwrite, and stream isolation, plus
    * `DeciderRunner` and `Projections.projectStream` reload equivalence (including snapshot tail
    * folding, `SchemaVersion` mismatch fallback, and `NoOp`/`Rejected` append skipping).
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
      val sid1 = mustStreamId("conf-snap-1")
      val sid2 = mustStreamId("conf-snap-2")
      given SnapshotCodec[BankState] = bankStateSnapshotCodec(SchemaVersion.first)
      val viewCodec = balanceViewSnapshotCodec(SchemaVersion.first)
      val v2StateCodec = bankStateSnapshotCodec(mustSchemaVersion(2))
      val codec = summon[EventCodec[BankEvent]]

      def mkBankProposed(id: String, evt: BankEvent): ProposedEvent =
        codec
          .encode(evt)
          .fold(e => throw new AssertionError(e.toString), identity)
          .toProposedEvent(mustEventId(id))

      for
        // SnapshotStore isolation & overwrite
        emptySnap <- snapshots.load(sid1)
        _ = ca.check(emptySnap == Maybe.empty, "absent stream snapshot must load empty")
        now <- clock.now
        snap1 = summon[SnapshotCodec[BankState]]
          .encodeSnapshot(sid1, mustStreamVersion(2L), BankState.Open(110), now)
          .fold(e => throw new AssertionError(e.toString), identity)
        snap2 = summon[SnapshotCodec[BankState]]
          .encodeSnapshot(sid2, mustStreamVersion(1L), BankState.Open(999), now)
          .fold(e => throw new AssertionError(e.toString), identity)
        _ <- snapshots.save(snap1)
        _ <- snapshots.save(snap2)
        loaded1 <- snapshots.load(sid1)
        loaded2 <- snapshots.load(sid2)
        _ = ca.check(loaded1 == Maybe.Present(snap1), "sid1 snapshot must round-trip")
        _ = ca.check(loaded2 == Maybe.Present(snap2), "sid2 snapshot must stay isolated")

        // Seed 8 events on sid1: Opened(100) + 7 * Deposited(10) = 170
        seedEvents = Chunk(mkBankProposed("sn-1", BankEvent.Opened(100))) ++
          Chunk.from((2 to 8).map(i => mkBankProposed(s"sn-$i", BankEvent.Deposited(10, "USD"))))
        _ <- store.append(sid1, ExpectedVersion.NoStream, seedEvents)

        // Overwrite snapshot at version 5 (balance 140)
        snapAt5 = summon[SnapshotCodec[BankState]]
          .encodeSnapshot(sid1, mustStreamVersion(5L), BankState.Open(140), now)
          .fold(e => throw new AssertionError(e.toString), identity)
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
        _ = ca.check(
          verAfterRej == Maybe.Present(mustStreamVersion(8L)),
          "rejection must not append"
        )

        // Accepted deposit 30 -> 200 (version 9), matching full replay
        accOut <- runnerWithSnap.execute(sid1, BankCommand.Deposit(30))
        _ = ca.check(
          accOut.state == Maybe.Present(BankState.Open(200)),
          s"expected Open(200), got $accOut"
        )

        // SchemaVersion v2 mismatch falls back to full replay cleanly
        runnerV2Fallback = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen.idGenerator,
          snapshots =
            Maybe.Present(SnapshotConfig.readOnly[BankState](snapshots)(using v2StateCodec))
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
        _ = ca.check(verAfterNoOp == Maybe.Present(mustStreamVersion(10L)), "NoOp must skip append")

        // Live projection with and without snapshot produces identical BalanceView(200, 10)
        viewSnapAt5 = viewCodec
          .encodeSnapshot(sid1, mustStreamVersion(5L), BalanceView(140, 5), now)
          .fold(e => throw new AssertionError(e.toString), identity)
        _ <- snapshots.save(viewSnapAt5)
        fullView <- Projections.projectStream(store, sid1, balanceView)
        snapView <- Projections.projectStream(
          store = store,
          streamId = sid1,
          view = balanceView,
          snapshots = Maybe.Present(SnapshotSource(snapshots)(using viewCodec))
        )
        _ = ca.check(fullView == BalanceView(200, 10), s"full Live view mismatch: $fullView")
        _ = ca.check(
          snapView == fullView,
          s"snapshot Live view $snapView must equal full view $fullView"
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
end ConformanceChecks
