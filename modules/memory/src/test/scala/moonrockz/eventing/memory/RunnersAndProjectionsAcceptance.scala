package moonrockz.eventing.memory

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock
import moonrockz.eventing.testing.SequentialIdGenerator

/** Port of all 9 scenarios from `tests/core-acceptance/features/runners_and_projections.feature`.
  */
class RunnersAndProjectionsAcceptance extends Test[Any]:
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

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamType(raw: String): StreamType =
    StreamType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustProjection(raw: String): ProjectionName =
    ProjectionName
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustGlobalPosition(raw: Long): GlobalPosition =
    GlobalPosition
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustBatchSize(raw: Int): BatchSize =
    BatchSize
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustRetryPolicy(maxAttempts: Int): RetryPolicy =
    RetryPolicy
      .parse(maxAttempts)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val openedType = mustEventType("account.opened.v1")
  private val depositedV1Type = mustEventType("account.deposited.v1")
  private val depositedV2Type = mustEventType("account.deposited.v2")
  private val withdrawnType = mustEventType("account.withdrawn.v1")
  private val closedType = mustEventType("account.closed.v1")
  private val schemaV2 =
    SchemaVersion.first.next
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val bankDecider: Decider[BankCommand, BankState, BankEvent, BankRejection] =
    Decider(
      initial = BankState.Empty,
      decide = (cmd, state) =>
        (cmd, state) match
          case (BankCommand.Open(amt), BankState.Empty) =>
            Result.succeed(Chunk(BankEvent.Opened(amt)))
          case (BankCommand.Open(_), _) => Result.fail(BankRejection.AlreadyOpen)
          case (BankCommand.Deposit(amt), BankState.Open(_)) =>
            Result.succeed(Chunk(BankEvent.Deposited(amt, "USD")))
          case (BankCommand.Deposit(_), _) => Result.fail(BankRejection.NotOpen)
          case (BankCommand.Withdraw(amt), BankState.Open(b)) if amt <= b =>
            Result.succeed(Chunk(BankEvent.Withdrawn(amt)))
          case (BankCommand.Withdraw(amt), BankState.Open(b)) =>
            Result.fail(BankRejection.InsufficientFunds(b, amt))
          case (BankCommand.Withdraw(_), _)             => Result.fail(BankRejection.NotOpen)
          case (BankCommand.Close, BankState.Open(_))   => Result.succeed(Chunk(BankEvent.Closed))
          case (BankCommand.Close, BankState.Closed(_)) => Result.succeed(Chunk.empty)
          case (BankCommand.Close, BankState.Empty)     => Result.fail(BankRejection.NotOpen),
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
      evolve = (v, evt) =>
        evt match
          case BankEvent.Opened(amt)       => BalanceView(amt, v.eventCount + 1)
          case BankEvent.Deposited(amt, _) => BalanceView(v.balance + amt, v.eventCount + 1)
          case BankEvent.Withdrawn(amt)    => BalanceView(v.balance - amt, v.eventCount + 1)
          case BankEvent.Closed            => BalanceView(v.balance, v.eventCount + 1)
    )

  private given bankCodec: EventCodec[BankEvent] = EventCodec.instance(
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
      case BankEvent.Deposited(amt, cur) =>
        Result.succeed(
          EncodedEvent(
            depositedV2Type,
            schemaVersion = schemaV2,
            payload = Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "amount" -> Structure.Value.Integer(amt.toLong),
                  "currency" -> Structure.Value.Str(cur)
                )
              )
            )
          )
        )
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
        case (t, Payload.Json(Structure.Value.Record(fs))) if t == openedType =>
          fs.collectFirst { case ("amount", Structure.Value.Integer(a)) =>
            BankEvent.Opened(a.toInt)
          } match
            case Some(v) => Result.succeed(v)
            case None    => Result.fail(CodecError.MalformedPayload(t, "missing amount"))
        case (t, Payload.Json(Structure.Value.Record(fs))) if t == depositedV2Type =>
          val a = fs.collectFirst { case ("amount", Structure.Value.Integer(v)) => v.toInt }
          val c = fs.collectFirst { case ("currency", Structure.Value.Str(s)) => s }
          (a, c) match
            case (Some(amt), Some(cur)) => Result.succeed(BankEvent.Deposited(amt, cur))
            case _ => Result.fail(CodecError.MalformedPayload(t, "missing deposit fields"))
        case (t, Payload.Json(Structure.Value.Record(fs))) if t == withdrawnType =>
          fs.collectFirst { case ("amount", Structure.Value.Integer(a)) =>
            BankEvent.Withdrawn(a.toInt)
          } match
            case Some(v) => Result.succeed(v)
            case None    => Result.fail(CodecError.MalformedPayload(t, "missing amount"))
        case (t, Payload.Json(_)) if t == closedType => Result.succeed(BankEvent.Closed)
        case (t, _)                                  => Result.fail(CodecError.UnknownEventType(t))
  )

  private val depositV1Upcaster: Upcaster =
    Upcaster.forEventType(
      depositedV1Type,
      {
        case Payload.Json(Structure.Value.Record(fs)) =>
          fs.collectFirst { case ("amount", Structure.Value.Integer(a)) =>
            (
              depositedV2Type,
              Payload.Json(
                Structure.Value.Record(
                  Chunk(
                    "amount" -> Structure.Value.Integer(a),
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

  private given stateSnapCodec: SnapshotCodec[BankState] =
    SnapshotCodec.instance[BankState](SchemaVersion.first)(
      encode = {
        case BankState.Empty =>
          Result.succeed(
            Payload.Json(Structure.Value.Record(Chunk("k" -> Structure.Value.Str("empty"))))
          )
        case BankState.Open(b) =>
          Result.succeed(
            Payload.Json(
              Structure.Value.Record(
                Chunk("k" -> Structure.Value.Str("open"), "b" -> Structure.Value.Integer(b.toLong))
              )
            )
          )
        case BankState.Closed(b) =>
          Result.succeed(
            Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "k" -> Structure.Value.Str("closed"),
                  "b" -> Structure.Value.Integer(b.toLong)
                )
              )
            )
          )
      },
      decode = {
        case Payload.Json(Structure.Value.Record(fs)) =>
          fs.collectFirst { case ("k", Structure.Value.Str(k)) => k } match
            case Some("empty") => Result.succeed(BankState.Empty)
            case Some("open")  =>
              fs.collectFirst { case ("b", Structure.Value.Integer(b)) =>
                BankState.Open(b.toInt)
              } match
                case Some(v) => Result.succeed(v)
                case None    => Result.fail(CodecError.MalformedPayload(openedType, "missing b"))
            case Some("closed") =>
              fs.collectFirst { case ("b", Structure.Value.Integer(b)) =>
                BankState.Closed(b.toInt)
              } match
                case Some(v) => Result.succeed(v)
                case None    => Result.fail(CodecError.MalformedPayload(openedType, "missing b"))
            case _ => Result.fail(CodecError.MalformedPayload(openedType, "bad kind"))
        case _ => Result.fail(CodecError.MalformedPayload(openedType, "expected record"))
      }
    )

  private given viewSnapCodec: SnapshotCodec[BalanceView] =
    SnapshotCodec.instance[BalanceView](SchemaVersion.first)(
      encode = v =>
        Result.succeed(
          Payload.Json(
            Structure.Value.Record(
              Chunk(
                "b" -> Structure.Value.Integer(v.balance.toLong),
                "c" -> Structure.Value.Integer(v.eventCount.toLong)
              )
            )
          )
        ),
      decode = {
        case Payload.Json(Structure.Value.Record(fs)) =>
          val b = fs.collectFirst { case ("b", Structure.Value.Integer(x)) => x.toInt }
          val c = fs.collectFirst { case ("c", Structure.Value.Integer(x)) => x.toInt }
          (b, c) match
            case (Some(bv), Some(cv)) => Result.succeed(BalanceView(bv, cv))
            case _ => Result.fail(CodecError.MalformedPayload(openedType, "missing view fields"))
        case _ => Result.fail(CodecError.MalformedPayload(openedType, "expected record"))
      }
    )

  private def encodeEvt(id: String, evt: BankEvent): ProposedEvent =
    bankCodec
      .encode(evt)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
      .toProposedEvent(mustEventId(id))

  /** Spying wrapper over `InMemoryEventStore` for observing append counts, read start versions, and
    * injecting concurrent writes before append attempts.
    */
  private final class SpyStore(
      inner: InMemoryEventStore,
      val appendAttempts: AtomicInt,
      val readStartVersions: AtomicRef[Chunk[Maybe[StreamVersion]]],
      beforeAppend: (Int, StreamId) => Unit < (Async & Abort[EventStoreError]) = (_, _) => ()
  ) extends EventStore:
    override def append(
        streamId: StreamId,
        expectedVersion: ExpectedVersion,
        events: Chunk[ProposedEvent],
        streamType: Maybe[StreamType]
    ): AppendResult < (Async & Abort[EventStoreError]) =
      appendAttempts.incrementAndGet.flatMap { attempt =>
        beforeAppend(attempt, streamId).flatMap { _ =>
          inner.append(streamId, expectedVersion, events, streamType)
        }
      }

    override def readStream(
        streamId: StreamId,
        options: ReadStreamOptions
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      readStartVersions
        .updateAndGet(_.append(options.fromVersion))
        .flatMap(_ => inner.readStream(streamId, options))

    override def readAll(
        options: ReadAllOptions
    ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
      inner.readAll(options)

    override def streamVersion(
        streamId: StreamId
    ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
      inner.streamVersion(streamId)

  "DeciderRunner command execution and Live and Checkpointed projection runners" - {
    "1. Accepted idempotent no-op skips store append" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        _ <- inner.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(encodeEvt("s1-1", BankEvent.Opened(100)), encodeEvt("s1-2", BankEvent.Closed))
        )
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(inner, attempts, starts)
        ids <- SequentialIdGenerator.default
        runner = DeciderRunner(spy, bankDecider, ids.idGenerator)
        outcome <- runner.execute(sid, BankCommand.Close)
        appends <- attempts.get
      yield
        assert(outcome == CommandOutcome.NoOp(BankState.Closed(100)))
        assert(appends == 0)
    }

    "2. Domain rejection skips store append" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        _ <- inner.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(encodeEvt("s2-1", BankEvent.Opened(100)))
        )
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(inner, attempts, starts)
        ids <- SequentialIdGenerator.default
        runner = DeciderRunner(spy, bankDecider, ids.idGenerator)
        outcome <- runner.execute(sid, BankCommand.Withdraw(250))
        appends <- attempts.get
      yield
        assert(outcome == CommandOutcome.Rejected(BankRejection.InsufficientFunds(100, 250)))
        assert(appends == 0)
    }

    "3. Concurrency conflict retries within configured RetryPolicy and succeeds" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        _ <- inner.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(encodeEvt("s3-open", BankEvent.Opened(100)))
        )
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(
          inner,
          attempts,
          starts,
          beforeAppend = (attempt, target) =>
            if attempt == 1 then
              inner
                .appendSync(
                  target,
                  ExpectedVersion.Exact(StreamVersion.first),
                  Chunk(encodeEvt("s3-concurrent", BankEvent.Deposited(25, "USD")))
                )
                .unit
            else ()
        )
        ids <- SequentialIdGenerator.default
        runner = DeciderRunner(spy, bankDecider, ids.idGenerator, retryPolicy = mustRetryPolicy(2))
        outcome <- runner.execute(sid, BankCommand.Deposit(50))
        totalAttempts <- attempts.get
      yield
        assert(outcome match
          case CommandOutcome.Accepted(BankState.Open(175), evts) => evts.size == 1
          case _                                                  => false)
        assert(totalAttempts == 2)
    }

    "4. Concurrency conflict propagates once RetryPolicy is exhausted" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        _ <- inner.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(encodeEvt("s4-open", BankEvent.Opened(100)))
        )
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(
          inner,
          attempts,
          starts,
          beforeAppend = (attempt, target) =>
            inner
              .appendSync(
                target,
                ExpectedVersion.Any,
                Chunk(encodeEvt(s"s4-conc-$attempt", BankEvent.Deposited(1, "USD")))
              )
              .unit
        )
        ids <- SequentialIdGenerator.default
        runner = DeciderRunner(spy, bankDecider, ids.idGenerator, retryPolicy = mustRetryPolicy(2))
        res <- Abort.run[EventStoreError](runner.execute(sid, BankCommand.Deposit(50)))
        totalAttempts <- attempts.get
      yield
        assert(res match
          case Result.Failure(EventStoreError.ConcurrencyConflict(s, _, _)) if s == sid => true
          case _                                                                        => false)
        assert(totalAttempts == 2)
    }

    "5. Snapshot accelerates DeciderRunner reload without changing folded state" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        snapshots <- InMemorySnapshotStore.init
        seed = Chunk(encodeEvt("s5-1", BankEvent.Opened(100))) ++
          Chunk.from((2 to 8).map(i => encodeEvt(s"s5-$i", BankEvent.Deposited(10, "USD"))))
        _ <- inner.appendSync(sid, ExpectedVersion.NoStream, seed)
        snapAt5 = stateSnapCodec
          .encodeSnapshot(sid, mustStreamVersion(5L), BankState.Open(140), Timestamp.zero)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        _ <- snapshots.saveSync(snapAt5)
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(inner, attempts, starts)
        ids <- SequentialIdGenerator.default
        runner = DeciderRunner(
          spy,
          bankDecider,
          ids.idGenerator,
          snapshots = Maybe.Present(SnapshotConfig.readOnly[BankState](snapshots))
        )
        outcome <- runner.execute(sid, BankCommand.Deposit(30))
        readStarts <- starts.get
      yield
        assert(outcome match
          case CommandOutcome.Accepted(BankState.Open(200), evts) => evts.size == 1
          case _                                                  => false)
        assert(readStarts.headOption.contains(Maybe.Present(mustStreamVersion(6L))))
    }

    "6. Live projection computes current read state without checkpointing" in {
      val sid = mustStreamId("account-42")
      val v1Deposit = ProposedEvent(
        eventId = mustEventId("s6-2"),
        eventType = depositedV1Type,
        payload =
          Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(50L))))
      )
      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        _ <- store.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(
            encodeEvt("s6-1", BankEvent.Opened(100)),
            v1Deposit,
            encodeEvt("s6-3", BankEvent.Withdrawn(20))
          )
        )
        view <- Projections.projectStream(
          store = store,
          streamId = sid,
          view = balanceView,
          upcaster = Maybe.Present(depositV1Upcaster)
        )
      yield assert(view == BalanceView(130, 3))
    }

    "7. Live projection resumes from a Snapshot carrying state and version" in {
      val sid = mustStreamId("account-42")
      for
        clock <- FakeClock.init(Timestamp.zero)
        inner <- InMemoryEventStore.init(clock.clock)
        snapshots <- InMemorySnapshotStore.init
        seed = Chunk(encodeEvt("s7-1", BankEvent.Opened(100))) ++
          Chunk.from((2 to 5).map(i => encodeEvt(s"s7-$i", BankEvent.Deposited(25, "USD"))))
        _ <- inner.appendSync(sid, ExpectedVersion.NoStream, seed)
        snapAt3 = viewSnapCodec
          .encodeSnapshot(sid, mustStreamVersion(3L), BalanceView(150, 3), Timestamp.zero)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        _ <- snapshots.saveSync(snapAt3)
        attempts <- AtomicInt.init(0)
        starts <- AtomicRef.init(Chunk.empty[Maybe[StreamVersion]])
        spy = new SpyStore(inner, attempts, starts)
        view <- Projections.projectStream(
          store = spy,
          streamId = sid,
          view = balanceView,
          snapshots = Maybe.Present(SnapshotSource(snapshots))
        )
        readStarts <- starts.get
      yield
        assert(view == BalanceView(200, 5))
        assert(readStarts.headOption.contains(Maybe.Present(mustStreamVersion(4L))))
    }

    "8. Catch-up projection resumes strictly after its saved checkpoint with durable handler state" in {
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")
      val proj = mustProjection("account-balances")
      val sAcc = mustStreamId("acc-8")
      val sOrd = mustStreamId("ord-8")
      val ordEvt = ProposedEvent(
        mustEventId("s8-ord-1"),
        mustEventType("order.created.v1"),
        payload = Payload.Json(Structure.Value.Null)
      )

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        checkpoints <- InMemoryCheckpointStore.init
        _ <- store.appendSync(
          sAcc,
          ExpectedVersion.NoStream,
          Chunk(
            encodeEvt("s8-1", BankEvent.Opened(100)),
            encodeEvt("s8-2", BankEvent.Deposited(10, "USD")),
            encodeEvt("s8-3", BankEvent.Deposited(20, "USD"))
          ),
          Maybe.Present(accType)
        )
        _ <- store.appendSync(sOrd, ExpectedVersion.NoStream, Chunk(ordEvt), Maybe.Present(ordType))
        processed <- AtomicRef.init(Chunk.empty[GlobalPosition])
        handler = ProjectionHandler[BankEvent](batch =>
          processed.updateAndGet(_ ++ batch.map(_.globalPosition)).unit
        )
        runner1 = CatchUpRunner[BankEvent](
          store = store,
          checkpoints = checkpoints,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler,
          streamType = Maybe.Present(accType)
        )
        _ <- runner1.catchUpAll
        _ <- store.appendSync(
          sAcc,
          ExpectedVersion.Exact(mustStreamVersion(3L)),
          Chunk(
            encodeEvt("s8-4", BankEvent.Deposited(30, "USD")),
            encodeEvt("s8-5", BankEvent.Deposited(40, "USD"))
          )
        )
        // Restart with a fresh CatchUpRunner instance
        runner2 = CatchUpRunner[BankEvent](
          store = store,
          checkpoints = checkpoints,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler,
          streamType = Maybe.Present(accType)
        )
        _ <- runner2.catchUpAll
        cp <- checkpoints.loadSync(proj)
        delivered <- processed.get
      yield
        assert(cp == Maybe.Present(mustGlobalPosition(6L)))
        assert(delivered.map(_.toLong) == Chunk(1L, 2L, 3L, 5L, 6L))
    }

    "9. Failed catch-up batch does not advance checkpoint" in {
      val accType = mustStreamType("account")
      val proj = mustProjection("account-balances")
      val sAcc = mustStreamId("acc-9")

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        checkpoints <- InMemoryCheckpointStore.init
        _ <- store.appendSync(
          sAcc,
          ExpectedVersion.NoStream,
          Chunk(
            encodeEvt("s9-1", BankEvent.Opened(100)),
            encodeEvt("s9-2", BankEvent.Deposited(10, "USD")),
            encodeEvt("s9-3", BankEvent.Deposited(20, "USD"))
          ),
          Maybe.Present(accType)
        )
        processed <- AtomicRef.init(Chunk.empty[GlobalPosition])
        failOnPos <- AtomicRef.init(Maybe.empty[GlobalPosition])
        handler = ProjectionHandler[BankEvent] { batch =>
          failOnPos.get.flatMap { bad =>
            if bad.fold(false)(p => batch.exists(_.globalPosition == p)) then
              Abort.fail(EventStoreError.StorageError("durable handler failure"))
            else processed.updateAndGet(_ ++ batch.map(_.globalPosition)).unit
          }
        }
        runner = CatchUpRunner[BankEvent](
          store = store,
          checkpoints = checkpoints,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler,
          streamType = Maybe.Present(accType)
        )
        _ <- runner.catchUpAll
        _ <- store.appendSync(
          sAcc,
          ExpectedVersion.Exact(mustStreamVersion(3L)),
          Chunk(
            encodeEvt("s9-4", BankEvent.Deposited(30, "USD")),
            encodeEvt("s9-5", BankEvent.Deposited(40, "USD"))
          )
        )
        _ <- failOnPos.set(Maybe.Present(mustGlobalPosition(5L)))
        failed <- Abort.run[EventStoreError](runner.catchUpAll)
        cpAfterFail <- checkpoints.loadSync(proj)
        _ <- failOnPos.set(Maybe.empty)
        _ <- runner.catchUpAll
        cpAfterRecover <- checkpoints.loadSync(proj)
        delivered <- processed.get
      yield
        assert(failed == Result.Failure(EventStoreError.StorageError("durable handler failure")))
        assert(cpAfterFail == Maybe.Present(mustGlobalPosition(3L)))
        assert(cpAfterRecover == Maybe.Present(mustGlobalPosition(5L)))
        assert(delivered.map(_.toLong) == Chunk(1L, 2L, 3L, 4L, 5L))
    }
  }
end RunnersAndProjectionsAcceptance
