package moonrockz.eventing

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

class DeciderRunnerTest extends Test[Any]:
  private enum BankCommand:
    case Open(amount: Int)
    case Deposit(amount: Int)
    case Withdraw(amount: Int)
    case Close

  private enum BankEvent:
    case Opened(amount: Int)
    case Deposited(amount: Int)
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
            Result.succeed(Chunk(BankEvent.Deposited(amt)))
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
          case (_, BankEvent.Opened(amt))                  => BankState.Open(amt)
          case (BankState.Open(b), BankEvent.Deposited(a)) => BankState.Open(b + a)
          case (BankState.Open(b), BankEvent.Withdrawn(a)) => BankState.Open(b - a)
          case (BankState.Open(b), BankEvent.Closed)       => BankState.Closed(b)
          case (other, _)                                  => other,
      isTerminal = {
        case BankState.Closed(_) => true
        case _                   => false
      }
    )

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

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

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val openedType = mustEventType("bank.opened.v1")
  private val depositedV1Type = mustEventType("bank.deposited.v1")
  private val depositedV2Type = mustEventType("bank.deposited.v2")
  private val withdrawnType = mustEventType("bank.withdrawn.v1")
  private val closedType = mustEventType("bank.closed.v1")

  private given EventCodec[BankEvent] = EventCodec.instance(
    encode = {
      case BankEvent.Opened(amt) =>
        Result.succeed(
          EncodedEvent(openedType, payload = Payload.Json(Structure.Value.Integer(amt.toLong)))
        )
      case BankEvent.Deposited(amt) =>
        Result.succeed(
          EncodedEvent(depositedV2Type, payload = Payload.Json(Structure.Value.Integer(amt.toLong)))
        )
      case BankEvent.Withdrawn(amt) =>
        Result.succeed(
          EncodedEvent(withdrawnType, payload = Payload.Json(Structure.Value.Integer(amt.toLong)))
        )
      case BankEvent.Closed =>
        Result.succeed(EncodedEvent(closedType, payload = Payload.Json(Structure.Value.Null)))
    },
    decode = (et, payload) =>
      (et, payload) match
        case (t, Payload.Json(Structure.Value.Integer(v))) if t == openedType =>
          Result.succeed(BankEvent.Opened(v.toInt))
        case (t, Payload.Json(Structure.Value.Integer(v))) if t == depositedV2Type =>
          Result.succeed(BankEvent.Deposited(v.toInt))
        case (t, Payload.Json(Structure.Value.Integer(v))) if t == withdrawnType =>
          Result.succeed(BankEvent.Withdrawn(v.toInt))
        case (t, Payload.Json(Structure.Value.Null)) if t == closedType =>
          Result.succeed(BankEvent.Closed)
        case (t, _) =>
          Result.fail(CodecError.UnknownEventType(t))
  )

  private given SnapshotCodec[BankState] = SnapshotCodec.instance[BankState]()(
    encode = {
      case BankState.Empty =>
        Result.succeed(Payload.Json(Structure.Value.Str("empty")))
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
      case Payload.Json(Structure.Value.Str("empty")) => Result.succeed(BankState.Empty)
      case Payload.Json(
            Structure.Value.Record(
              Chunk(("kind", Structure.Value.Str("open")), ("balance", Structure.Value.Integer(b)))
            )
          ) =>
        Result.succeed(BankState.Open(b.toInt))
      case Payload.Json(
            Structure.Value.Record(
              Chunk(
                ("kind", Structure.Value.Str("closed")),
                ("balance", Structure.Value.Integer(b))
              )
            )
          ) =>
        Result.succeed(BankState.Closed(b.toInt))
      case _ =>
        Result.fail(CodecError.MalformedPayload(openedType, "invalid bank snapshot"))
    }
  )

  private type AppendHook = (
      Int,
      StreamId,
      ExpectedVersion,
      Chunk[ProposedEvent],
      Maybe[StreamType],
      Vector[StoredEvent[Payload]]
  ) => (Vector[StoredEvent[Payload]], AppendResult) < Abort[EventStoreError]

  private def makeStubStore(
      initial: Vector[StoredEvent[Payload]] = Vector.empty,
      onAppend: Maybe[AppendHook] = Maybe.empty
  ) =
    for
      eventsRef <- AtomicRef.init(initial)
      readLogRef <- AtomicRef.init(Chunk.empty[ReadStreamOptions])
      appendCountRef <- AtomicInt.init(0)
    yield
      val store = new EventStore:
        def append(
            streamId: StreamId,
            expectedVersion: ExpectedVersion,
            events: Chunk[ProposedEvent],
            streamType: Maybe[StreamType]
        ): AppendResult < (Async & Abort[EventStoreError]) =
          for
            callNo <- appendCountRef.incrementAndGet
            current <- eventsRef.get
            res <- onAppend.fold[AppendResult < (Async & Abort[EventStoreError])] {
              val actual = Maybe.fromOption(current.lastOption.map(_.streamVersion))
              if !expectedVersion.matches(actual) then
                Abort.fail(EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actual))
              else
                val baseVer = actual.fold(0L)(_.toLong)
                val basePos = current.lastOption.map(_.globalPosition.toLong).getOrElse(0L)
                val stored = events.zipWithIndex.map { case (p, idx) =>
                  StoredEvent(
                    eventId = p.eventId,
                    streamId = streamId,
                    streamType = streamType,
                    streamVersion = mustStreamVersion(baseVer + idx + 1L),
                    globalPosition = mustGlobalPosition(basePos + idx + 1L),
                    eventType = p.eventType,
                    schemaVersion = p.schemaVersion,
                    recordedAt = mustTimestamp(100L),
                    metadata = p.metadata,
                    data = p.payload
                  )
                }
                val nextVec = current ++ stored
                val receipt = AppendResult(
                  streamId = streamId,
                  nextExpectedVersion = Maybe.fromOption(stored.lastOption.map(_.streamVersion)),
                  lastGlobalPosition = Maybe.fromOption(stored.lastOption.map(_.globalPosition)),
                  recordedEvents = stored
                )
                eventsRef.set(nextVec).map(_ => receipt)
            } { hook =>
              hook(callNo, streamId, expectedVersion, events, streamType, current).flatMap {
                case (nextVec, receipt) =>
                  eventsRef.set(nextVec).map(_ => receipt)
              }
            }
          yield res

        def readStream(
            streamId: StreamId,
            options: ReadStreamOptions
        ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
          for
            _ <- readLogRef.updateAndGet(_.append(options))
            current <- eventsRef.get
          yield
            val filtered = current.filter { e =>
              options.fromVersion.fold(true)(from => e.streamVersion.toLong >= from.toLong)
            }
            val sliced = options.batchSize.fold(filtered)(bs => filtered.take(bs.toInt))
            Chunk.from(sliced)

        def readAll(
            options: ReadAllOptions
        ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
          eventsRef.get.map(Chunk.from)

        def streamVersion(
            streamId: StreamId
        ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
          eventsRef.get.map(v => Maybe.fromOption(v.lastOption.map(_.streamVersion)))

      (store, eventsRef, readLogRef, appendCountRef)

  private def makeCounterGen =
    AtomicInt.init(0).map(c => IdGenerator(c.incrementAndGet.map(n => mustEventId(s"evt-$n"))))

  "DeciderRunner" - {
    "accepts commands, skips append on NoOp and Rejected, and attaches metadata and streamType" in {
      val sid = mustStreamId("acc-1")
      val st = mustStreamType("account")
      val meta = EventMetadata.empty.withCustom("actor", "ada")

      for
        tuple <- makeStubStore()
        (store, _, _, appendCount) = tuple
        idGen <- makeCounterGen
        runner = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen,
          streamType = Maybe.Present(st)
        )
        r1 <- Abort.run[EventStoreError](
          runner.execute(sid, BankCommand.Open(100), metadata = meta)
        )
        r2 <- Abort.run[EventStoreError](runner.execute(sid, BankCommand.Withdraw(250)))
        countAfterReject <- appendCount.get
        r3 <- Abort.run[EventStoreError](runner.execute(sid, BankCommand.Close))
        countAfterClose <- appendCount.get
        r4 <- Abort.run[EventStoreError](runner.execute(sid, BankCommand.Close))
        countAfterNoOp <- appendCount.get
      yield
        assert(r1.fold(_.isAccepted, _ => false, _ => false))
        assert(
          r1.fold(_.state, _ => Maybe.empty, _ => Maybe.empty) == Maybe.Present(BankState.Open(100))
        )
        assert(
          r1.fold(_.events, _ => Chunk.empty, _ => Chunk.empty)
            .headOption
            .map(_.metadata)
            .contains(meta)
        )
        assert(
          r1.fold(_.events, _ => Chunk.empty, _ => Chunk.empty)
            .headOption
            .map(_.streamType)
            .contains(Maybe.Present(st))
        )
        assert(
          r2 == Result.Success(CommandOutcome.Rejected(BankRejection.InsufficientFunds(100, 250)))
        )
        assert(countAfterReject == 1)
        assert(r3.fold(_.isAccepted, _ => false, _ => false))
        assert(countAfterClose == 2)
        assert(r4 == Result.Success(CommandOutcome.NoOp(BankState.Closed(100))))
        assert(countAfterNoOp == 2)
    }

    "retries ConcurrencyConflict up to RetryPolicy, stops on exhaustion, and never retries non-conflict errors or panics" in {
      val sid = mustStreamId("acc-retry")
      val openedStored = StoredEvent(
        eventId = mustEventId("seed-1"),
        streamId = sid,
        streamVersion = StreamVersion.first,
        globalPosition = GlobalPosition.first,
        eventType = openedType,
        recordedAt = mustTimestamp(10L),
        data = Payload.Json(Structure.Value.Integer(100L))
      )
      val concurrentDeposit = StoredEvent(
        eventId = mustEventId("seed-2"),
        streamId = sid,
        streamVersion = mustStreamVersion(2L),
        globalPosition = mustGlobalPosition(2L),
        eventType = depositedV2Type,
        recordedAt = mustTimestamp(20L),
        data = Payload.Json(Structure.Value.Integer(25L))
      )

      for
        // Succeeds on attempt 2 after conflict on attempt 1
        t1 <- makeStubStore(
          initial = Vector(openedStored),
          onAppend = Maybe.Present { (callNo, sId, expected, events, st, current) =>
            if callNo == 1 then
              Abort.fail(
                EventStoreError.ConcurrencyConflict(
                  sId,
                  expected,
                  Maybe.Present(mustStreamVersion(2L))
                )
              )
            else
              val stored = events.zipWithIndex.map { case (p, idx) =>
                StoredEvent(
                  eventId = p.eventId,
                  streamId = sId,
                  streamType = st,
                  streamVersion = mustStreamVersion(current.size.toLong + idx + 1L),
                  globalPosition = mustGlobalPosition(current.size.toLong + idx + 1L),
                  eventType = p.eventType,
                  recordedAt = mustTimestamp(30L),
                  data = p.payload
                )
              }
              (
                current ++ stored,
                AppendResult(
                  sId,
                  Maybe.fromOption(stored.lastOption.map(_.streamVersion)),
                  Maybe.fromOption(stored.lastOption.map(_.globalPosition)),
                  stored
                )
              )
          }
        )
        (store1, eventsRef1, _, count1) = t1
        // Inject concurrent deposit on attempt 1 via wrapper store
        wrappedStore1 = new EventStore:
          def append(
              streamId: StreamId,
              expectedVersion: ExpectedVersion,
              events: Chunk[ProposedEvent],
              streamType: Maybe[StreamType]
          ): AppendResult < (Async & Abort[EventStoreError]) =
            count1.get.flatMap { c =>
              if c == 0 then
                eventsRef1.updateAndGet(_ :+ concurrentDeposit).flatMap { _ =>
                  store1.append(streamId, expectedVersion, events, streamType)
                }
              else store1.append(streamId, expectedVersion, events, streamType)
            }
          def readStream(streamId: StreamId, options: ReadStreamOptions) =
            store1.readStream(streamId, options)
          def readAll(options: ReadAllOptions) = store1.readAll(options)
          def streamVersion(streamId: StreamId) = store1.streamVersion(streamId)
        idGen1 <- makeCounterGen
        policy2 = RetryPolicy
          .parse(2)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        runner1 = DeciderRunner(
          store = wrappedStore1,
          decider = bankDecider,
          idGenerator = idGen1,
          retryPolicy = policy2
        )
        resRetryOk <- Abort.run[EventStoreError](runner1.execute(sid, BankCommand.Deposit(50)))
        attempts1 <- count1.get

        // Exhausts retry policy
        t2 <- makeStubStore(
          initial = Vector(openedStored),
          onAppend = Maybe.Present { (_, sId, expected, _, _, _) =>
            Abort.fail(
              EventStoreError.ConcurrencyConflict(
                sId,
                expected,
                Maybe.Present(mustStreamVersion(2L))
              )
            )
          }
        )
        (store2, _, _, count2) = t2
        idGen2 <- makeCounterGen
        runner2 = DeciderRunner(
          store = store2,
          decider = bankDecider,
          idGenerator = idGen2,
          retryPolicy = policy2
        )
        resExhausted <- Abort.run[EventStoreError](runner2.execute(sid, BankCommand.Deposit(50)))
        attempts2 <- count2.get

        // Non-conflict StorageError does not retry
        t3 <- makeStubStore(
          initial = Vector(openedStored),
          onAppend = Maybe.Present((_, _, _, _, _, _) =>
            Abort.fail(EventStoreError.StorageError("io error"))
          )
        )
        (store3, _, _, count3) = t3
        idGen3 <- makeCounterGen
        runner3 = DeciderRunner(
          store = store3,
          decider = bankDecider,
          idGenerator = idGen3,
          retryPolicy = policy2
        )
        resStorage <- Abort.run[EventStoreError](runner3.execute(sid, BankCommand.Deposit(50)))
        attempts3 <- count3.get

        // Adapter panic propagates original IllegalStateException after 1 attempt (never MatchError)
        boom = new IllegalStateException("adapter panic")
        t4 <- makeStubStore(
          initial = Vector(openedStored),
          onAppend = Maybe.Present((_, _, _, _, _, _) => Abort.panic(boom))
        )
        (store4, _, _, count4) = t4
        idGen4 <- makeCounterGen
        runner4 = DeciderRunner(
          store = store4,
          decider = bankDecider,
          idGenerator = idGen4,
          retryPolicy = policy2
        )
        resPanic <- Abort.run[EventStoreError](runner4.execute(sid, BankCommand.Deposit(50)))
        attempts4 <- count4.get
      yield
        assert(
          resRetryOk.fold(_.state, _ => Maybe.empty, _ => Maybe.empty) ==
            Maybe.Present(BankState.Open(175))
        )
        assert(attempts1 == 2)
        assert(resExhausted.isFailure)
        assert(attempts2 == 2)
        assert(resStorage == Result.Failure(EventStoreError.StorageError("io error")))
        assert(attempts3 == 1)
        assert(resPanic == Result.Panic(boom))
        assert(attempts4 == 1)
    }

    "keeps outcome, state, snapshot, and replay consistent when an idempotent retry returns competing committed data" in {
      val sid = mustStreamId("acc-replay")
      val competingStored = StoredEvent(
        eventId = mustEventId("evt-1"),
        streamId = sid,
        streamVersion = StreamVersion.first,
        globalPosition = GlobalPosition.first,
        eventType = openedType,
        recordedAt = mustTimestamp(50L),
        data = Payload.Json(Structure.Value.Integer(20L))
      )

      for
        t <- makeStubStore(
          onAppend = Maybe.Present { (_, sId, _, _, _, _) =>
            val receipt = AppendResult(
              streamId = sId,
              nextExpectedVersion = Maybe.Present(StreamVersion.first),
              lastGlobalPosition = Maybe.Present(GlobalPosition.first),
              recordedEvents = Chunk(competingStored)
            )
            (Vector(competingStored), receipt)
          }
        )
        (store, _, _, _) = t
        snapRef <- AtomicRef.init(Maybe.empty[Snapshot])
        snapStore = new SnapshotStore:
          def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
            snapRef.get
          def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
            snapRef.set(Maybe.Present(snapshot))
        idGen <- makeCounterGen
        snapCfg = SnapshotConfig[BankState](
          snapStore,
          EventClock.fixed(mustTimestamp(60L)),
          SnapshotPolicy.always
        )
        runner = DeciderRunner(
          store = store,
          decider = bankDecider,
          idGenerator = idGen,
          snapshots = Maybe.Present(snapCfg)
        )
        res <- Abort.run[EventStoreError](runner.execute(sid, BankCommand.Open(10)))
        restored <- Abort.run[EventStoreError](snapCfg.toSource.tryRestore(sid))
        replayed <- Abort.run[EventStoreError](
          Projections.projectStream(
            store,
            sid,
            View[BankState, BankEvent](bankDecider.initial, bankDecider.evolve)
          )
        )
      yield
        assert(
          res.fold(_.state, _ => Maybe.empty, _ => Maybe.empty) == Maybe.Present(BankState.Open(20))
        )
        assert(
          res.fold(_.events, _ => Chunk.empty, _ => Chunk.empty).map(_.data) ==
            Chunk(BankEvent.Opened(20))
        )
        assert(restored == Result.Success(Maybe.Present((BankState.Open(20), StreamVersion.first))))
        assert(replayed == Result.Success(BankState.Open(20)))
    }

    "handles snapshot tail reads, Long.MaxValue snapshot and full-page termination, upcasting, and snapshot write failure" in {
      val sid = mustStreamId("acc-snap")
      val maxVer = mustStreamVersion(Long.MaxValue)
      val upcaster = Upcaster.forEventType(
        depositedV1Type,
        payload => Result.succeed((depositedV2Type, payload))
      )

      // 1. Long.MaxValue snapshot triggers 0 tail reads
      for
        tMax <- makeStubStore()
        (storeMax, _, readLogMax, _) = tMax
        snapMaxStore = new SnapshotStore:
          def load(streamId: StreamId) =
            Maybe.Present(
              Snapshot(
                streamId = sid,
                streamVersion = maxVer,
                payload = summon[SnapshotCodec[BankState]]
                  .encode(BankState.Open(500))
                  .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause),
                recordedAt = mustTimestamp(10L)
              )
            )
          def save(snapshot: Snapshot) = ()
        idGenMax <- makeCounterGen
        runnerMax = DeciderRunner(
          store = storeMax,
          decider = bankDecider,
          idGenerator = idGenMax,
          snapshots = Maybe.Present(SnapshotConfig.readOnly[BankState](snapMaxStore))
        )
        resMax <- Abort.run[EventStoreError](runnerMax.execute(sid, BankCommand.Withdraw(999)))
        readsMax <- readLogMax.get

        // 2. Full page ending at Long.MaxValue terminates cleanly with 1 read
        maxPageEvent = StoredEvent(
          eventId = mustEventId("e-max"),
          streamId = sid,
          streamVersion = maxVer,
          globalPosition = GlobalPosition.first,
          eventType = openedType,
          recordedAt = mustTimestamp(10L),
          data = Payload.Json(Structure.Value.Integer(300L))
        )
        tPage <- makeStubStore(initial = Vector(maxPageEvent))
        (storePage, _, readLogPage, _) = tPage
        idGenPage <- makeCounterGen
        runnerPage = DeciderRunner(
          store = storePage,
          decider = bankDecider,
          idGenerator = idGenPage,
          readBatchSize = Maybe.Present(BatchSize.first)
        )
        resPage <- Abort.run[EventStoreError](runnerPage.execute(sid, BankCommand.Withdraw(999)))
        readsPage <- readLogPage.get

        // 3. Upcaster on reload + snapshot write failure propagates after commit
        v1Deposit = StoredEvent(
          eventId = mustEventId("e-v1"),
          streamId = sid,
          streamVersion = mustStreamVersion(2L),
          globalPosition = mustGlobalPosition(2L),
          eventType = depositedV1Type,
          recordedAt = mustTimestamp(10L),
          data = Payload.Json(Structure.Value.Integer(50L))
        )
        openSeed = StoredEvent(
          eventId = mustEventId("e-open"),
          streamId = sid,
          streamVersion = StreamVersion.first,
          globalPosition = GlobalPosition.first,
          eventType = openedType,
          recordedAt = mustTimestamp(5L),
          data = Payload.Json(Structure.Value.Integer(100L))
        )
        tUp <- makeStubStore(initial = Vector(openSeed, v1Deposit))
        (storeUp, eventsRefUp, _, _) = tUp
        failingSaveSnap = new SnapshotStore:
          def load(streamId: StreamId) = Maybe.empty
          def save(snapshot: Snapshot) =
            Abort.fail(EventStoreError.StorageError("snap write failed"))
        idGenUp <- makeCounterGen
        runnerUp = DeciderRunner(
          store = storeUp,
          decider = bankDecider,
          idGenerator = idGenUp,
          upcaster = Maybe.Present(upcaster),
          readBatchSize = Maybe.Present(mustBatchSize(1)),
          snapshots = Maybe.Present(
            SnapshotConfig[BankState](
              failingSaveSnap,
              EventClock.fixed(mustTimestamp(20L)),
              SnapshotPolicy.always
            )
          )
        )
        resSnapFail <- Abort.run[EventStoreError](runnerUp.execute(sid, BankCommand.Deposit(25)))
        committedEvents <- eventsRefUp.get
      yield
        assert(
          resMax == Result.Success(
            CommandOutcome.Rejected(BankRejection.InsufficientFunds(500, 999))
          )
        )
        assert(readsMax.isEmpty)
        assert(
          resPage == Result.Success(
            CommandOutcome.Rejected(BankRejection.InsufficientFunds(300, 999))
          )
        )
        assert(readsPage.size == 1)
        assert(resSnapFail == Result.Failure(EventStoreError.StorageError("snap write failed")))
        // Event was already committed (3 events) even though snapshot write failed
        assert(committedEvents.size == 3)
        assert(committedEvents.lastOption.map(_.eventType).contains(depositedV2Type))
    }

    "accelerates reload from a non-terminal snapshot at version 5 over events 1..8 and applies SnapshotPolicy relative to snapshot version" in {
      val sid = mustStreamId("acc-tail")
      val initialEvents: Vector[StoredEvent[Payload]] =
        (1L to 8L).toVector.map { v =>
          StoredEvent(
            eventId = mustEventId(s"tail-$v"),
            streamId = sid,
            streamVersion = mustStreamVersion(v),
            globalPosition = mustGlobalPosition(v),
            eventType = if v == 1L then openedType else depositedV2Type,
            recordedAt = mustTimestamp(v * 10L),
            data = Payload.Json(Structure.Value.Integer(if v == 1L then 100L else 10L))
          )
        }
      val snapAt5 = Snapshot(
        streamId = sid,
        streamVersion = mustStreamVersion(5L),
        payload = summon[SnapshotCodec[BankState]]
          .encode(BankState.Open(140))
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause),
        recordedAt = mustTimestamp(50L)
      )
      val every4 = SnapshotPolicy
        .every(4)
        .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
      val every5 = SnapshotPolicy
        .every(5)
        .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

      for
        tA <- makeStubStore(initial = initialEvents)
        (storeA, _, readLogA, _) = tA
        savedA <- AtomicRef.init(Chunk.empty[Snapshot])
        snapStoreA = new SnapshotStore:
          def load(streamId: StreamId) = Maybe.Present(snapAt5)
          def save(snapshot: Snapshot) = savedA.updateAndGet(_.append(snapshot)).unit
        idGenA <- makeCounterGen
        runnerA = DeciderRunner(
          store = storeA,
          decider = bankDecider,
          idGenerator = idGenA,
          snapshots = Maybe.Present(
            SnapshotConfig[BankState](snapStoreA, EventClock.fixed(mustTimestamp(90L)), every4)
          )
        )
        resA <- Abort.run[EventStoreError](runnerA.execute(sid, BankCommand.Deposit(30)))
        readsA <- readLogA.get
        snapsA <- savedA.get
        fullReplay <- Abort.run[EventStoreError](
          Projections.projectStream(
            storeA,
            sid,
            View[BankState, BankEvent](bankDecider.initial, bankDecider.evolve)
          )
        )

        tB <- makeStubStore(initial = initialEvents)
        (storeB, _, _, _) = tB
        savedB <- AtomicRef.init(Chunk.empty[Snapshot])
        snapStoreB = new SnapshotStore:
          def load(streamId: StreamId) = Maybe.Present(snapAt5)
          def save(snapshot: Snapshot) = savedB.updateAndGet(_.append(snapshot)).unit
        idGenB <- makeCounterGen
        runnerB = DeciderRunner(
          store = storeB,
          decider = bankDecider,
          idGenerator = idGenB,
          snapshots = Maybe.Present(
            SnapshotConfig[BankState](snapStoreB, EventClock.fixed(mustTimestamp(90L)), every5)
          )
        )
        resB <- Abort.run[EventStoreError](runnerB.execute(sid, BankCommand.Deposit(30)))
        snapsB <- savedB.get
      yield
        assert(
          resA.fold(_.state, _ => Maybe.empty, _ => Maybe.empty) == Maybe.Present(
            BankState.Open(200)
          )
        )
        assert(fullReplay == Result.Success(BankState.Open(200)))
        assert(readsA.size == 1)
        assert(readsA.headOption.flatMap(_.fromVersion.toOption).contains(mustStreamVersion(6L)))
        assert(
          resA
            .fold(_.events, _ => Chunk.empty, _ => Chunk.empty)
            .headOption
            .map(_.streamVersion)
            .contains(mustStreamVersion(9L))
        )
        assert(snapsA.size == 1)
        assert(snapsA.headOption.map(_.streamVersion).contains(mustStreamVersion(9L)))
        assert(
          resB.fold(_.state, _ => Maybe.empty, _ => Maybe.empty) == Maybe.Present(
            BankState.Open(200)
          )
        )
        assert(snapsB.isEmpty)
    }

    "propagates EventCodec encode and decode failures as EventStoreError.CodecError without modifying the store" in {
      val sid = mustStreamId("acc-codec-err")
      val unknownType = mustEventType("bank.unknown.v99")
      val badStored = StoredEvent(
        eventId = mustEventId("bad-1"),
        streamId = sid,
        streamVersion = StreamVersion.first,
        globalPosition = GlobalPosition.first,
        eventType = unknownType,
        recordedAt = mustTimestamp(10L),
        data = Payload.Json(Structure.Value.Null)
      )
      val failingEncodeCodec = EventCodec.instance[BankEvent](
        encode = _ => Result.fail(CodecError.EncodeFailed("encode boom")),
        decode = (_, _) => Result.fail(CodecError.UnknownEventType(unknownType))
      )

      for
        tDec <- makeStubStore(initial = Vector(badStored))
        (storeDec, _, _, countDec) = tDec
        idGenDec <- makeCounterGen
        runnerDec = DeciderRunner(store = storeDec, decider = bankDecider, idGenerator = idGenDec)
        resDec <- Abort.run[EventStoreError](runnerDec.execute(sid, BankCommand.Deposit(10)))
        appendsDec <- countDec.get

        tEnc <- makeStubStore()
        (storeEnc, _, _, countEnc) = tEnc
        idGenEnc <- makeCounterGen
        runnerEnc = DeciderRunner(store = storeEnc, decider = bankDecider, idGenerator = idGenEnc)(
          using failingEncodeCodec
        )
        resEnc <- Abort.run[EventStoreError](runnerEnc.execute(sid, BankCommand.Open(10)))
        appendsEnc <- countEnc.get
      yield
        assert(
          resDec == Result.Failure(
            EventStoreError.CodecError(CodecError.UnknownEventType(unknownType))
          )
        )
        assert(appendsDec == 0)
        assert(
          resEnc == Result.Failure(
            EventStoreError.CodecError(CodecError.EncodeFailed("encode boom"))
          )
        )
        assert(appendsEnc == 0)
    }
  }
end DeciderRunnerTest
