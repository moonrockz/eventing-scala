package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.Sync
import kyo.test.*
import moonrockz.eventing.*

class InlineProjectionsAndListenersTest extends Test:

  private def mustOk[E, A](res: Result[E, A]): A =
    res match
      case Result.Success(v) => v
      case Result.Failure(e) => throw new AssertionError(e.toString)
      case Result.Panic(ex)  => throw new AssertionError(ex.toString, ex)

  private val fixedTs: Timestamp = mustOk(Timestamp.parse(1_700_000_000_000L))
  private val fixedClock: EventClock = EventClock.fixed(fixedTs)

  private def mustDbName(s: String): IndexedDbName = mustOk(IndexedDbName.parse(s))

  private def mustStoreName(s: String): ObjectStoreName = mustOk(ObjectStoreName.parse(s))

  private def mustStreamId(s: String): StreamId = mustOk(StreamId.parse(s))

  private def mustEventId(s: String): EventId = mustOk(EventId.parse(s))

  private def mustEventType(s: String): EventType = mustOk(EventType.parse(s))

  private def mustStreamVer(v: Long): StreamVersion = mustOk(StreamVersion.parse(v))

  private def ev(id: String, amount: Long): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("Deposited"),
      payload = Payload.Json(Structure.Value.Integer(amount))
    )

  "Sequential inline projections, rollback, and handle immutability" - {
    "executes Put-then-Get and Delete-then-Get sequentially in one transaction and preserves handle isolation" in {
      val balStore = mustStoreName("account_balances")
      val sumStore = mustStoreName("account_summaries")
      val cfg = mustOk(
        IndexedDbConfig.parse(
          database = mustDbName("inl-seq"),
          clock = fixedClock,
          projectionStores = Chunk(ProjectionStoreSpec(balStore), ProjectionStoreSpec(sumStore))
        )
      )

      // Projection A writes "acct-42" = sum and deletes "obsolete"
      val projA = IndexedDbInlineProjection(
        keysToRead = _ => Chunk(IdbProjectionKey(balStore, "acct-42")),
        project = (events, snap) =>
          val prev = snap.get(IdbProjectionKey(balStore, "acct-42")) match
            case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
            case _                                                                  => 0L
          val delta = events.foldLeft(0L) { (acc, e) =>
            e.data match
              case Payload.Json(Structure.Value.Integer(n)) => acc + n
              case _                                        => acc
          }
          Result.succeed(
            Chunk(
              IdbProjectionOp.Put(
                balStore,
                "acct-42",
                IdbProjectionValue.Json(Structure.Value.BigNum(BigDecimal(prev + delta)))
              ),
              IdbProjectionOp.Delete(balStore, "obsolete")
            )
          )
      )

      // Projection B reads both "acct-42" (expecting A's Put) and "obsolete" (expecting A's Delete)
      val projB = IndexedDbInlineProjection(
        keysToRead =
          _ => Chunk(IdbProjectionKey(balStore, "acct-42"), IdbProjectionKey(balStore, "obsolete")),
        project = (_, snap) =>
          val bal = snap.get(IdbProjectionKey(balStore, "acct-42")) match
            case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
            case _                                                                  => -1L
          val obsoleteAbsent = snap.get(IdbProjectionKey(balStore, "obsolete")).isEmpty
          Result.succeed(
            Chunk(
              IdbProjectionOp.Put(
                sumStore,
                "acct-42",
                IdbProjectionValue.Json(
                  Structure.Value.Record(
                    Chunk(
                      "doubled" -> Structure.Value.Integer(bal * 2L),
                      "deletedObserved" -> Structure.Value.Bool(obsoleteAbsent)
                    )
                  )
                )
              )
            )
          )
      )

      for
        backend <- InMemoryIdbBackend.init(cfg)
        baseEngine <- IndexedDbEngine.init(cfg, backend)
        // Seed "obsolete" directly before registering projections
        _ <- backend.runTx(Chunk(balStore.asString), IdbTxMode.ReadWrite(IdbDurability.Strict)) {
          () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest.Put(
                  balStore.asString,
                  Maybe.Present(IdbTxKey.Str("obsolete")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("old")))
                )
              ),
              _ => IdbTxStep.Complete(())
            )
        }
        // Derive projected engine without mutating baseEngine
        projectedEngine = baseEngine.withInlineProjection(projA).withInlineProjection(projB)
        // Appending on baseEngine does NOT run projA or projB
        _ <- baseEngine.eventStore.append(
          mustStreamId("s-base"),
          ExpectedVersion.NoStream,
          Chunk(ev("b-1", 100L))
        )
        balAfterBase <- baseEngine.readProjection(balStore, "acct-42")
        // Appending on projectedEngine runs A then B sequentially
        _ <- projectedEngine.eventStore.append(
          mustStreamId("s-proj"),
          ExpectedVersion.NoStream,
          Chunk(ev("p-1", 200L), ev("p-2", 300L))
        )
        balAfterProj <- projectedEngine.readProjection(balStore, "acct-42")
        obsoleteAfterProj <- projectedEngine.readProjection(balStore, "obsolete")
        sumAfterProj <- projectedEngine.readProjection(sumStore, "acct-42")
      yield
        assert(balAfterBase.isEmpty)
        assert(
          balAfterProj == Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(500L)))
        )
        assert(obsoleteAfterProj.isEmpty)
        assert(
          sumAfterProj == Maybe.Present(
            IdbProjectionValue.Json(
              Structure.Value.Record(
                Chunk(
                  "doubled" -> Structure.Value.Integer(1000L),
                  "deletedObserved" -> Structure.Value.Bool(true)
                )
              )
            )
          )
        )
    }

    "rolls back events and earlier projection writes on undeclared keysToRead/Put/Delete and preserves non-StorageError" in {
      val balStore = mustStoreName("account_balances")
      val undeclaredStore = mustStoreName("not_declared")
      val cfg = mustOk(
        IndexedDbConfig.parse(
          database = mustDbName("inl-rb"),
          clock = fixedClock,
          projectionStores = Chunk(ProjectionStoreSpec(balStore))
        )
      )

      val writeFirst = IndexedDbInlineProjection(
        project = (_, _) =>
          Result.succeed(
            Chunk(
              IdbProjectionOp.Put(
                balStore,
                "k",
                IdbProjectionValue.Json(Structure.Value.Integer(999L))
              )
            )
          )
      )

      val undeclaredRead = IndexedDbInlineProjection(
        keysToRead = _ => Chunk(IdbProjectionKey(undeclaredStore, "x")),
        project = (_, _) => Result.succeed(Chunk.empty)
      )
      val undeclaredPut = IndexedDbInlineProjection(
        project = (_, _) =>
          Result.succeed(
            Chunk(
              IdbProjectionOp.Put(
                undeclaredStore,
                "x",
                IdbProjectionValue.Json(Structure.Value.Integer(1L))
              )
            )
          )
      )
      val undeclaredDelete = IndexedDbInlineProjection(
        project = (_, _) => Result.succeed(Chunk(IdbProjectionOp.Delete(undeclaredStore, "x")))
      )
      val domainErr = EventStoreError.InvalidStream(mustStreamId("s-err"), "cap exceeded")
      val failInvalidStream = IndexedDbInlineProjection(
        project = (_, _) => Result.fail(domainErr)
      )
      val panicProj = IndexedDbInlineProjection(
        project = (_, _) => Result.panic(new RuntimeException("projection-boom"))
      )

      for
        backend <- InMemoryIdbBackend.init(cfg)
        base <- IndexedDbEngine.init(cfg, backend)
        rollbackNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        _ <- base.onCommit(n => rollbackNotifs.updateAndGet(_.append(n)).unit)
        rRead <- Abort.run[EventStoreError](
          base
            .withInlineProjection(writeFirst)
            .withInlineProjection(undeclaredRead)
            .eventStore
            .append(mustStreamId("s-1"), ExpectedVersion.NoStream, Chunk(ev("e-1", 10L)))
        )
        rPut <- Abort.run[EventStoreError](
          base
            .withInlineProjection(writeFirst)
            .withInlineProjection(undeclaredPut)
            .eventStore
            .append(mustStreamId("s-2"), ExpectedVersion.NoStream, Chunk(ev("e-2", 10L)))
        )
        rDel <- Abort.run[EventStoreError](
          base
            .withInlineProjection(writeFirst)
            .withInlineProjection(undeclaredDelete)
            .eventStore
            .append(mustStreamId("s-3"), ExpectedVersion.NoStream, Chunk(ev("e-3", 10L)))
        )
        rDomain <- Abort.run[EventStoreError](
          base
            .withInlineProjection(writeFirst)
            .withInlineProjection(failInvalidStream)
            .eventStore
            .append(mustStreamId("s-err"), ExpectedVersion.NoStream, Chunk(ev("e-4", 10L)))
        )
        rPanic <- Abort.run[EventStoreError](
          base
            .withInlineProjection(writeFirst)
            .withInlineProjection(panicProj)
            .eventStore
            .append(mustStreamId("s-panic"), ExpectedVersion.NoStream, Chunk(ev("e-5", 10L)))
        )
        eventsAfter <- base.eventStore.readAll()
        projAfter <- base.readProjection(balStore, "k")
        undeclaredReadApi <- Abort.run[EventStoreError](base.readProjection(undeclaredStore, "k"))
        notifsAfterRollback <- rollbackNotifs.get
      yield
        assert(rRead match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(rPut match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(rDel match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(rDomain == Result.fail(domainErr))
        assert(rPanic match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("projection-boom")
          case _                                                 => false)
        assert(eventsAfter.isEmpty)
        assert(projAfter.isEmpty)
        assert(notifsAfterRollback.isEmpty)
        assert(undeclaredReadApi match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
    }

    "skips projections and notifications on retry/conflict/empty, supports reentrant unsubscribe, and isolates throwing callbacks" in {
      val balStore = mustStoreName("account_balances")
      val cfg = mustOk(
        IndexedDbConfig.parse(
          database = mustDbName("inl-once"),
          clock = fixedClock,
          projectionStores = Chunk(ProjectionStoreSpec(balStore))
        )
      )

      for
        // Pure counters invoked from test-only counting projection (note: keysToRead/project are
        // pure in library code; test uses java AtomicInteger to assert exact invocation counts).
        keysCount = new java.util.concurrent.atomic.AtomicInteger(0)
        projCount = new java.util.concurrent.atomic.AtomicInteger(0)
        countingProj = IndexedDbInlineProjection(
          keysToRead = _ =>
            val _ = keysCount.incrementAndGet()
            Chunk(IdbProjectionKey(balStore, "acct"))
          ,
          project = (events, snap) =>
            val _ = projCount.incrementAndGet()
            val cur = snap.get(IdbProjectionKey(balStore, "acct")) match
              case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
              case _                                                                  => 0L
            val add = events.foldLeft(0L) { (a, e) =>
              e.data match
                case Payload.Json(Structure.Value.Integer(n)) => a + n
                case _                                        => a
            }
            Result.succeed(
              Chunk(
                IdbProjectionOp.Put(
                  balStore,
                  "acct",
                  IdbProjectionValue.Json(Structure.Value.Integer(cur + add))
                )
              )
            )
        )
        backend <- InMemoryIdbBackend.init(cfg)
        base <- IndexedDbEngine.init(cfg, backend)
        eng = base.withInlineProjection(countingProj)
        // Listener A unsubscribes B AND throws; C must still run and append must succeed!
        bSubRef <- AtomicRef.init(Maybe.empty[IdbSubscription])
        logRef <- AtomicRef.init(Chunk.empty[String])
        subA <- eng.onCommit { _ =>
          for
            _ <- logRef.updateAndGet(_.append("A"))
            bSubOpt <- bSubRef.get
            _ <- bSubOpt match
              case Maybe.Present(bSub) => bSub.unsubscribe
              case Maybe.Absent        => Sync.defer(())
            _ <- Sync.defer(throw new IllegalStateException("listener A boom"))
          yield ()
        }
        subB <- eng.onCommit { _ =>
          logRef.updateAndGet(_.append("B")).unit
        }
        _ <- bSubRef.set(Maybe.Present(subB))
        subC <- eng.onCommit { notif =>
          logRef.updateAndGet(_.append(s"C:${notif.lastPosition.toLong}")).unit
        }
        s1 = mustStreamId("s-once")
        batch = Chunk(ev("o-1", 200L), ev("o-2", 300L))
        // 1. Fresh commit (should invoke projection once, A runs + unsubscribes B + throws, C runs)
        r1 <- eng.eventStore.append(s1, ExpectedVersion.NoStream, batch)
        // 2. Identical positional retry -> 0 projection calls, 0 listener calls
        rRetry <- eng.eventStore.append(s1, ExpectedVersion.NoStream, batch)
        // 3. Stale conflict -> 0 projection calls, 0 listener calls
        rConflict <- Abort.run[EventStoreError](
          eng.eventStore.append(s1, ExpectedVersion.Exact(mustStreamVer(1L)), Chunk(ev("o-9", 1L)))
        )
        // 4. Empty batch -> 0 projection calls, 0 listener calls
        rEmpty <- eng.eventStore.append(s1, ExpectedVersion.Exact(mustStreamVer(2L)), Chunk.empty)
        _ <- subA.unsubscribe
        _ <- subC.unsubscribe
        // 5. Commit after unsubscribe -> 0 listener calls
        _ <- eng.eventStore.append(
          s1,
          ExpectedVersion.Exact(mustStreamVer(2L)),
          Chunk(ev("o-3", 50L))
        )
        eventsLog <- logRef.get
        finalBal <- eng.readProjection(balStore, "acct")
      yield
        assert(rRetry == r1)
        assert(rConflict match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(rEmpty.recordedEvents.isEmpty)
        assert(keysCount.get() == 2) // 1 for initial batch + 1 for o-3; 0 for retry/conflict/empty
        assert(projCount.get() == 2)
        assert(eventsLog == Chunk("A", "C:2"))
        assert(finalBal == Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(550L))))
    }

    "clears listeners on close, stops remaining dispatch if a listener closes the engine, and ignores post-close subscribe" in {
      val cfg = mustOk(
        IndexedDbConfig.parse(database = mustDbName("inl-close"), clock = fixedClock)
      )

      for
        backend <- InMemoryIdbBackend.init(cfg)
        eng <- IndexedDbEngine.init(cfg, backend)
        logRef <- AtomicRef.init(Chunk.empty[String])
        _ <- eng.onCommit { _ =>
          logRef.updateAndGet(_.append("A")).andThen(eng.close)
        }
        _ <- eng.onCommit { _ =>
          logRef.updateAndGet(_.append("B")).unit
        }
        _ <- eng.eventStore.append(
          mustStreamId("s-close"),
          ExpectedVersion.NoStream,
          Chunk(ev("c-1", 10L))
        )
        postSub <- eng.onCommit(_ => logRef.updateAndGet(_.append("after")).unit)
        _ <- postSub.unsubscribe
        closed <- eng.isClosed
        log <- logRef.get
      yield
        assert(closed)
        assert(log == Chunk("A"))
    }
  }
end InlineProjectionsAndListenersTest
