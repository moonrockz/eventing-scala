package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.Chunk
import kyo.Clock
import kyo.Instant
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.*

class IndexedDbEngineTest extends Test:

  private val fixedTs: Timestamp =
    Timestamp.parse(1_700_000_000_000L).fold(e => throw new AssertionError(e.toString), identity)
  private val fixedClock: EventClock = EventClock.fixed(fixedTs)

  private def mustDbName(s: String): IndexedDbName =
    IndexedDbName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamId(s: String): StreamId =
    StreamId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamType(s: String): StreamType =
    StreamType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventId(s: String): EventId =
    EventId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventType(s: String): EventType =
    EventType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustContentType(s: String): ContentType =
    ContentType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustGlobalPos(v: Long): GlobalPosition =
    GlobalPosition.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamVer(v: Long): StreamVersion =
    StreamVersion.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustProjName(s: String): ProjectionName =
    ProjectionName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def makeConfig(db: String, clock: EventClock = fixedClock): IndexedDbConfig =
    IndexedDbConfig
      .parse(database = mustDbName(db), clock = clock)
      .fold(e => throw new AssertionError(e.toString), identity)

  private def ev(id: String, value: Long = 1L, eventType: String = "Ev"): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType(eventType),
      schemaVersion = SchemaVersion.first,
      payload = Payload.Json(Structure.Value.Integer(value)),
      metadata = EventMetadata.empty
    )

  "IndexedDbEngine append precedence, positional retry, empty batches, and Long.MaxValue bounds" - {
    "enforces exact retry precedence (changed content ignored, StreamType enforced, tip duplicates rejected)" in {
      for
        ticks <- AtomicInt.init(0)
        countingClock = EventClock(
          ticks.incrementAndGet.map(n =>
            Timestamp
              .parse(1_000L + n.toLong)
              .fold(e => throw new AssertionError(e.toString), identity)
          )
        )
        cfg = makeConfig("retry-prec", countingClock)
        backend <- InMemoryIdbBackend.init(cfg)
        engine <- IndexedDbEngine.init(cfg, backend)
        store = engine.eventStore
        s1 = mustStreamId("order-1")
        stOrder = Maybe.Present(mustStreamType("order"))
        stOther = Maybe.Present(mustStreamType("invoice"))
        // 1. Commit [e1, e2] at NoStream (tick #1)
        r1 <- store.append(
          s1,
          ExpectedVersion.NoStream,
          Chunk(ev("e1", 10L), ev("e2", 20L)),
          stOrder
        )
        // 2. Commit [e3] at Exact(2) (tick #2)
        _ <- store.append(
          s1,
          ExpectedVersion.Exact(mustStreamVer(2L)),
          Chunk(ev("e3", 30L)),
          stOrder
        )
        ticksAfter2 <- ticks.get
        // 3. Positional retry of [e1, e2] at NoStream with CHANGED payload, metadata, eventType, schemaVersion
        changedRetry = Chunk(
          ProposedEvent(
            eventId = mustEventId("e1"),
            eventType = mustEventType("DifferentType"),
            schemaVersion =
              SchemaVersion.parse(9).fold(e => throw new AssertionError(e.toString), identity),
            payload = Payload.Json(Structure.Value.Str("changed!")),
            metadata = EventMetadata(custom = Map("k" -> "v"))
          ),
          ProposedEvent(
            eventId = mustEventId("e2"),
            eventType = mustEventType("AlsoDifferent"),
            schemaVersion =
              SchemaVersion.parse(8).fold(e => throw new AssertionError(e.toString), identity),
            payload = Payload.Json(Structure.Value.Bool(false)),
            metadata = EventMetadata.empty
          )
        )
        retryOk <- store.append(s1, ExpectedVersion.NoStream, changedRetry, stOrder)
        // 4. Positional retry with conflicting StreamType -> InvalidStream (no clock tick)
        retryBadType <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.NoStream, changedRetry, stOther)
        )
        // 5. Stale Exact(1) with wrong slice -> ConcurrencyConflict (no clock tick)
        staleMismatch <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.Exact(mustStreamVer(1L)), Chunk(ev("e99")), stOrder)
        )
        // 6. Ahead-of-head Exact(Long.MaxValue) -> ConcurrencyConflict (no clock tick)
        aheadMax <- Abort.run[EventStoreError](
          store.append(
            s1,
            ExpectedVersion.Exact(mustStreamVer(Long.MaxValue)),
            Chunk(ev("e-max")),
            stOrder
          )
        )
        // 7. Tip duplicate EventId under Any, StreamExists, and matching Exact(3) -> DuplicateEventId
        dupAny <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.Any, Chunk(ev("e3")), stOrder)
        )
        dupExists <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.StreamExists, Chunk(ev("e3")), stOrder)
        )
        dupExact <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.Exact(mustStreamVer(3L)), Chunk(ev("e3")), stOrder)
        )
        // 8. Intra-batch duplicate EventId -> DuplicateEventId before tx/clock
        intraDup <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.Any, Chunk(ev("e-dup"), ev("e-dup")), stOrder)
        )
        // 9. Empty batches (absent stream + existing stream + stale conflict)
        emptyAbsent <- store.append(
          mustStreamId("empty-stream"),
          ExpectedVersion.NoStream,
          Chunk.empty
        )
        absentVer <- store.streamVersion(mustStreamId("empty-stream"))
        emptyExisting <- store.append(s1, ExpectedVersion.Exact(mustStreamVer(3L)), Chunk.empty)
        emptyStale <- Abort.run[EventStoreError](
          store.append(s1, ExpectedVersion.Exact(mustStreamVer(1L)), Chunk.empty)
        )
        ticksAfterAll <- ticks.get
        storedAfter <- store.readStream(s1)
      yield
        assert(ticksAfter2 == 2)
        assert(retryOk == r1)
        assert(storedAfter.take(2) == r1.recordedEvents)
        assert(retryBadType match
          case Result.Failure(EventStoreError.InvalidStream(_, _)) => true
          case _                                                   => false)
        assert(
          staleMismatch == Result.fail(
            EventStoreError.ConcurrencyConflict(
              s1,
              ExpectedVersion.Exact(mustStreamVer(1L)),
              Maybe.Present(mustStreamVer(3L))
            )
          )
        )
        assert(
          aheadMax == Result.fail(
            EventStoreError.ConcurrencyConflict(
              s1,
              ExpectedVersion.Exact(mustStreamVer(Long.MaxValue)),
              Maybe.Present(mustStreamVer(3L))
            )
          )
        )
        assert(dupAny == Result.fail(EventStoreError.DuplicateEventId(s1, mustEventId("e3"))))
        assert(dupExists == Result.fail(EventStoreError.DuplicateEventId(s1, mustEventId("e3"))))
        assert(dupExact == Result.fail(EventStoreError.DuplicateEventId(s1, mustEventId("e3"))))
        assert(intraDup == Result.fail(EventStoreError.DuplicateEventId(s1, mustEventId("e-dup"))))
        assert(emptyAbsent.nextExpectedVersion.isEmpty)
        assert(emptyAbsent.lastGlobalPosition.isEmpty)
        assert(emptyAbsent.recordedEvents.isEmpty)
        assert(absentVer.isEmpty)
        assert(emptyExisting.nextExpectedVersion == Maybe.Present(mustStreamVer(3L)))
        assert(emptyExisting.lastGlobalPosition == Maybe.Present(mustGlobalPos(3L)))
        assert(emptyExisting.recordedEvents.isEmpty)
        assert(emptyStale match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        // None of retries, conflicts, duplicates, or empty batches ticked the clock!
        assert(ticksAfterAll == 2)
    }

    "handles Long.MaxValue ceiling retries and aborts overflow without ticking clock" in {
      for
        ticks <- AtomicInt.init(0)
        countingClock = EventClock(ticks.incrementAndGet.map(_ => fixedTs))
        cfg = makeConfig("max-bounds", countingClock)
        backend <- InMemoryIdbBackend.init(cfg)
        engine <- IndexedDbEngine.init(cfg, backend)
        store = engine.eventStore
        sMax = mustStreamId("max-stream")
        // Seed one event directly at StreamVersion = Long.MaxValue and GlobalPosition = Long.MaxValue
        seededStored = StoredEvent[Payload](
          eventId = mustEventId("e-ceiling"),
          streamId = sMax,
          streamType = Maybe.empty,
          streamVersion = mustStreamVer(Long.MaxValue),
          globalPosition = mustGlobalPos(Long.MaxValue),
          eventType = mustEventType("Ceiling"),
          schemaVersion = SchemaVersion.first,
          recordedAt = fixedTs,
          metadata = EventMetadata.empty,
          data = Payload.Json(Structure.Value.Integer(1L))
        )
        seededRec = IdbEventRecord
          .fromStoredEvent(seededStored)
          .fold(e => throw new AssertionError(e.toString), identity)
        _ <- backend.runTx(
          Chunk(IdbSchemaConstants.eventsStoreName),
          IdbTxMode.ReadWrite(IdbDurability.Strict)
        ) { () =>
          IdbTxStep.Batch(
            Chunk(
              IdbTxRequest.Add(
                IdbSchemaConstants.eventsStoreName,
                Maybe.empty,
                IdbRecord.Event(seededRec)
              )
            ),
            _ => IdbTxStep.Complete(())
          )
        }
        // Retry ending at Long.MaxValue succeeds
        retryMax <- store.append(
          sMax,
          ExpectedVersion.Exact(mustStreamVer(Long.MaxValue - 1L)),
          Chunk(ev("e-ceiling", 999L))
        )
        // Fresh append beyond Long.MaxValue fails with StorageError and skips clock
        overflowSv <- Abort.run[EventStoreError](
          store.append(
            sMax,
            ExpectedVersion.Exact(mustStreamVer(Long.MaxValue)),
            Chunk(ev("e-over"))
          )
        )
        overflowGp <- Abort.run[EventStoreError](
          store.append(
            mustStreamId("other-stream"),
            ExpectedVersion.NoStream,
            Chunk(ev("e-over-gp"))
          )
        )
        // readAll(afterPosition = Long.MaxValue) returns empty while open
        afterMax <- store.readAll(
          ReadAllOptions(afterPosition = Maybe.Present(mustGlobalPos(Long.MaxValue)))
        )
        finalTicks <- ticks.get
      yield
        assert(retryMax.nextExpectedVersion == Maybe.Present(mustStreamVer(Long.MaxValue)))
        assert(retryMax.lastGlobalPosition == Maybe.Present(mustGlobalPos(Long.MaxValue)))
        assert(overflowSv match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("overflow")
          case _                                                 => false)
        assert(overflowGp match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("overflow")
          case _                                                 => false)
        assert(afterMax.isEmpty)
        assert(finalTicks == 0)
    }

    "canonicalizes BigNum identically across AppendResult, readStream, readAll, and positional retry" in {
      for
        cfg <- Sync.defer(makeConfig("canon-db"))
        backend <- InMemoryIdbBackend.init(cfg)
        canonEng <- IndexedDbEngine.init(cfg, backend)
        store = canonEng.eventStore
        stream = mustStreamId("canon-stream")
        bigPayload = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "whole" -> Structure.Value.BigNum(BigDecimal(1)),
              "frac" -> Structure.Value.BigNum(BigDecimal("1.25"))
            )
          )
        )
        expectedCanon = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "whole" -> Structure.Value.Integer(1L),
              "frac" -> Structure.Value.Decimal(1.25)
            )
          )
        )
        batch = Chunk(
          ProposedEvent(mustEventId("c-1"), mustEventType("CanonEv"), payload = bigPayload)
        )
        first <- store.append(stream, ExpectedVersion.NoStream, batch)
        readStream <- store.readStream(stream)
        readAll <- store.readAll()
        retried <- store.append(stream, ExpectedVersion.NoStream, batch)
      yield
        assert(first.recordedEvents(0).data == expectedCanon)
        assert(first.recordedEvents == readStream)
        assert(readStream == readAll)
        assert(retried == first)
    }
  }

  "Clock admission, concurrency, binary isolation, and closed-first lifecycle" - {
    "honors scoped EventClock.fromKyoClock, orders concurrent writer timestamps, and fails panicking clocks only on admission" in {
      for
        // 1. Scoped Kyo Clock.withTimeControl
        cfgKyo = makeConfig("kyo-clock-db", EventClock.fromKyoClock)
        bKyo <- InMemoryIdbBackend.init(cfgKyo)
        eKyo <- IndexedDbEngine.init(cfgKyo, bKyo)
        sKyo = eKyo.eventStore
        rKyo <- Clock.withTimeControl { control =>
          for
            _ <- control.set(Instant.fromJava(java.time.Instant.ofEpochMilli(55_555L)))
            res <- sKyo.append(mustStreamId("s"), ExpectedVersion.NoStream, Chunk(ev("k-1")))
          yield res
        }
        // 2. Panicking clock: conflict/empty skips clock; admitted append aborts cleanly with StorageError
        panicking = EventClock(Sync.defer(throw new IllegalStateException("clock-kaboom")))
        cfgPanic = makeConfig("panic-clock-db", panicking)
        bPanic <- InMemoryIdbBackend.init(cfgPanic)
        ePanic <- IndexedDbEngine.init(cfgPanic, bPanic)
        sPanic = ePanic.eventStore
        emptyOk <- sPanic.append(mustStreamId("p"), ExpectedVersion.NoStream, Chunk.empty)
        conflictOk <- Abort.run[EventStoreError](
          sPanic.append(mustStreamId("p"), ExpectedVersion.StreamExists, Chunk(ev("p-1")))
        )
        admittedFail <- Abort.run[EventStoreError](
          sPanic.append(mustStreamId("p"), ExpectedVersion.NoStream, Chunk(ev("p-1")))
        )
        // 3. Concurrent writers + disjoint checkpoint writers have monotonic timestamps matching globalPosition
        seq <- AtomicInt.init(0)
        monoClock = EventClock(
          seq.incrementAndGet.map(n =>
            Timestamp.parse(n.toLong).fold(e => throw new AssertionError(e.toString), identity)
          )
        )
        cfgConc = makeConfig("conc-engine-db", monoClock)
        bConc <- InMemoryIdbBackend.init(cfgConc)
        engConc <- IndexedDbEngine.init(cfgConc, bConc)
        _ <- Async.collectAll(
          (1 to 20).map { i =>
            engConc.eventStore.append(
              mustStreamId("shared"),
              ExpectedVersion.Any,
              Chunk(ev(s"conc-$i", i.toLong))
            )
          }
        )
        _ <- Async.gather(
          engConc.eventStore
            .append(mustStreamId("s-a"), ExpectedVersion.NoStream, Chunk(ev("sa-1"))),
          engConc.checkpointStore.save(mustProjName("cp-1"), mustGlobalPos(10L))
        )
        allShared <- engConc.eventStore.readStream(mustStreamId("shared"))
        cpSaved <- engConc.checkpointStore.load(mustProjName("cp-1"))
        // 4. Binary slice isolation for events and snapshots
        backing = Chunk[Byte](97.toByte, 0x00.toByte, 0x7f.toByte, 0xff.toByte, 98.toByte)
        slice = backing.drop(1).take(3)
        binPayload = Payload.Binary(slice, mustContentType("application/octet-stream"))
        binStream = mustStreamId("bin-iso")
        binAppended <- engConc.eventStore.append(
          binStream,
          ExpectedVersion.NoStream,
          Chunk(ProposedEvent(mustEventId("bin-1"), mustEventType("BinEv"), payload = binPayload))
        )
        binRead <- engConc.eventStore.readStream(binStream)
        _ <- engConc.snapshotStore.save(
          Snapshot(binStream, mustStreamVer(1L), SchemaVersion.first, binPayload, fixedTs)
        )
        snapRead <- engConc.snapshotStore.load(binStream)
      yield
        assert(rKyo.recordedEvents(0).recordedAt.epochMillis == 55_555L)
        assert(emptyOk.recordedEvents.isEmpty)
        assert(conflictOk match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(admittedFail match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("clock-kaboom")
          case _                                                 => false)
        assert(allShared.length == 20)
        // Strict commit-order timestamps: ts(i) == globalPosition(i)
        assert(allShared.map(_.recordedAt.epochMillis) == Chunk.from(1L to 20L))
        assert(cpSaved == Maybe.Present(mustGlobalPos(10L)))
        assert(binAppended.recordedEvents(0).data == binPayload)
        assert(binRead(0).data == binPayload)
        assert(snapRead.exists(_.payload == binPayload))
    }

    "rejects every operation after Explicit, VersionChange, and Abnormal close including readAll(Long.MaxValue)" in {
      def verifyAllFailClosed(
          reason: IndexedDbCloseReason,
          secondReason: IndexedDbCloseReason
      ): Unit < Async =
        val cfg = makeConfig(s"closed-$reason")
        for
          backend <- InMemoryIdbBackend.init(cfg)
          engine <- IndexedDbEngine.init(cfg, backend)
          _ <- backend.closeWithReason(reason)
          _ <- backend.closeWithReason(secondReason)
          _ <- engine.close
          isClosed <- engine.isClosed
          recordedReason <- engine.closeReason
          r1 <- Abort.run[EventStoreError](
            engine.eventStore.append(mustStreamId("s"), ExpectedVersion.NoStream, Chunk(ev("e1")))
          )
          r2 <- Abort.run[EventStoreError](engine.eventStore.readStream(mustStreamId("s")))
          r3 <- Abort.run[EventStoreError](
            engine.eventStore.readAll(
              ReadAllOptions(afterPosition = Maybe.Present(mustGlobalPos(Long.MaxValue)))
            )
          )
          r4 <- Abort.run[EventStoreError](engine.eventStore.streamVersion(mustStreamId("s")))
          r5 <- Abort.run[EventStoreError](engine.checkpointStore.load(mustProjName("p")))
          r6 <- Abort.run[EventStoreError](
            engine.checkpointStore.save(mustProjName("p"), mustGlobalPos(1L))
          )
          r7 <- Abort.run[EventStoreError](engine.snapshotStore.load(mustStreamId("s")))
          r8 <- Abort.run[EventStoreError](
            engine.snapshotStore.save(
              Snapshot(
                mustStreamId("s"),
                mustStreamVer(1L),
                SchemaVersion.first,
                Payload.Binary(Chunk(1.toByte), mustContentType("application/octet-stream")),
                fixedTs
              )
            )
          )
        yield
          assert(isClosed)
          assert(recordedReason == Maybe.Present(reason))
          Chunk(r1, r2, r3, r4, r5, r6, r7, r8).foreach { r =>
            assert(r match
              case Result.Failure(EventStoreError.StorageError(_)) => true
              case _                                               => false)
          }
          ()

      for
        _ <- verifyAllFailClosed(IndexedDbCloseReason.Explicit, IndexedDbCloseReason.Abnormal)
        _ <- verifyAllFailClosed(IndexedDbCloseReason.VersionChange, IndexedDbCloseReason.Explicit)
        _ <- verifyAllFailClosed(IndexedDbCloseReason.Abnormal, IndexedDbCloseReason.VersionChange)
      yield assert(true)
    }
  }
end IndexedDbEngineTest
