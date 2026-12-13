package moonrockz.eventing.memory

import kyo.Abort
import kyo.AtomicInt
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

class InMemoryEventStoreTest extends Test[Any]:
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

  private def evt(id: String, n: Long = 1L): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("mem.test.v1"),
      payload = Payload.Json(Structure.Value.Record(Chunk("n" -> Structure.Value.Integer(n))))
    )

  "InMemoryEventStore" - {
    "maintains sync and async EventStore parity and deterministic independently initialized clocks" in {
      val sid = mustStreamId("mem-parity-1")
      val accType = mustStreamType("account")
      val t0 = mustTimestamp(1_000L)

      for
        c1 <- FakeClock.init(t0)
        c2 <- FakeClock.init(t0)
        s1 <- InMemoryEventStore.init(c1.clock)
        s2 <- InMemoryEventStore.init(c2.clock)
        r1a <- s1.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(evt("p-1", 1L)),
          Maybe.Present(accType)
        )
        r2a <- s2.append(
          sid,
          ExpectedVersion.NoStream,
          Chunk(evt("p-1", 1L)),
          Maybe.Present(accType)
        )
        _ <- Abort.run[Any](c1.advance(250L))
        _ <- Abort.run[Any](c2.advance(250L))
        r1b <- s1.append(sid, ExpectedVersion.Exact(StreamVersion.first), Chunk(evt("p-2", 2L)))
        r2b <- s2.appendSync(sid, ExpectedVersion.Exact(StreamVersion.first), Chunk(evt("p-2", 2L)))
        v1 <- s1.streamVersionSync(sid)
        v2 <- s2.streamVersion(sid)
        stream1 <- s1.readStreamSync(sid)
        stream2 <- s2.readStream(sid)
        all1 <- s1.readAllSync()
        all2 <- s2.readAll()
      yield
        assert(r1a == r2a)
        assert(r1b == r2b)
        assert(v1 == v2 && v1 == Maybe.Present(mustStreamVersion(2L)))
        assert(stream1 == stream2)
        assert(all1 == all2)
        assert(stream1.map(_.recordedAt) == Chunk(mustTimestamp(1_000L), mustTimestamp(1_250L)))
    }

    "reads EventClock zero times on sequential conflicts, empty batches, retries, invalid types, duplicates, and overflows" in {
      val sid = mustStreamId("mem-clock-0")
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")

      for
        reads <- AtomicInt.init(0)
        countingClock = EventClock(
          reads.incrementAndGet.map(n => mustTimestamp(n.toLong * 100L))
        )
        store <- InMemoryEventStore.init(countingClock)

        // Empty NoStream -> 0 clock reads
        _ <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk.empty, Maybe.Present(accType))
        cAfterEmpty <- reads.get

        // Intra-batch duplicate -> 0 clock reads
        _ <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.NoStream, Chunk(evt("clk-dup"), evt("clk-dup")))
        )
        cAfterIntraDup <- reads.get

        // First real commit -> 1 clock read
        _ <- store.appendSync(
          sid,
          ExpectedVersion.NoStream,
          Chunk(evt("clk-1"), evt("clk-2")),
          Maybe.Present(accType)
        )
        cAfterFirstCommit <- reads.get

        // Sequential conflict -> 0 extra reads
        _ <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.NoStream, Chunk(evt("clk-conflict")))
        )
        // Idempotent retry -> 0 extra reads
        _ <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(evt("clk-1"), evt("clk-2")))
        // Mismatched StreamType -> 0 extra reads
        _ <- Abort.run[EventStoreError](
          store.appendSync(
            sid,
            ExpectedVersion.Exact(mustStreamVersion(2L)),
            Chunk(evt("clk-bad-type")),
            Maybe.Present(ordType)
          )
        )
        // Global duplicate EventId -> 0 extra reads
        _ <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.Any, Chunk(evt("clk-1")))
        )
        // Empty Exact(2) -> 0 extra reads
        _ <- store.appendSync(sid, ExpectedVersion.Exact(mustStreamVersion(2L)), Chunk.empty)
        cAfterNoOpsAndErrors <- reads.get
      yield
        assert(cAfterEmpty == 0)
        assert(cAfterIntraDup == 0)
        assert(cAfterFirstCommit == 1)
        assert(cAfterNoOpsAndErrors == 1)
    }

    "bounds concurrent CAS-losing contenders to at most one speculative clock read and stores only the winner" in {
      val sidConflict = mustStreamId("mem-cas-conflict")
      val sidRetry = mustStreamId("mem-cas-retry")

      for
        readsA <- AtomicInt.init(0)
        clockA = EventClock(readsA.incrementAndGet.map(n => mustTimestamp(1_000L + n.toLong)))
        storeA <- InMemoryEventStore.init(clockA)
        injectedA <- AtomicInt.init(0)
        loserConflict <- Abort.run[EventStoreError](
          storeA.appendSyncWithHook(
            streamId = sidConflict,
            expectedVersion = ExpectedVersion.NoStream,
            events = Chunk(evt("cas-loser", 2L)),
            streamType = Maybe.empty,
            beforeCas = () =>
              injectedA.incrementAndGet.flatMap { step =>
                if step == 1 then
                  // Winner commits before loser attempts CAS
                  Abort
                    .run[EventStoreError](
                      storeA.appendSync(
                        sidConflict,
                        ExpectedVersion.NoStream,
                        Chunk(evt("cas-winner", 1L))
                      )
                    )
                    .unit
                else ()
              }
          )
        )
        storedA <- storeA.readStreamSync(sidConflict)
        totalReadsA <- readsA.get

        readsB <- AtomicInt.init(0)
        clockB = EventClock(readsB.incrementAndGet.map(n => mustTimestamp(2_000L + n.toLong)))
        storeB <- InMemoryEventStore.init(clockB)
        injectedB <- AtomicInt.init(0)
        sharedEvt = evt("cas-shared", 42L)
        loserRetry <- storeB.appendSyncWithHook(
          streamId = sidRetry,
          expectedVersion = ExpectedVersion.NoStream,
          events = Chunk(sharedEvt),
          streamType = Maybe.empty,
          beforeCas = () =>
            injectedB.incrementAndGet.flatMap { step =>
              if step == 1 then
                Abort
                  .run[EventStoreError](
                    storeB.appendSync(sidRetry, ExpectedVersion.NoStream, Chunk(sharedEvt))
                  )
                  .unit
              else ()
            }
        )
        storedB <- storeB.readStreamSync(sidRetry)
        totalReadsB <- readsB.get

        // Case C: interleaved commit on an unrelated stream forces CAS retry through AppendPlan.Commit,
        // reusing the cached timestamp so total clock reads equal exactly 2 (1 per committed append)
        sidPrimary = mustStreamId("mem-cas-primary")
        sidOther = mustStreamId("mem-cas-other")
        readsC <- AtomicInt.init(0)
        clockC = EventClock(readsC.incrementAndGet.map(n => mustTimestamp(3_000L + n.toLong)))
        storeC <- InMemoryEventStore.init(clockC)
        injectedC <- AtomicInt.init(0)
        retriedCommit <- storeC.appendSyncWithHook(
          streamId = sidPrimary,
          expectedVersion = ExpectedVersion.NoStream,
          events = Chunk(evt("cas-primary", 10L)),
          streamType = Maybe.empty,
          beforeCas = () =>
            injectedC.incrementAndGet.flatMap { step =>
              if step == 1 then
                Abort
                  .run[EventStoreError](
                    storeC
                      .appendSync(sidOther, ExpectedVersion.NoStream, Chunk(evt("cas-other", 20L)))
                  )
                  .unit
              else ()
            }
        )
        storedPrimary <- storeC.readStreamSync(sidPrimary)
        storedOther <- storeC.readStreamSync(sidOther)
        totalReadsC <- readsC.get
        casAttemptsC <- injectedC.get
      yield
        // Winner committed 1 read + loser made 1 speculative read -> 2 total (1 per invocation)
        assert(
          loserConflict == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sidConflict,
              ExpectedVersion.NoStream,
              Maybe.Present(StreamVersion.first)
            )
          )
        )
        assert(storedA.map(_.eventId) == Chunk(mustEventId("cas-winner")))
        assert(totalReadsA == 2)

        // Loser observed winner's receipt with winner's timestamp (2002L), 1 speculative read on loser
        assert(storedB.size == 1)
        assert(loserRetry.recordedEvents == storedB)
        assert(totalReadsB == 2)

        // Unrelated-stream CAS contention retried AppendPlan.Commit with cached timestamp (3001L)
        assert(casAttemptsC == 2)
        assert(totalReadsC == 2)
        assert(storedOther.map(_.recordedAt) == Chunk(mustTimestamp(3_002L)))
        assert(storedPrimary.map(_.recordedAt) == Chunk(mustTimestamp(3_001L)))
        assert(retriedCommit.lastGlobalPosition == Maybe.Present(mustGlobalPosition(2L)))
        assert(retriedCommit.recordedEvents == storedPrimary)
    }

    "isolates Structure.Value.Bytes Span backing arrays on write, receipt, retry, and reads" in {
      val sid = mustStreamId("mem-bytes-iso")
      val rawTop = Array[Byte](1, 2, 3)
      val rawRec = Array[Byte](4, 5, 6)
      val rawSeq = Array[Byte](7, 8, 9)
      val rawMapKey = Array[Byte](10, 11)
      val rawMapVal = Array[Byte](12, 13)
      val rawVar = Array[Byte](14, 15)

      val nestedPayload = Payload.Json(
        Structure.Value.Record(
          Chunk(
            "top" -> Structure.Value.Bytes(Span.fromUnsafe(rawTop)),
            "nested" -> Structure.Value.Record(
              Chunk("rec" -> Structure.Value.Bytes(Span.fromUnsafe(rawRec)))
            ),
            "seq" -> Structure.Value.Sequence(
              Chunk(Structure.Value.Bytes(Span.fromUnsafe(rawSeq)))
            ),
            "map" -> Structure.Value.MapEntries(
              Chunk(
                Structure.Value.Bytes(Span.fromUnsafe(rawMapKey)) ->
                  Structure.Value.Bytes(Span.fromUnsafe(rawMapVal))
              )
            ),
            "var" -> Structure.Value.VariantCase(
              "blob",
              Structure.Value.Bytes(Span.fromUnsafe(rawVar))
            )
          )
        )
      )

      def extractTopBytes(p: Payload): Array[Byte] =
        p match
          case Payload.Json(Structure.Value.Record(fields)) =>
            fields
              .collectFirst { case ("top", Structure.Value.Bytes(s)) => s.toArrayUnsafe }
              .getOrElse(Array.emptyByteArray)
          case _ => Array.emptyByteArray

      def extractAllByteValues(v: Structure.Value): Chunk[Byte] =
        v match
          case Structure.Value.Bytes(s)     => Chunk.from(s.toArrayUnsafe)
          case Structure.Value.Record(fs)   => fs.flatMap { case (_, x) => extractAllByteValues(x) }
          case Structure.Value.Sequence(es) => es.flatMap(extractAllByteValues)
          case Structure.Value.MapEntries(es) =>
            es.flatMap { case (k, x) => extractAllByteValues(k) ++ extractAllByteValues(x) }
          case Structure.Value.VariantCase(_, x) => extractAllByteValues(x)
          case _                                 => Chunk.empty

      val expectedBytes = Chunk[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        proposed = ProposedEvent(
          eventId = mustEventId("iso-1"),
          eventType = mustEventType("iso.bytes.v1"),
          payload = nestedPayload
        )
        receipt <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(proposed))
        // Mutate every caller-retained input array
        _ =
          rawTop(0) = 99
          rawRec(0) = 99
          rawSeq(0) = 99
          rawMapKey(0) = 99
          rawMapVal(0) = 99
          rawVar(0) = 99
          // Also mutate the backing array retrieved from the append receipt
          receipt.recordedEvents.headOption.foreach(e => extractTopBytes(e.data)(0) = 88)
        // Retry receipt mutation
        retryReceipt <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(proposed))
        _ = retryReceipt.recordedEvents.headOption.foreach(e => extractTopBytes(e.data)(0) = 77)
        // ReadStream mutation
        read1 <- store.readStreamSync(sid)
        _ = read1.headOption.foreach(e => extractTopBytes(e.data)(0) = 66)
        // ReadAll mutation
        all1 <- store.readAllSync()
        _ = all1.headOption.foreach(e => extractTopBytes(e.data)(0) = 55)
        // Final fresh reads must still contain untouched original bytes
        read2 <- store.readStreamSync(sid)
        all2 <- store.readAllSync()
      yield
        val actualStreamBytes = read2.headOption match
          case Some(e) =>
            e.data match
              case Payload.Json(v) => extractAllByteValues(v)
              case _               => Chunk.empty
          case None => Chunk.empty
        val actualAllBytes = all2.headOption match
          case Some(e) =>
            e.data match
              case Payload.Json(v) => extractAllByteValues(v)
              case _               => Chunk.empty
          case None => Chunk.empty
        assert(actualStreamBytes == expectedBytes)
        assert(actualAllBytes == expectedBytes)
    }

    "enforces 64-bit bounds for 2^32 and Long.MaxValue and preflights version/position overflows with zero clock reads" in {
      val sid = mustStreamId("mem-64bit")
      val v2Pow32 = mustStreamVersion(1L << 32)
      val vMax = mustStreamVersion(Long.MaxValue)
      val p2Pow32 = mustGlobalPosition(1L << 32)
      val pMax = mustGlobalPosition(Long.MaxValue)

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        _ <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(evt("b-1", 1L), evt("b-2", 2L)))

        // Exact(2^32) and Exact(Long.MaxValue) must NOT truncate to index 0 and match [b-1]
        retry2Pow32 <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.Exact(v2Pow32), Chunk(evt("b-1", 1L)))
        )
        retryMax <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.Exact(vMax), Chunk(evt("b-1", 1L)))
        )

        // Forward/Backward/ReadAll bounds at 2^32 and Long.MaxValue
        fwd2Pow32 <- store.readStreamSync(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(v2Pow32))
        )
        fwdMax <- store.readStreamSync(
          sid,
          ReadStreamOptions.default.withFromVersion(Maybe.Present(vMax))
        )
        back2Pow32 <- store.readStreamSync(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(v2Pow32))
        )
        backMax <- store.readStreamSync(
          sid,
          ReadStreamOptions.default
            .withDirection(ReadDirection.Backward)
            .withFromVersion(Maybe.Present(vMax))
        )
        all2Pow32 <- store.readAllSync(
          ReadAllOptions.default.withAfterPosition(Maybe.Present(p2Pow32))
        )
        allMax <- store.readAllSync(
          ReadAllOptions.default.withAfterPosition(Maybe.Present(pMax))
        )

        // Pure overflow fixtures at StreamVersion(Long.MaxValue) and GlobalPosition(Long.MaxValue)
        clockReads <- AtomicInt.init(0)
        countingClock = EventClock(clockReads.incrementAndGet.map(_ => Timestamp.zero))
        maxVerEvent = StoredEvent(
          eventId = mustEventId("ov-ver-existing"),
          streamId = sid,
          streamType = Maybe.empty,
          streamVersion = vMax,
          globalPosition = GlobalPosition.first,
          eventType = mustEventType("ov.v1"),
          schemaVersion = SchemaVersion.first,
          recordedAt = Timestamp.zero,
          metadata = EventMetadata.empty,
          data = Payload.Json(Structure.Value.Null)
        )
        verOverflowState = InMemoryEventStoreState(
          streams = Map(sid -> Vector(maxVerEvent)),
          streamTypes = Map(sid -> Maybe.empty),
          globalLog = Vector(maxVerEvent),
          knownEventIds = Set(maxVerEvent.eventId)
        )
        verOverflowRef <- kyo.AtomicRef.init(verOverflowState)
        verOverflowStore = new InMemoryEventStore(countingClock, verOverflowRef)
        verOverflowRes <- Abort.run[EventStoreError](
          verOverflowStore.appendSync(sid, ExpectedVersion.Exact(vMax), Chunk(evt("ov-ver-new")))
        )

        maxPosEvent = StoredEvent(
          eventId = mustEventId("ov-pos-existing"),
          streamId = sid,
          streamType = Maybe.empty,
          streamVersion = StreamVersion.first,
          globalPosition = pMax,
          eventType = mustEventType("ov.v1"),
          schemaVersion = SchemaVersion.first,
          recordedAt = Timestamp.zero,
          metadata = EventMetadata.empty,
          data = Payload.Json(Structure.Value.Null)
        )
        posOverflowState = InMemoryEventStoreState(
          streams = Map(sid -> Vector(maxPosEvent)),
          streamTypes = Map(sid -> Maybe.empty),
          globalLog = Vector(maxPosEvent),
          knownEventIds = Set(maxPosEvent.eventId)
        )
        posOverflowRef <- kyo.AtomicRef.init(posOverflowState)
        posOverflowStore = new InMemoryEventStore(countingClock, posOverflowRef)
        posOverflowRes <- Abort.run[EventStoreError](
          posOverflowStore.appendSync(
            sid,
            ExpectedVersion.Exact(StreamVersion.first),
            Chunk(evt("ov-pos-new"))
          )
        )
        readsOnOverflow <- clockReads.get
      yield
        assert(
          retry2Pow32 == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.Exact(v2Pow32),
              Maybe.Present(mustStreamVersion(2L))
            )
          )
        )
        assert(
          retryMax == Result.Failure(
            EventStoreError.ConcurrencyConflict(
              sid,
              ExpectedVersion.Exact(vMax),
              Maybe.Present(mustStreamVersion(2L))
            )
          )
        )
        assert(fwd2Pow32.isEmpty)
        assert(fwdMax.isEmpty)
        assert(back2Pow32.map(_.eventId.value) == Chunk("b-2", "b-1"))
        assert(backMax.map(_.eventId.value) == Chunk("b-2", "b-1"))
        assert(all2Pow32.isEmpty)
        assert(allMax.isEmpty)
        assert(
          verOverflowRes == Result.Failure(EventStoreError.StorageError("stream version overflow"))
        )
        assert(
          posOverflowRes == Result.Failure(EventStoreError.StorageError("global position overflow"))
        )
        assert(readsOnOverflow == 0)
    }

    "supports cross-batch retries, Any/StreamExists duplicate rejection, and post-filter BatchSize on readAll" in {
      val sid = mustStreamId("mem-misc-1")
      val other = mustStreamId("mem-misc-other")
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")

      for
        clock <- FakeClock.init(Timestamp.zero)
        store <- InMemoryEventStore.init(clock.clock)
        e1 = evt("m-1", 1L)
        e2 = evt("m-2", 2L)
        _ <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(e1), Maybe.Present(accType))
        _ <- store.appendSync(
          other,
          ExpectedVersion.NoStream,
          Chunk(evt("o-1"), evt("o-2"), evt("o-3")),
          Maybe.Present(ordType)
        )
        _ <- store.appendSync(sid, ExpectedVersion.Exact(StreamVersion.first), Chunk(e2))
        _ <- store.appendSync(
          sid,
          ExpectedVersion.Exact(mustStreamVersion(2L)),
          Chunk(evt("m-3", 3L))
        )

        // Cross-batch retry spanning [e1] + [e2] at NoStream returns stored slice 1..2
        crossRetry <- store.appendSync(sid, ExpectedVersion.NoStream, Chunk(e1, e2))
        // Any & StreamExists duplicate rejection
        anyDup <- Abort.run[EventStoreError](store.appendSync(sid, ExpectedVersion.Any, Chunk(e1)))
        existsDup <- Abort.run[EventStoreError](
          store.appendSync(sid, ExpectedVersion.StreamExists, Chunk(e2))
        )
        // Post-filter BatchSize(2) on readAll skips 3 intervening order events to return 2 account events
        page <- store.readAllSync(
          ReadAllOptions.default
            .withStreamType(Maybe.Present(accType))
            .withBatchSize(Maybe.Present(mustBatchSize(2)))
        )
      yield
        assert(crossRetry.nextExpectedVersion == Maybe.Present(mustStreamVersion(2L)))
        assert(crossRetry.recordedEvents.map(_.eventId) == Chunk(e1.eventId, e2.eventId))
        assert(anyDup == Result.Failure(EventStoreError.DuplicateEventId(sid, e1.eventId)))
        assert(existsDup == Result.Failure(EventStoreError.DuplicateEventId(sid, e2.eventId)))
        assert(page.map(_.eventId.value) == Chunk("m-1", "m-2"))
    }
  }
end InMemoryEventStoreTest
