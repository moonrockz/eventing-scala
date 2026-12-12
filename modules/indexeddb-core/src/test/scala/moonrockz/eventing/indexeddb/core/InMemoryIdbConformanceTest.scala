package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Chunk
import kyo.Maybe
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class InMemoryIdbConformanceTest extends EventStoreConformanceSuite:

  private val harness: ConformanceHarness[
    IndexedDbEventStore[InMemoryIdbBackend],
    IndexedDbCheckpointStore[InMemoryIdbBackend],
    IndexedDbSnapshotStore[InMemoryIdbBackend]
  ] = ConformanceHarness {
    for
      fakeClock <- FakeClock.init(Timestamp.zero)
      dbName <- Abort.get(
        IndexedDbName
          .parse("in-memory-conformance")
          .left
          .map(e => EventStoreError.StorageError(e.toString))
      )
      cfg <- Abort.get(
        IndexedDbConfig
          .parse(database = dbName, clock = fakeClock.clock)
          .left
          .map(e => EventStoreError.StorageError(e.toString))
      )
      backend <- InMemoryIdbBackend.init(cfg)
      engine <- IndexedDbEngine.init(cfg, backend)
    yield ConformanceFixture(
      eventStore = engine.eventStore,
      checkpointStore = engine.checkpointStore,
      snapshotStore = engine.snapshotStore,
      clock = fakeClock,
      cleanup = engine.close
    )
  }

  registerConformanceChecks("InMemoryIdbConformance", harness)

  "InMemoryIdb extra stream-type and lifecycle checks" - {
    "excludes untyped streams cleanly during StreamType-filtered readAll" in {
      val dbName =
        IndexedDbName
          .parse("untyped-filter")
          .fold(e => throw new AssertionError(e.toString), identity)
      for
        clock <- FakeClock.init(Timestamp.zero)
        cfg = IndexedDbConfig
          .parse(database = dbName, clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        backend <- InMemoryIdbBackend.init(cfg)
        eng <- IndexedDbEngine.init(cfg, backend)
        store = eng.eventStore
        ev1 = ProposedEvent(
          EventId.parse("u-1").fold(e => throw new AssertionError(e.toString), identity),
          EventType.parse("Untyped").fold(e => throw new AssertionError(e.toString), identity),
          payload = Payload.Json(Structure.Value.Integer(1L))
        )
        ev2 = ProposedEvent(
          EventId.parse("t-1").fold(e => throw new AssertionError(e.toString), identity),
          EventType.parse("Typed").fold(e => throw new AssertionError(e.toString), identity),
          payload = Payload.Json(Structure.Value.Integer(2L))
        )
        stAcct = StreamType
          .parse("account")
          .fold(e => throw new AssertionError(e.toString), identity)
        _ <- store.append(
          StreamId.parse("s-untyped").fold(e => throw new AssertionError(e.toString), identity),
          ExpectedVersion.NoStream,
          Chunk(ev1)
        )
        _ <- store.append(
          StreamId.parse("s-typed").fold(e => throw new AssertionError(e.toString), identity),
          ExpectedVersion.NoStream,
          Chunk(ev2),
          Maybe.Present(stAcct)
        )
        all <- store.readAll()
        typedOnly <- store.readAll(ReadAllOptions(streamType = Maybe.Present(stAcct)))
        _ <- backend.close
        closed <- backend.isClosed
      yield
        assert(all.length == 2)
        assert(typedOnly.length == 1)
        assert(typedOnly(0).eventId == ev2.eventId)
        assert(closed)
    }
  }
end InMemoryIdbConformanceTest
