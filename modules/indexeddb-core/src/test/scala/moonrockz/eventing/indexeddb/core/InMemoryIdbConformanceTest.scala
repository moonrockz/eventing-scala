package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class InMemoryIdbConformanceTest extends EventStoreConformanceSuite:

  private def mustOk[E, A](res: Result[E, A]): A =
    res match
      case Result.Success(v) => v
      case Result.Failure(e) => throw new AssertionError(e.toString)
      case Result.Panic(ex)  => throw new AssertionError(ex.toString, ex)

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
          .mapFailure(e => EventStoreError.StorageError(e.toString))
      )
      cfg <- Abort.get(
        IndexedDbConfig
          .parse(database = dbName, clock = fakeClock.clock)
          .mapFailure(e => EventStoreError.StorageError(e.toString))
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
      val dbName = mustOk(IndexedDbName.parse("untyped-filter"))
      for
        clock <- FakeClock.init(Timestamp.zero)
        cfg = mustOk(IndexedDbConfig.parse(database = dbName, clock = clock.clock))
        backend <- InMemoryIdbBackend.init(cfg)
        eng <- IndexedDbEngine.init(cfg, backend)
        store = eng.eventStore
        ev1 = ProposedEvent(
          mustOk(EventId.parse("u-1")),
          mustOk(EventType.parse("Untyped")),
          payload = Payload.Json(Structure.Value.Integer(1L))
        )
        ev2 = ProposedEvent(
          mustOk(EventId.parse("t-1")),
          mustOk(EventType.parse("Typed")),
          payload = Payload.Json(Structure.Value.Integer(2L))
        )
        stAcct = mustOk(StreamType.parse("account"))
        _ <- store.append(
          mustOk(StreamId.parse("s-untyped")),
          ExpectedVersion.NoStream,
          Chunk(ev1)
        )
        _ <- store.append(
          mustOk(StreamId.parse("s-typed")),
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
