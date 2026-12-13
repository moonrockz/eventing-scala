package moonrockz.eventing.memory

import kyo.AtomicInt
import moonrockz.eventing.Timestamp
import moonrockz.eventing.conformance.ConformanceAssert
import moonrockz.eventing.conformance.ConformanceChecks
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class InMemoryEventStoreConformanceTest extends EventStoreConformanceSuite:
  private val startTimestamp: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val harness
      : ConformanceHarness[InMemoryEventStore, InMemoryCheckpointStore, InMemorySnapshotStore] =
    ConformanceHarness(
      createFixture = for
        clock <- FakeClock.init(startTimestamp)
        eventStore <- InMemoryEventStore.init(clock.clock)
        checkpointStore <- InMemoryCheckpointStore.init
        snapshotStore <- InMemorySnapshotStore.init
      yield ConformanceFixture(eventStore, checkpointStore, snapshotStore, clock)
    )

  registerConformanceChecks("InMemoryEventStore conformance", harness)

  "InMemoryEventStore aggregate conformance entry point" - {
    "runs all seven conformance checks with 7 isolated fixture creations and 7 cleanups" in {
      for
        created <- AtomicInt.init(0)
        cleaned <- AtomicInt.init(0)
        countingHarness = ConformanceHarness(
          createFixture =
            for
              _ <- created.incrementAndGet
              clock <- FakeClock.init(startTimestamp)
              eventStore <- InMemoryEventStore.init(clock.clock)
              checkpointStore <- InMemoryCheckpointStore.init
              snapshotStore <- InMemorySnapshotStore.init
            yield ConformanceFixture(
              eventStore = eventStore,
              checkpointStore = checkpointStore,
              snapshotStore = snapshotStore,
              clock = clock,
              cleanup = cleaned.incrementAndGet.unit
            )
        )
        _ <-
          given ConformanceAssert = conformanceAssert
          ConformanceChecks.runAllConformanceChecks(countingHarness)
        totalCreated <- created.get
        totalCleaned <- cleaned.get
      yield
        assert(totalCreated == 7)
        assert(totalCleaned == 7)
    }
  }
end InMemoryEventStoreConformanceTest
