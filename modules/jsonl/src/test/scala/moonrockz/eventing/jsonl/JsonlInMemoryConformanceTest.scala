package moonrockz.eventing.jsonl

import JsonlTestSupport.*

import kyo.*
import moonrockz.eventing.*
import moonrockz.eventing.conformance.ConformanceAssert
import moonrockz.eventing.conformance.ConformanceChecks
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class JsonlInMemoryConformanceTest extends EventStoreConformanceSuite:
  private def harnessFor(
      layout: JsonlLayout,
      closeCounter: Maybe[AtomicInt] = Maybe.empty
  ): ConformanceHarness[
    JsonlEventStore[InMemoryFileSystem],
    JsonlCheckpointStore[InMemoryFileSystem],
    JsonlSnapshotStore[InMemoryFileSystem]
  ] =
    ConformanceHarness {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(Timestamp.parse(1_700_000_000_000L).mustOk)
        rootDir = JsonlRootDir.parse(s"/in-memory-conformance/${layout.asString}").mustOk
        config = JsonlConfig.directory(rootDir, clock.clock, layout)
        store <- Abort
          .run[JsonlOpenError](JsonlStore.open(fs, config))
          .map {
            case Result.Success(s)   => s
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.toString))
            case Result.Panic(cause) => Abort.panic(cause)
          }
      yield ConformanceFixture(
        eventStore = store.eventStore,
        checkpointStore = store.checkpointStore,
        snapshotStore = store.snapshotStore,
        clock = clock,
        cleanup = store.close.map { _ =>
          closeCounter match
            case Maybe.Present(counter) => counter.incrementAndGet.unit
            case Maybe.Absent           => ()
        }
      )
    }

  registerConformanceChecks(
    "JsonlStore (InMemoryFileSystem, SingleLog) conformance",
    harnessFor(JsonlLayout.SingleLog)
  )

  registerConformanceChecks(
    "JsonlStore (InMemoryFileSystem, PerStream) conformance",
    harnessFor(JsonlLayout.PerStream)
  )

  private def runAllChecks(
      harness: ConformanceHarness[
        JsonlEventStore[InMemoryFileSystem],
        JsonlCheckpointStore[InMemoryFileSystem],
        JsonlSnapshotStore[InMemoryFileSystem]
      ]
  )(using ConformanceAssert): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- ConformanceChecks.checkOptimisticConcurrency(harness)
      _ <- ConformanceChecks.checkStreamOrderingAndPagination(harness)
      _ <- ConformanceChecks.checkIdempotentRetryAndDuplicateIds(harness)
      _ <- ConformanceChecks.checkReadAllOrderingAndFiltering(harness)
      _ <- ConformanceChecks.checkReadTimeUpcasting(harness)
      _ <- ConformanceChecks.checkCheckpointAndCatchUp(harness)
      _ <- ConformanceChecks.checkSnapshotAndReloadEquivalence(harness)
    yield ()

  "JsonlStore InMemory conformance fixture lifecycle" - {
    "executes all 14 checks and invokes store.close exactly 14 times across both layouts" in {
      given ConformanceAssert = conformanceAssert
      for
        closes <- AtomicInt.init(0)
        singleHarness = harnessFor(JsonlLayout.SingleLog, Maybe.Present(closes))
        perHarness = harnessFor(JsonlLayout.PerStream, Maybe.Present(closes))
        _ <- runAllChecks(singleHarness)
        _ <- runAllChecks(perHarness)
        totalCloses <- closes.get
      yield assert(totalCloses == 14)
    }
  }
end JsonlInMemoryConformanceTest
