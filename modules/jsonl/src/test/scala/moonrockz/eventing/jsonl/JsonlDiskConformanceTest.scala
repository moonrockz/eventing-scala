package moonrockz.eventing.jsonl

import kyo.*
import moonrockz.eventing.*
import moonrockz.eventing.conformance.ConformanceAssert
import moonrockz.eventing.conformance.ConformanceChecks
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class JsonlDiskConformanceTest extends EventStoreConformanceSuite:
  private def harnessFor(
      layout: JsonlLayout,
      closeCounter: Maybe[AtomicInt] = Maybe.empty
  ): ConformanceHarness[
    JsonlEventStore[OsFileSystem],
    JsonlCheckpointStore[OsFileSystem],
    JsonlSnapshotStore[OsFileSystem]
  ] =
    ConformanceHarness {
      for
        tempHandle <- Abort
          .run[FileSystemException](
            FileSystem.host.tempDir(s"eventing-jsonl-conf-${layout.asString}-")
          )
          .map {
            case Result.Success(h)   => h
            case Result.Failure(err) =>
              Abort.fail(EventStoreError.StorageError(s"tempDir failed: ${err.getMessage}"))
            case Result.Panic(cause) => Abort.panic(cause)
          }
        _ <- Scope.ensure {
          Async.uninterruptible {
            Abort.run[FileSystemException](FileSystem.host.removeAll(tempHandle.path)).unit
          }
        }
        ts <- Abort.get(
          Timestamp
            .parse(1_700_000_000_000L)
            .left
            .map(err => EventStoreError.StorageError(err.toString))
        )
        clock <- FakeClock.init(ts)
        rootDir <- Abort.get(
          JsonlRootDir
            .parse(OsFileSystem.pathString(tempHandle.path))
            .left
            .map(err => EventStoreError.StorageError(err.toString))
        )
        config = JsonlConfig
          .directory(rootDir, clock.clock, layout)
          .withSyncPolicy(SyncPolicy.NoSync)
        store <- Abort
          .run[JsonlOpenError](JsonlStore.openOs(config))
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

  private def runAllChecks(
      harness: ConformanceHarness[
        JsonlEventStore[OsFileSystem],
        JsonlCheckpointStore[OsFileSystem],
        JsonlSnapshotStore[OsFileSystem]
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

  registerConformanceChecks(
    "JsonlStore (OsFileSystem, SingleLog) disk conformance",
    harnessFor(JsonlLayout.SingleLog)
  )

  registerConformanceChecks(
    "JsonlStore (OsFileSystem, PerStream) disk conformance",
    harnessFor(JsonlLayout.PerStream)
  )

  "JsonlStore OS disk conformance fixture lifecycle" - {
    "executes all 14 checks and invokes store.close exactly 14 times across both layouts on real disk" in {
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
end JsonlDiskConformanceTest
