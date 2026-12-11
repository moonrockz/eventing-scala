package moonrockz.eventing.conformance

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.Chunk
import kyo.Fiber
import kyo.Latch
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

class ConformanceHarnessTest extends EventStoreConformanceSuite:
  private val noopStore: EventStore = new EventStore:
    def append(
        streamId: StreamId,
        expectedVersion: ExpectedVersion,
        events: Chunk[ProposedEvent],
        streamType: Maybe[StreamType]
    ): AppendResult < (Async & Abort[EventStoreError]) =
      AppendResult(streamId, Maybe.empty, Maybe.empty, Chunk.empty)
    def readStream(streamId: StreamId, options: ReadStreamOptions) = Chunk.empty
    def readAll(options: ReadAllOptions) = Chunk.empty
    def streamVersion(streamId: StreamId) = Maybe.empty

  private val noopCheckpoints: CheckpointStore = new CheckpointStore:
    def load(projection: ProjectionName) = Maybe.empty
    def save(projection: ProjectionName, position: GlobalPosition) = ()

  private val noopSnapshots: SnapshotStore = new SnapshotStore:
    def load(streamId: StreamId) = Maybe.empty
    def save(snapshot: Snapshot) = ()

  "ConformanceHarness" - {
    "releases already-acquired Scope resources when createFixture aborts before returning a fixture" in {
      for
        acquired <- AtomicInt.init(0)
        released <- AtomicInt.init(0)
        harness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture = for
            _ <- Scope.acquireRelease(acquired.incrementAndGet)(_ => released.incrementAndGet.unit)
            _ <- Abort.fail(EventStoreError.StorageError("second resource failed"))
            clock <- FakeClock.init(Timestamp.zero)
          yield ConformanceFixture(noopStore, noopCheckpoints, noopSnapshots, clock)
        )
        res <- Abort.run[EventStoreError](ConformanceHarness.withFixture(harness)(_ => ()))
        acqCount <- acquired.get
        relCount <- released.get
      yield
        assert(res == Result.Failure(EventStoreError.StorageError("second resource failed")))
        assert(acqCount == 1)
        assert(relCount == 1)
    }

    "releases already-acquired Scope resources when createFixture or body is interrupted" in {
      for
        acqBefore <- AtomicInt.init(0)
        relBefore <- AtomicInt.init(0)
        enteredCreate <- Latch.init(1)
        blockCreate <- Latch.init(1)
        releasedCreate <- Latch.init(1)
        createHarness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture = for
            _ <- Scope.acquireRelease(acqBefore.incrementAndGet)(_ =>
              relBefore.incrementAndGet.flatMap(_ => releasedCreate.release.unit)
            )
            _ <- enteredCreate.release
            _ <- blockCreate.await
            clock <- FakeClock.init(Timestamp.zero)
          yield ConformanceFixture(noopStore, noopCheckpoints, noopSnapshots, clock)
        )
        fiber1 <- Fiber.initUnscoped(ConformanceHarness.withFixture(createHarness)(_ => ()))
        _ <- enteredCreate.await
        _ <- fiber1.interrupt
        _ <- releasedCreate.await
        acq1 <- acqBefore.get
        rel1 <- relBefore.get
        acqBody <- AtomicInt.init(0)
        relBody <- AtomicInt.init(0)
        cleanupBody <- AtomicInt.init(0)
        enteredBody <- Latch.init(1)
        blockBody <- Latch.init(1)
        releasedBody <- Latch.init(1)
        cleanupDone <- Latch.init(1)
        bodyHarness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture =
            for
              _ <- Scope.acquireRelease(acqBody.incrementAndGet)(_ =>
                relBody.incrementAndGet.flatMap(_ => releasedBody.release.unit)
              )
              clock <- FakeClock.init(Timestamp.zero)
            yield ConformanceFixture(
              noopStore,
              noopCheckpoints,
              noopSnapshots,
              clock,
              cleanup = cleanupBody.incrementAndGet.flatMap(_ => cleanupDone.release.unit)
            )
        )
        fiber2 <- Fiber.initUnscoped(
          ConformanceHarness.withFixture(bodyHarness) { _ =>
            for
              _ <- enteredBody.release
              _ <- blockBody.await
            yield ()
          }
        )
        _ <- enteredBody.await
        _ <- fiber2.interrupt
        _ <- releasedBody.await
        _ <- cleanupDone.await
        acq2 <- acqBody.get
        rel2 <- relBody.get
        clean2 <- cleanupBody.get
      yield
        assert(acq1 == 1)
        assert(rel1 == 1)
        assert(acq2 == 1)
        assert(rel2 == 1)
        assert(clean2 == 1)
    }

    "completes asynchronous fixture.cleanup uninterruptibly when interrupted after cleanup starts" in {
      for
        cleanupStarted <- Latch.init(1)
        allowFinish <- Latch.init(1)
        cleanupFinished <- Latch.init(1)
        cleanupCompleted <- AtomicInt.init(0)
        harness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture = FakeClock.init(Timestamp.zero).map { clock =>
            ConformanceFixture(
              eventStore = noopStore,
              checkpointStore = noopCheckpoints,
              snapshotStore = noopSnapshots,
              clock = clock,
              cleanup = for
                _ <- cleanupStarted.release
                _ <- allowFinish.await
                _ <- cleanupCompleted.incrementAndGet
                _ <- cleanupFinished.release
              yield ()
            )
          }
        )
        fiber <- Fiber.initUnscoped(ConformanceHarness.withFixture(harness)(_ => ()))
        _ <- cleanupStarted.await
        _ <- fiber.interrupt
        _ <- allowFinish.release
        _ <- cleanupFinished.await
        completed <- cleanupCompleted.get
      yield assert(completed == 1)
    }

    "runs explicit cleanup and preserves AssertionFailed panic as primary when body fails an assertion" in {
      val cleanupErr = EventStoreError.StorageError("cleanup failed after assertion")
      val assertionPanic = new AssertionError("simulated assertion failure")

      for
        cleanupCalls <- AtomicInt.init(0)
        harness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture = FakeClock.init(Timestamp.zero).map { clock =>
            ConformanceFixture(
              eventStore = noopStore,
              checkpointStore = noopCheckpoints,
              snapshotStore = noopSnapshots,
              clock = clock,
              cleanup = cleanupCalls.incrementAndGet.flatMap(_ => Abort.fail(cleanupErr))
            )
          }
        )
        res <- Abort.run[EventStoreError](
          ConformanceHarness.withFixture(harness)(_ => Abort.panic(assertionPanic))
        )
        totalCleanups <- cleanupCalls.get
      yield
        assert(res == Result.Panic(assertionPanic))
        assert(totalCleanups == 1)
    }

    "propagates cleanup-only failure and preserves body failure as primary when both fail" in {
      val bodyErr = EventStoreError.StorageError("body failed")
      val cleanupErr = EventStoreError.StorageError("cleanup failed")

      for
        cleanupCalls <- AtomicInt.init(0)
        harness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
          createFixture = FakeClock.init(Timestamp.zero).map { clock =>
            ConformanceFixture(
              eventStore = noopStore,
              checkpointStore = noopCheckpoints,
              snapshotStore = noopSnapshots,
              clock = clock,
              cleanup = cleanupCalls.incrementAndGet.flatMap(_ => Abort.fail(cleanupErr))
            )
          }
        )
        cleanupOnlyRes <- Abort.run[EventStoreError](
          ConformanceHarness.withFixture(harness)(_ => ())
        )
        bothFailRes <- Abort.run[EventStoreError](
          ConformanceHarness.withFixture(harness)(_ => Abort.fail(bodyErr))
        )
        totalCleanups <- cleanupCalls.get
      yield
        assert(cleanupOnlyRes == Result.Failure(cleanupErr))
        assert(bothFailRes == Result.Failure(bodyErr))
        assert(totalCleanups == 2)
    }

    "counts passing ConformanceAssert observations as real kyo-test assertions" in {
      conformanceAssert.check(
        true,
        "passing observation alone satisfies kyo-test assertion requirement"
      )
    }

    "fails with AssertionFailed on failing observations and catches a store rejecting empty NoStream appends" in {
      val rejectingEmptyStore = new EventStore:
        def append(
            streamId: StreamId,
            expectedVersion: ExpectedVersion,
            events: Chunk[ProposedEvent],
            streamType: Maybe[StreamType]
        ): AppendResult < (Async & Abort[EventStoreError]) =
          if events.isEmpty then Abort.fail(EventStoreError.StorageError("empty batch rejected"))
          else AppendResult(streamId, Maybe.empty, Maybe.empty, Chunk.empty)
        def readStream(streamId: StreamId, options: ReadStreamOptions) = Chunk.empty
        def readAll(options: ReadAllOptions) = Chunk.empty
        def streamVersion(streamId: StreamId) = Maybe.empty

      val harness = ConformanceHarness[EventStore, CheckpointStore, SnapshotStore](
        createFixture = FakeClock.init(Timestamp.zero).map { clock =>
          ConformanceFixture(rejectingEmptyStore, noopCheckpoints, noopSnapshots, clock)
        }
      )

      val scope = summon[AssertScope]
      given ca: ConformanceAssert = conformanceAssert
      val failedResult = Result.catching[AssertionFailed](
        ca.check(false, "failing observation triggers AssertionFailed")
      )
      val capturedFailure = failedResult match
        case Result.Failure(err) =>
          scope.remove(err)
          err.getMessage.contains("failing observation triggers AssertionFailed") ||
          err.diagram.contains("failing observation triggers AssertionFailed")
        case _ => false

      Abort
        .run[EventStoreError](ConformanceChecks.checkOptimisticConcurrency(harness))
        .map { res =>
          assert(capturedFailure)
          assert(res == Result.Failure(EventStoreError.StorageError("empty batch rejected")))
        }
    }
  }
end ConformanceHarnessTest
