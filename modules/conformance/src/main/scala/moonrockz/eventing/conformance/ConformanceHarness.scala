package moonrockz.eventing.conformance

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.Scope
import kyo.test.*
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.EventStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.SnapshotStore
import moonrockz.eventing.testing.FakeClock

/** Assertion bridge connecting standalone conformance checks to `kyo-test`'s protected `assert`. */
trait ConformanceAssert:
  /** Evaluates `condition` as a real test assertion with diagnostic `message` on failure. */
  def check(condition: Boolean, message: => String): Unit

/** Isolated per-case store instances, deterministic `FakeClock`, and optional cleanup hook supplied
  * by a `ConformanceHarness`.
  */
final case class ConformanceFixture[
    ES <: EventStore,
    CS <: CheckpointStore,
    SS <: SnapshotStore
](
    eventStore: ES,
    checkpointStore: CS,
    snapshotStore: SS,
    clock: FakeClock,
    cleanup: Unit < (Async & Abort[EventStoreError]) = ()
)

/** Reusable backend-agnostic factory harness that creates a fresh isolated `ConformanceFixture`
  * inside a harness-owned `Scope` for every conformance check.
  *
  * Resources acquired through `Scope` inside `createFixture` are released automatically even if
  * fixture construction aborts or interrupts before returning a fixture. Explicit `cleanup` runs
  * after every check body, preserving body failure as primary while propagating cleanup-only
  * failures.
  */
final case class ConformanceHarness[
    ES <: EventStore,
    CS <: CheckpointStore,
    SS <: SnapshotStore
](
    createFixture: ConformanceFixture[ES, CS, SS] < (Async & Scope & Abort[EventStoreError])
)

object ConformanceHarness:
  private[conformance] def withFixture[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore,
      A
  ](
      harness: ConformanceHarness[ES, CS, SS]
  )(
      body: ConformanceFixture[ES, CS, SS] => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    Scope.run {
      harness.createFixture.flatMap { fixture =>
        AtomicBoolean.init(false).flatMap { cleanupRan =>
          val fallbackCleanup: Unit < Async =
            cleanupRan.compareAndSet(false, true).flatMap { shouldRun =>
              if shouldRun then Abort.run[EventStoreError](fixture.cleanup).unit
              else ()
            }

          Scope.ensure(fallbackCleanup).flatMap { _ =>
            Abort.run[EventStoreError](body(fixture)).flatMap { bodyRes =>
              cleanupRan.compareAndSet(false, true).flatMap { shouldRun =>
                val cleanupEffect: Unit < (Async & Abort[EventStoreError]) =
                  if shouldRun then fixture.cleanup
                  else ()
                Abort.run[EventStoreError](cleanupEffect).flatMap { cleanupRes =>
                  bodyRes.fold[A < (Async & Abort[EventStoreError])](
                    value =>
                      cleanupRes.fold[A < (Async & Abort[EventStoreError])](
                        _ => value,
                        err => Abort.fail(err),
                        cause => Abort.panic(cause)
                      ),
                    err => Abort.fail(err),
                    cause => Abort.panic(cause)
                  )
                }
              }
            }
          }
        }
      }
    }
end ConformanceHarness

/** Reusable `kyo-test` suite base that bridges protected `assert` into `ConformanceAssert` and
  * registers all seven shared `EventStore` conformance checks as named test leaves.
  */
abstract class EventStoreConformanceSuite extends Test[Any]:
  /** Bridges this suite's protected `assert` into `ConformanceAssert`. */
  protected def conformanceAssert(using AssertScope): ConformanceAssert =
    new ConformanceAssert:
      def check(condition: Boolean, message: => String): Unit =
        if condition then assert(condition)
        else fail(message)

  /** Registers all seven shared conformance checks under `suiteName` as distinct `kyo-test` leaves.
    */
  protected def registerConformanceChecks[
      ES <: EventStore,
      CS <: CheckpointStore,
      SS <: SnapshotStore
  ](
      suiteName: String,
      harness: ConformanceHarness[ES, CS, SS]
  ): Unit =
    suiteName - {
      "passes optimistic concurrency conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkOptimisticConcurrency(harness)
      }
      "passes stream ordering and pagination conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkStreamOrderingAndPagination(harness)
      }
      "passes idempotent retry and duplicate EventId conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkIdempotentRetryAndDuplicateIds(harness)
      }
      "passes readAll global ordering and StreamType filtering conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkReadAllOrderingAndFiltering(harness)
      }
      "passes read-time upcasting conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkReadTimeUpcasting(harness)
      }
      "passes checkpoint and catch-up conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkCheckpointAndCatchUp(harness)
      }
      "passes snapshot and reload equivalence conformance check" in {
        given ConformanceAssert = conformanceAssert
        ConformanceChecks.checkSnapshotAndReloadEquivalence(harness)
      }
    }
end EventStoreConformanceSuite
