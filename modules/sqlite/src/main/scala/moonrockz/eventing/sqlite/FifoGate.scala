package moonrockz.eventing.sqlite

import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Promise
import kyo.Scope
import kyo.Sync
import kyo.`<`
import scala.collection.immutable.Queue

/** Strict non-reentrant FIFO mutual-exclusion gate with direct ownership handoff.
  *
  * Unlike a semaphore that releases a permit before waking a waiter (allowing newly arriving fibers
  * to barge ahead), `FifoGate` keeps `locked = true` when transferring ownership directly to the
  * oldest live queued waiter. Unified `Scope.ensure` cleanup is registered before mutating gate
  * state, and state transitions run inside `Async.uninterruptible`, so interruption at any point
  * never leaks ownership or orphans a waiter.
  */
private[sqlite] final class FifoGate private (
    state: AtomicRef[FifoGate.State]
):
  import FifoGate.State
  import FifoGate.Waiter

  /** Returns the current number of queued waiters (for deterministic concurrency tests). */
  private[sqlite] def waiterCount: Int < Sync =
    state.get.map(_.waiters.length)

  /** Acquires exclusive FIFO ownership, runs `body`, and releases ownership uninterruptibly on
    * exit.
    */
  def withPermit[A, S](body: => A < (Async & S)): A < (Async & S) =
    for
      acquired <- AtomicBoolean.init(false)
      waiterRef <- AtomicRef.init[Option[Waiter]](None)
      result <- Scope.run {
        for
          _ <- Scope.ensure {
            Async.uninterruptible {
              acquired.compareAndSet(true, false).map { wasAcquired =>
                if wasAcquired then release
                else
                  waiterRef.get.map {
                    case None         => ()
                    case Some(waiter) =>
                      waiter.cancelled.compareAndSet(false, true).map { weCancelledFirst =>
                        if weCancelledFirst then
                          state.updateAndGet { current =>
                            current.copy(waiters = current.waiters.filterNot(_ eq waiter))
                          }.unit
                        else
                          // `release` already won the `cancelled` CAS and handed ownership to us.
                          // Pass ownership immediately to the next live waiter so no permit is lost.
                          release
                      }
                  }
              }
            }
          }
          _ <- acquire(acquired, waiterRef)
          out <- body
        yield out
      }
    yield result

  private def modifyState[B](f: State => (State, B)): B < Sync =
    state.get.map { current =>
      val (next, out) = f(current)
      state.compareAndSet(current, next).map { updated =>
        if updated then out
        else modifyState(f)
      }
    }

  private def acquire(
      acquired: AtomicBoolean,
      waiterRef: AtomicRef[Option[Waiter]]
  ): Unit < Async =
    for
      pendingWaiter <- Async.uninterruptible {
        for
          promise <- Promise.init[Unit, Any]
          cancelled <- AtomicBoolean.init(false)
          waiter = new Waiter(promise, cancelled)
          immediate <- modifyState { current =>
            if !current.locked then (State(locked = true, current.waiters), true)
            else (State(locked = true, current.waiters.enqueue(waiter)), false)
          }
          result <-
            if immediate then acquired.set(true).map(_ => None)
            else waiterRef.set(Some(waiter)).map(_ => Some(waiter))
        yield result
      }
      _ <- (pendingWaiter match
        case None         => (): Unit < Async
        case Some(waiter) =>
          for
            _ <- waiter.ready.get
            _ <- Async.uninterruptible {
              waiterRef.set(None).andThen(acquired.set(true))
            }
          yield ()
      )
    yield ()

  private def release: Unit < Async =
    def handoffLoop: Unit < Async =
      modifyState { current =>
        current.waiters.dequeueOption match
          case Some((head, tail)) => (State(locked = true, tail), Some(head))
          case None               => (State(locked = false, Queue.empty), None)
      }.map {
        case None         => ()
        case Some(waiter) =>
          waiter.cancelled.compareAndSet(false, true).map { claimed =>
            if claimed then waiter.ready.completeUnitDiscard
            else handoffLoop
          }
      }
    handoffLoop
end FifoGate

private[sqlite] object FifoGate:
  private[sqlite] final class Waiter(
      val ready: Promise[Unit, Any],
      val cancelled: AtomicBoolean
  )

  private[sqlite] final case class State(
      locked: Boolean,
      waiters: Queue[Waiter]
  )

  def init: FifoGate < Sync =
    AtomicRef.init(State(locked = false, Queue.empty)).map(new FifoGate(_))
end FifoGate
