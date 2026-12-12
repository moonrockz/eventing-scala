package moonrockz.eventing.postgres

import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Promise
import kyo.Scope
import kyo.Sync
import kyo.`<`
import scala.collection.immutable.Queue

/** Fair, non-reentrant FIFO serialization gate with direct ownership handoff and clean waiter
  * cancellation, using only immutable Kyo atomic state (zero `var`).
  *
  * Resolves the cancellation-vs-handoff race atomically via a per-waiter `resolved: AtomicBoolean`
  * duel so neither cancellation nor handoff can ever leak or double-release ownership.
  */
private[postgres] final class PgFifoGate private (
    private val stateRef: AtomicRef[PgFifoGate.State]
):
  def withPermit[A, S](body: => A < (Async & S)): A < (Async & S) =
    Scope.run {
      for
        promise <- Promise.init[Unit, Any]
        resolved <- AtomicBoolean.init(false)
        holder <- AtomicRef.init[Option[PgFifoGate.Waiter]](None)
        acquired <- AtomicBoolean.init(false)
        _ <- Scope.ensure {
          Async.uninterruptible {
            acquired.get.flatMap { isHeld =>
              if isHeld then release
              else
                holder.get.flatMap {
                  case None         => ((): Unit < Async)
                  case Some(waiter) => cancelWaiter(waiter)
                }
            }
          }
        }
        _ <- Async.uninterruptible {
          tryAcquireOrEnqueue(promise, resolved).flatMap {
            case None         => acquired.set(true)
            case Some(waiter) => holder.set(Some(waiter))
          }
        }
        _ <- acquired.get.flatMap { alreadyHeld =>
          if alreadyHeld then ((): Unit < Async)
          else
            for
              _ <- promise.get
              _ <- Async.uninterruptible(acquired.set(true))
            yield ()
        }
        res <- body
      yield res
    }

  private def tryAcquireOrEnqueue(
      promise: Promise[Unit, Any],
      resolved: AtomicBoolean
  ): Option[PgFifoGate.Waiter] < Sync =
    stateRef.get.flatMap { current =>
      if !current.locked then
        val next = current.copy(locked = true)
        stateRef.compareAndSet(current, next).flatMap { ok =>
          if ok then None else tryAcquireOrEnqueue(promise, resolved)
        }
      else
        val waiter = PgFifoGate.Waiter(current.nextTicket, promise, resolved)
        val next = PgFifoGate.State(
          locked = true,
          nextTicket = current.nextTicket + 1L,
          waiters = current.waiters.enqueue(waiter)
        )
        stateRef.compareAndSet(current, next).flatMap { ok =>
          if ok then Some(waiter) else tryAcquireOrEnqueue(promise, resolved)
        }
    }

  private def cancelWaiter(waiter: PgFifoGate.Waiter): Unit < Async =
    Async.uninterruptible {
      def tryRemove: Unit < Sync =
        stateRef.get.flatMap { current =>
          if current.waiters.exists(_.ticket == waiter.ticket) then
            val next = current.copy(waiters = current.waiters.filterNot(_.ticket == waiter.ticket))
            stateRef.compareAndSet(current, next).flatMap { ok =>
              if ok then () else tryRemove
            }
          else ()
        }

      // Atomic duel: either cancellation wins `resolved` (handoff skips this waiter),
      // or handoff already won `resolved` and transferred ownership (we must call `release`).
      waiter.resolved.compareAndSet(false, true).flatMap { cancelledBeforeHandoff =>
        if cancelledBeforeHandoff then tryRemove
        else release
      }
    }

  private def release: Unit < Async =
    Async.uninterruptible {
      def handoff: Unit < Sync =
        stateRef.get.flatMap { current =>
          current.waiters.dequeueOption match
            case None =>
              val next = current.copy(locked = false, waiters = Queue.empty)
              stateRef.compareAndSet(current, next).flatMap { ok =>
                if ok then () else handoff
              }
            case Some((head, tail)) =>
              val next = current.copy(locked = true, waiters = tail)
              stateRef.compareAndSet(current, next).flatMap { ok =>
                if !ok then handoff
                else
                  head.resolved.compareAndSet(false, true).flatMap { wonHandoff =>
                    if wonHandoff then head.promise.completeUnitDiscard
                    else handoff
                  }
              }
        }
      handoff
    }
end PgFifoGate

private[postgres] object PgFifoGate:
  final case class Waiter(ticket: Long, promise: Promise[Unit, Any], resolved: AtomicBoolean)
  final case class State(locked: Boolean, nextTicket: Long, waiters: Queue[Waiter])

  def init: PgFifoGate < Sync =
    AtomicRef
      .init(State(locked = false, nextTicket = 0L, waiters = Queue.empty))
      .map(new PgFifoGate(_))
end PgFifoGate
