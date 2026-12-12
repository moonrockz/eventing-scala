package moonrockz.eventing.postgres

import kyo.AtomicRef
import kyo.Fiber
import kyo.Promise
import kyo.millis
import kyo.test.*

class PgFifoGateTest extends Test:
  "PgFifoGate" - {
    "serializes concurrent callers in FIFO order and recovers cleanly when a queued waiter is cancelled" in {
      for
        gate <- PgFifoGate.init
        holderEntered <- Promise.init[Unit, Any]
        releaseHolder <- Promise.init[Unit, Any]
        order <- AtomicRef.init(Vector.empty[String])
        f1 <- Fiber.initUnscoped {
          gate.withPermit {
            for
              _ <- order.updateAndGet(_ :+ "f1-start")
              _ <- holderEntered.completeUnitDiscard
              _ <- releaseHolder.get
              _ <- order.updateAndGet(_ :+ "f1-end")
            yield ()
          }
        }
        _ <- holderEntered.get
        f2 <- Fiber.initUnscoped {
          gate.withPermit {
            order.updateAndGet(_ :+ "f2").unit
          }
        }
        // Give f2 a brief slice to enqueue before f3 enqueues behind it.
        _ <- kyo.Async.sleep(20.millis)
        f3 <- Fiber.initUnscoped {
          gate.withPermit {
            order.updateAndGet(_ :+ "f3").unit
          }
        }
        _ <- kyo.Async.sleep(20.millis)
        // Cancel queued waiter f2 before f1 releases; f3 must still acquire without deadlock.
        _ <- f2.interrupt
        _ <- f2.getResult
        _ <- releaseHolder.completeUnitDiscard
        _ <- f1.get
        _ <- f3.get
        recorded <- order.get
        // Subsequent uncontested permit confirms the gate is unlocked.
        after <- gate.withPermit(order.updateAndGet(_ :+ "after"))
      yield
        assert(recorded == Vector("f1-start", "f1-end", "f3"))
        assert(after == Vector("f1-start", "f1-end", "f3", "after"))
    }
  }
end PgFifoGateTest
