package moonrockz.eventing.git

import kyo.{Async, Fiber, Scope, Sync, millis, <}
import kyo.test.*
import GitFixture.*

class TransportTest extends Test[Async]:
  private def await(condition: => Boolean, left: Int = 500)(using AssertScope): Unit < Async =
    Sync.defer(condition).map { ready =>
      if !ready && left > 0 then Async.sleep(10.millis).map(_ => await(condition, left - 1))
      else assert(ready)
    }

  "cancels a transport that keeps stdout open after its parent has exited" in {
    Scope.run {
      for
        root <- Scope.acquireRelease(Sync.defer(temp()))(dir => Sync.defer(remove(dir)))
        process = new GitProcess(root)
        marker = root.resolve("held")
        // The alias shell exits immediately. Its child still owns the output descriptor.
        args = Seq("-c", """alias.hold=!sleep 60 & echo "$$ $!" > held""", "hold")
        fiber <- Fiber.init(process.run(args, "", 128))
        _ <- await(exists(marker) && readString(marker).endsWith("\n"))
        pids <- Sync.defer(readString(marker).trim.split(" ").map(_.toLong))
        _ <- Scope.ensure(Sync.defer(if TestProcess.alive(pids(1)) then TestProcess.stop(pids(1))))
        _ <- await(!TestProcess.alive(pids(0)) && TestProcess.alive(pids(1)))
        interrupted <- fiber.interrupt
        _ <- await(!TestProcess.alive(pids(1)))
      yield assert(interrupted)
    }
  }
