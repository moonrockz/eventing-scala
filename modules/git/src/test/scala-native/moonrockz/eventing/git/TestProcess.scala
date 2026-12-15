package moonrockz.eventing.git

import scala.scalanative.posix.signal

private[git] object TestProcess:
  def alive(pid: Long): Boolean = signal.kill(pid.toInt, 0) == 0
  def stop(pid: Long): Unit =
    signal.kill(pid.toInt, signal.SIGKILL)
    ()
