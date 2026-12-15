package moonrockz.eventing.git

private[git] object TestProcess:
  def alive(pid: Long): Boolean = ProcessHandle.of(pid).map[Boolean](_.isAlive).orElse(false)
  def stop(pid: Long): Unit = ProcessHandle.of(pid).ifPresent(p => p.destroyForcibly())
