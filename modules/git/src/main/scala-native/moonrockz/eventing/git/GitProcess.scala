package moonrockz.eventing.git

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path
import kyo.{Abort, Async, Result, Scope, Sync, millis, <}
import scala.annotation.tailrec
import scala.scalanative.libc.errno.errno
import scala.scalanative.posix.{errno as errors, fcntl, signal, unistd}
import scala.scalanative.posix.spawn.*
import scala.scalanative.posix.sys.{socket, wait as Wait}
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*
import scala.util.control.NonFatal
import GitError.*

/** A local POSIX repository path. */
type JournalPath = Path

private[git] object GitProcess:
  def path(directory: kyo.Path): JournalPath = Path.of(Git.directoryName(directory))

  // ProcessHandle.descendants is empty on Native. Spawn the child as a group
  // leader so the scope can also stop its transport. No native pointer escapes
  // the spawn zone. Only the process ID and socket descriptor survive.
  private def check(ok: Boolean): Unit =
    if !ok then throw new IOException("Git process I/O failed")

  private def strings(items: Seq[String])(using Zone): Ptr[CString] =
    val result = alloc[CString](items.size + 1)
    items.zipWithIndex.foreach { (item, index) =>
      check(!item.contains(0.toChar))
      result(index) = toCString(item)
    }
    result(items.size) = null
    result

  private def spawn(argv: Seq[String], in: Int, out: Int)(using Zone): Int =
    val attr = alloc[posix_spawnattr_t]()
    val actions = alloc[posix_spawn_file_actions_t]()
    val pid = stackalloc[CInt]()
    check(posix_spawnattr_init(attr) == 0)
    try
      check(posix_spawnattr_setpgroup(attr, 0) == 0)
      check(posix_spawnattr_setflags(attr, POSIX_SPAWN_SETPGROUP.toShort) == 0)
      check(posix_spawn_file_actions_init(actions) == 0)
      try
        def discard(fd: Int, mode: Int): Unit =
          check(posix_spawn_file_actions_addopen(actions, fd, c"/dev/null", mode, 0.toUInt) == 0)
        if in < 0 then discard(0, fcntl.O_RDONLY)
        else check(posix_spawn_file_actions_adddup2(actions, in, 0) == 0)
        check(posix_spawn_file_actions_adddup2(actions, out, 1) == 0)
        discard(2, fcntl.O_WRONLY)
        val env = Git.environment(sys.env).iterator.map((k, v) => s"$k=$v").toVector
        check(posix_spawnp(pid, c"git", actions, attr, strings(argv), strings(env)) == 0)
        !pid
      finally posix_spawn_file_actions_destroy(actions)
    finally posix_spawnattr_destroy(attr)

  private def closeOnExec(fd: Int): Unit =
    check(fd >= 3 && fcntl.fcntl(fd, fcntl.F_SETFD, fcntl.FD_CLOEXEC) == 0)

  // Serialize descriptor setup through spawn. A concurrent spawn must never
  // inherit a pipe before the close-on-exec flag has been applied.
  private def start(argv: Seq[String], input: String, failed: GitError): Result[GitError, Running] =
    synchronized {
      Zone {
        val pair = stackalloc[CInt](2)
        val data = input.getBytes(UTF_8)
        try
          check(socket.MSG_NOSIGNAL != 0)
          check(socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM, 0, pair) == 0)
          try
            closeOnExec(pair(0))
            closeOnExec(pair(1))
            check(fcntl.fcntl(pair(0), fcntl.F_SETFL, fcntl.O_NONBLOCK) == 0)
            val pid = spawn(argv, if data.isEmpty then -1 else pair(1), pair(1))
            Result.succeed(new Running(pid, pair(0), data, failed))
          catch
            case NonFatal(_) =>
              unistd.close(pair(0))
              Result.fail(failed)
          finally unistd.close(pair(1))
        catch case NonFatal(_) => Result.fail(failed)
      }
    }

  // One fiber owns the socket, buffers and wait status. Keep the group leader
  // unreaped until EOF so a descendant holding stdout is cancellable.
  private final class Running(pid: Int, fd: Int, data: Array[Byte], failed: GitError):
    private val buffer = new Array[Byte](65536)
    private val bytes = new ByteArrayOutputStream()
    private var sent = 0
    private var reaped = false

    @tailrec private def waitFor(flags: Int): Option[Int] =
      val status = stackalloc[CInt]()
      val rc = Wait.waitpid(pid, status, flags)
      if rc == 0 then None
      else if rc < 0 && errno == errors.EINTR then waitFor(flags)
      else
        reaped = true
        Some(if rc == pid && Wait.WIFEXITED(!status) then Wait.WEXITSTATUS(!status) else -1)

    def release(): Unit =
      unistd.close(fd)
      if !reaped then
        signal.kill(-pid, signal.SIGKILL)
        waitFor(0)
        ()

    private def finish(): Op[(Int, String)] =
      Sync.defer(waitFor(Wait.WNOHANG)).map {
        case None => Async.sleep(1.millis).map(_ => finish())
        case Some(code) if code < 0 || sent != data.length => Abort.fail(failed)
        case Some(code) => Abort.get(Git.decode(code, bytes.toByteArray))
      }

    private def retryable: Boolean =
      errno == errors.EAGAIN || errno == errors.EWOULDBLOCK || errno == errors.EINTR

    // Pump both directions so neither a full input buffer nor an early reply
    // blocks the runtime. Limit SIGPIPE suppression to this send.
    private def send(): Boolean =
      if sent == data.length then true
      else
        val n =
          socket.send(fd, data.at(sent), (data.length - sent).toUSize, socket.MSG_NOSIGNAL).toInt
        if n < 0 then retryable
        else
          sent += n
          sent < data.length || socket.shutdown(fd, socket.SHUT_WR) == 0

    def read(limit: Int): Op[(Int, String)] =
      Sync
        .defer {
          if !send() then -1
          else
            val n = unistd.read(fd, buffer.at(0), buffer.length.toUSize)
            if n >= 0 then n
            else if retryable then -2
            else -1
        }
        .map {
          case -2                            => Async.sleep(1.millis).map(_ => read(limit))
          case -1                            => Abort.fail(failed)
          case 0                             => finish()
          case n if n > limit - bytes.size() => Abort.fail(InvalidObject("output length"))
          case n                             =>
            bytes.write(buffer, 0, n)
            read(limit)
        }

private[git] final class GitProcess(directory: JournalPath):
  import GitProcess.*
  def run(args: Seq[String], input: String, limit: Int): Op[(Int, String)] =
    val argv = Git.argv(args).patch(1, Seq("-C", directory.toString), 0)
    val failed = CommandFailed(args.headOption.getOrElse("git"), -1)
    Scope.run {
      for
        started <- Scope.acquireRelease(Sync.defer(start(argv, input, failed))) {
          case Result.Success(process) => Sync.defer(process.release())
          case _                       => ()
        }
        process <- Abort.get(started)
        output <- process.read(limit)
      yield output
    }
