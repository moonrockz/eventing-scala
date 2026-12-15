package moonrockz.eventing.git

import java.io.ByteArrayOutputStream
import kyo.{Abort, Async, Result, Scope, Sync}
import scala.concurrent.Promise
import scala.scalajs.js
import scala.scalajs.js.JSConverters.*
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.{Uint8Array, Int8Array, *}
import scala.util.control.NonFatal
import GitError.*

/** Node.js uses a portable filesystem path. */
type JournalPath = kyo.Path

private[git] object GitProcess:
  def path(directory: kyo.Path): JournalPath = directory

  @js.native
  @JSImport("node:child_process", "spawn")
  private def spawn(command: String, args: js.Array[String], options: js.Object): js.Dynamic =
    js.native

  @js.native
  @JSImport("node:process", JSImport.Namespace)
  private object Node extends js.Object:
    val env: js.Dictionary[String] = js.native
    def kill(pid: Int, signal: String): Boolean = js.native

  // Only the Node event loop touches these buffers and callbacks. Wait for close,
  // not just exit, since a transport can still have the output pipe open.
  private final class Running(child: js.Dynamic, failed: GitError, limit: Int):
    private val done = Promise[Result[GitError, (Int, String)]]()
    private val bytes = new ByteArrayOutputStream()
    private var failure = Option.empty[GitError]
    private var inputComplete = false

    def stop(): Unit =
      if !done.isCompleted && !js.isUndefined(child.pid) then
        val pid = child.pid.asInstanceOf[Int]
        if pid > 0 then
          try Node.kill(-pid, "SIGKILL")
          catch case NonFatal(_) => () // The group can already have exited.

    private def fail(error: GitError): Unit =
      if failure.isEmpty then failure = Some(error)
      stop()

    def observe(input: String): Unit =
      val onError: js.Function1[js.Any, Unit] = _ => fail(failed)
      child.on("error", onError)
      child.stdout.on("error", onError)
      child.stdout.on(
        "data",
        (chunk: Uint8Array) =>
          if chunk.length > limit - bytes.size() then fail(InvalidObject("output length"))
          else if failure.isEmpty then
            bytes.write(new Int8Array(chunk.buffer, chunk.byteOffset, chunk.length).toArray)
      )
      child.on(
        "close",
        (status: js.Any) =>
          val result = failure match
            case Some(error)                              => Result.fail(error)
            case None if !inputComplete || status == null => Result.fail(failed)
            case None => Git.decode(status.asInstanceOf[Int], bytes.toByteArray)
          done.trySuccess(result)
          ()
      )
      if input.isEmpty then inputComplete = true
      else
        child.stdin.on("error", onError)
        child.stdin.end(
          input,
          "utf8",
          (error: js.Any) =>
            if js.isUndefined(error) || error == null then inputComplete = true
            else fail(failed)
        )
        ()

    def completed = Async.fromFuture(done.future)

private[git] final class GitProcess(directory: JournalPath):
  import GitProcess.*

  private def start(args: Seq[String], input: String, limit: Int): Result[GitError, Running] =
    val failed = CommandFailed(args.headOption.getOrElse("git"), -1)
    try
      val command = Git.argv(args)
      val opts = js.Dynamic.literal(
        cwd = Git.directoryName(directory),
        env = Git.environment(Node.env.toMap).toJSDictionary,
        detached = true,
        stdio = js.Array(if input.isEmpty then "ignore" else "pipe", "pipe", "ignore")
      )
      val process = new Running(spawn("git", command.tail.toJSArray, opts), failed, limit)
      try
        process.observe(input)
        Result.succeed(process)
      catch
        case NonFatal(_) =>
          process.stop()
          Result.fail(failed)
    catch case NonFatal(_) => Result.fail(failed)

  def run(args: Seq[String], input: String, limit: Int): Op[(Int, String)] =
    Scope.run {
      for
        started <- Scope.acquireRelease(Sync.defer(start(args, input, limit))) {
          case Result.Success(p) => Sync.defer(p.stop()).map(_ => p.completed.unit)
          case _                 => ()
        }
        process <- Abort.get(started)
        result <- process.completed
        output <- Abort.get(result)
      yield output
    }
