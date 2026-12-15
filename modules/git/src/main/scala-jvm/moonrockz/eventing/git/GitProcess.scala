package moonrockz.eventing.git

import java.nio.file.Path
import java.nio.charset.StandardCharsets.UTF_8
import kyo.{Abort, Async, Result, Scope, Sync, <}
import scala.concurrent.{Future, blocking}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.util.control.NonFatal
import GitError.*

/** A local repository path. */
type JournalPath = Path

private[git] object GitProcess:
  def path(directory: kyo.Path): JournalPath = Path.of(Git.directoryName(directory))

private[git] final class GitProcess(directory: JournalPath):
  private def start(args: Seq[String]): Result[GitError, Process] =
    try
      val pb = new ProcessBuilder(Git.argv(args).asJava)
      pb.directory(directory.toFile)
      pb.redirectError(ProcessBuilder.Redirect.DISCARD)
      val env = pb.environment()
      val clean = Git.environment(env.asScala.toMap)
      env.clear()
      env.putAll(clean.asJava)
      Result.succeed(pb.start())
    catch case NonFatal(_) => Result.fail(CommandFailed(args.headOption.getOrElse("git"), -1))

  // Git can be waiting on a transport which also holds its pipes open. Stop the
  // children first, then reap Git without waiting on the worker doing pipe I/O.
  private def release(started: Result[GitError, Process]): Unit < Async = started match
    case Result.Success(p) =>
      Sync
        .defer {
          if p.isAlive then
            try
              val children = p.descendants()
              try children.iterator().asScala.toVector.reverse.foreach(_.destroyForcibly())
              finally children.close()
            finally p.toHandle.destroyForcibly()
          p.onExit().asScala
        }
        .map(done => Async.fromFuture(done).unit)
    case _ => ()

  private def exchange(
      p: Process,
      cmd: String,
      input: String,
      limit: Int
  ): Result[GitError, (Int, String)] =
    try
      val stdin = p.getOutputStream
      try stdin.write(input.getBytes(UTF_8))
      finally stdin.close()
      val stdout = p.getInputStream
      val bytes = try stdout.readNBytes(limit + 1)
      finally stdout.close()
      if bytes.length > limit then Result.fail(InvalidObject("output length"))
      else Git.decode(p.waitFor(), bytes)
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Result.fail(CommandFailed(cmd, -1))
      case NonFatal(_) => Result.fail(CommandFailed(cmd, -1))

  def run(args: Seq[String], input: String, limit: Int): Op[(Int, String)] =
    Scope.run {
      for
        started <- Scope.acquireRelease(Sync.defer(start(args)))(release)
        process <- Abort.get(started)
        worker <- Sync.defer(
          Future(blocking(exchange(process, args.headOption.getOrElse("git"), input, limit)))
        )
        result <- Async.fromFuture(worker)
        output <- Abort.get(result)
      yield output
    }
