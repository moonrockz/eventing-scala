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

/** Infrastructure errors omit Git stderr because it can contain private remote URLs. */
enum GitError:
  case InvalidBranch, InvalidAttempts, LocalContention, HistoryReplaced
  case CommandFailed(command: String, status: Int)
  case InvalidObject(kind: String)
  case Journal(error: JournalError)
  case Archive(error: ArchiveError)

/** Portable name of one dedicated branch on origin. */
opaque type Branch = String
object Branch:
  /** Accept one to 128 ASCII letters, digits, underscores and hyphens, starting with a letter. */
  def parse(name: String): Result[GitError, Branch] =
    if name.matches("[A-Za-z][A-Za-z0-9_-]{0,127}") then Result.succeed(name)
    else Result.fail(InvalidBranch)
  extension (branch: Branch)
    /** Unqualified name stored in the manifest. */
    def value: String = branch

/** Bound network races separately from local compare-and-swap retries. */
opaque type Attempts = Int
object Attempts:
  /** Three remote attempts. */
  val default: Attempts = 3

  /** Allow one to sixteen attempts. */
  def parse(n: Int): Result[GitError, Attempts] =
    if n >= 1 && n <= 16 then Result.succeed(n) else Result.fail(InvalidAttempts)
  extension (a: Attempts) private[git] def count: Int = a

private[git] type Op[A] = A < (Async & Abort[GitError])
private[git] opaque type Oid = String
private[git] object Oid:
  def parse(s: String): Op[Oid] =
    if s.matches("[0-9a-f]{40}([0-9a-f]{24})?") then s else Abort.fail(InvalidObject("object name"))
  extension (id: Oid) def hex: String = id

private[git] object Git:
  def pure[A](value: A): Op[A] = value
  def ensure(ok: Boolean, error: GitError): Op[Unit] = if ok then () else Abort.fail(error)
  def checked[A](r: Result[JournalError, A]): Op[A] = Abort.get(r.mapFailure(GitError.Journal(_)))
  def traverse[A, B](items: Vector[A])(f: A => Op[B]): Op[Vector[B]] =
    items.foldLeft(Vector.empty[B]: Op[Vector[B]])((acc, a) => acc.map(xs => f(a).map(xs :+ _)))

/** All repository access goes through Git plumbing. Never read the product index or check out data.
  */
private[git] final class Git(directory: Path, branch: Branch):
  import Git.*
  val remote = "refs/heads/" + branch.value
  private val local = "refs/eventing/journals/" + Digest.text(remote).hex

  private def start(args: Seq[String]): Result[GitError, Process] =
    try
      val pb = new ProcessBuilder(
        (Seq(
          "git",
          "-c",
          "core.hooksPath=/dev/null",
          "-c",
          "commit.gpgSign=false",
          "-c",
          "push.gpgSign=false",
          "-c",
          "remote.origin.mirror=false"
        ) ++ args).asJava
      )
      pb.directory(directory.toFile)
      pb.redirectError(ProcessBuilder.Redirect.DISCARD)
      val env = pb.environment()
      env.keySet().removeIf(key => key.regionMatches(true, 0, "GIT_", 0, 4))
      env.put("GIT_TERMINAL_PROMPT", "0")
      env.put("GIT_NO_REPLACE_OBJECTS", "1")
      env.put("GIT_NO_LAZY_FETCH", "1")
      for role <- List("AUTHOR", "COMMITTER") do
        env.put(s"GIT_${role}_NAME", "Eventing Journal")
        env.put(s"GIT_${role}_EMAIL", "journal@localhost")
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
      else
        val code = p.waitFor()
        val text = new String(bytes, UTF_8)
        if !java.util.Arrays.equals(bytes, text.getBytes(UTF_8)) then
          Result.fail(InvalidObject("UTF-8"))
        else Result.succeed((code, text))
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Result.fail(CommandFailed(cmd, -1))
      case NonFatal(_) => Result.fail(CommandFailed(cmd, -1))

  def run(args: Seq[String], input: String = "", limit: Int = 524288): Op[(Int, String)] =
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

  def command(args: String*)(input: String = ""): Op[String] =
    run(args, input).map {
      case (0, text) => text.stripSuffix("\n").stripSuffix("\r")
      case (code, _) => Abort.fail(CommandFailed(args.headOption.getOrElse("git"), code))
    }

  def head: Op[Option[Oid]] = run(Seq("rev-parse", "--verify", "--quiet", local)).map {
    case (0, text) => Oid.parse(text.trim).map(Some(_))
    case (1, _)    => None
    case (code, _) => Abort.fail(CommandFailed("rev-parse", code))
  }

  def fetch: Op[Option[Oid]] = command("ls-remote", "--refs", "origin", remote)().map { line =>
    if line.isEmpty then None
    else
      line.split("\t", -1).toList match
        case List(raw, name) if name == remote =>
          for
            tip <- Oid.parse(raw)
            _ <- command(
              "fetch",
              "--no-write-fetch-head",
              "--no-tags",
              "--no-recurse-submodules",
              "--refmap=",
              "origin",
              tip.hex
            )()
          yield Some(tip)
        case _ => Abort.fail(InvalidObject("remote ref"))
  }

  def commit(files: Map[String, String], parent: Option[Oid]): Op[Oid] =
    for
      lines <- traverse(files.toVector) { (name, data) =>
        command("hash-object", "-w", "--stdin")(data).map(raw =>
          Oid.parse(raw).map(id => s"100644 blob ${id.hex}\t$name\n")
        )
      }
      root <- command("mktree")(lines.mkString).map(Oid.parse)
      args = Seq("commit-tree", root.hex, "-m", "Record journal batches") ++ parent.toList.flatMap(
        p => List("-p", p.hex)
      )
      id <- command(args*)().map(Oid.parse)
    yield id

  def save(old: Option[Oid], parent: Option[Oid], queue: Vector[Batch]): Op[Boolean] =
    val data = Batch.encode(queue)
    for
      _ <- ensure(
        Tree.size(data) <= Tree.maxBlob,
        Journal(JournalError.LimitExceeded("pending batches"))
      )
      id <- commit(Map("pending.json" -> data), parent)
      result <- run(Seq("update-ref", "--no-deref", local, id.hex, old.fold("")(_.hex)))
      saved <-
        if result._1 == 0 then pure(true)
        else
          head.map { now =>
            if now != old then false else Abort.fail(CommandFailed("update-ref", result._1))
          }
    yield saved

  private def check(id: Oid, kind: String, limit: Int): Op[Int] =
    for
      actual <- command("cat-file", "-t", id.hex)()
      _ <- ensure(actual == kind, InvalidObject(kind))
      raw <- command("cat-file", "-s", id.hex)()
      size <- raw.toIntOption match
        case Some(n) if n >= 0 && n <= limit => pure(n)
        case _ => Abort.fail(Journal(JournalError.LimitExceeded(kind)))
    yield size

  def parent(tip: Oid): Op[Option[Oid]] =
    for
      _ <- check(tip, "commit", 65536)
      line <- command("rev-list", "--parents", "-n", "1", tip.hex)()
      result <- line.split(" ").toList match
        case List(id) if id == tip.hex    => pure(Option.empty[Oid])
        case List(id, p) if id == tip.hex => Oid.parse(p).map(Some(_))
        case _                            => Abort.fail(InvalidObject("commit parents"))
    yield result

  def files(tip: Oid): Op[Map[String, String]] =
    for
      root <- command("rev-parse", "--verify", tip.hex + "^{tree}")().map(Oid.parse)
      _ <- check(root, "tree", 131072)
      listing <- command("ls-tree", "-z", root.hex)()
      rows = listing.split("\u0000").toVector
      _ <- ensure(rows.size <= Tree.maxFiles, Journal(JournalError.LimitExceeded("tree entries")))
      result <- rows.foldLeft(
        (Map.empty[String, String], Tree.maxTotal): Op[(Map[String, String], Int)]
      ) { (acc, row) =>
        acc.map { (files, remaining) =>
          row.split("[ \t]", -1).toList match
            case List("100644", "blob", raw, name)
                if name.matches("[a-z0-9.-]{1,80}") && !files.contains(name) =>
              for
                id <- Oid.parse(raw)
                n <- check(id, "blob", math.min(remaining, Tree.maxBlob))
                result <- run(Seq("cat-file", "blob", id.hex), limit = n)
                _ <- ensure(result._1 == 0 && Tree.size(result._2) == n, InvalidObject("blob"))
              yield (files.updated(name, result._2), remaining - n)
            case _ => Abort.fail(InvalidObject("tree entry"))
        }
      }
    yield result._1
