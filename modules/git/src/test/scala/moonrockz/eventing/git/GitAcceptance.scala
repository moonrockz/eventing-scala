package moonrockz.eventing.git

import java.nio.file.{Files, Path}
import java.nio.charset.StandardCharsets.UTF_8
import kyo.{Abort, Async, Chunk, Fiber, Maybe, Result, Scope, Sync, millis, <}
import kyo.test.*
import moonrockz.eventing.{StreamId, EventId, SchemaVersion, StreamVersion}
import scala.jdk.CollectionConverters.*
import scala.util.Using

class GitAcceptance extends Test[Async]:
  private def value[E, A](r: Result[E, A]): A = r match
    case Result.Success(a) => a
    case _                 => throw new AssertionError(r.toString)

  private val branch = value(Branch.parse("events"))
  private def batch(
      name: String,
      key: String,
      base: Prefix = Prefix.empty,
      payload: Chunk[Byte] = Chunk[Byte](0, -1, 16)
  ): Batch =
    value(
      Batch.create(
        value(BatchId.parse(key)),
        value(StreamId.parse(name)),
        base,
        Vector(
          Event(value(EventId.parse(key + "-1")), Chunk.from("first".getBytes(UTF_8))),
          Event(value(EventId.parse(key + "-2")), payload)
        )
      )
    )

  private def git(dir: Path, args: String*): String =
    val pb = new ProcessBuilder(
      (Seq(
        "git",
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@localhost",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "commit.gpgSign=false"
      ) ++ args).asJava
    )
    pb.environment().keySet().removeIf(_.startsWith("GIT_"))
    val process = pb.directory(dir.toFile).redirectErrorStream(true).start()
    process.getOutputStream.close()
    val output = Using.resource(process.getInputStream)(in => new String(in.readAllBytes(), UTF_8))
    if process.waitFor() != 0 then throw new AssertionError(output)
    output.trim

  private final class World(val root: Path):
    val remote = root.resolve("origin.git")
    val westDir = root.resolve("west")
    val eastDir = root.resolve("east")
    val west = new Journal(westDir, branch)
    val east = new Journal(eastDir, branch)
    def init(): Unit =
      git(root, "init", "--bare", "-b", "main", "origin.git")
      git(root, "clone", "origin.git", "west")
      git(westDir, "commit", "--allow-empty", "-m", "product")
      git(westDir, "push", "origin", "main")
      git(root, "clone", "origin.git", "east")
      ()
    def product: (String, Vector[Byte], String) =
      (
        git(eastDir, "rev-parse", "HEAD"),
        Files.readAllBytes(eastDir.resolve(".git/index")).toVector,
        Files.readString(eastDir.resolve("product.txt"))
      )
    def replace(tree: String, parent: Option[String]): Unit =
      val args =
        Seq("commit-tree", tree, "-m", "replacement") ++ parent.toList.flatMap(id => List("-p", id))
      val commit = git(remote, args*)
      git(remote, "update-ref", "refs/heads/events", commit)
      ()

  private def clones(body: World => Op[Unit]): Unit < (Async & Abort[Throwable]) =
    Scope.run {
      for
        world <- Sync.defer(new World(Files.createTempDirectory("journal")))
        _ <- Scope.ensure(Sync.defer {
          Using.resource(Files.walk(world.root)) { paths =>
            paths.iterator().asScala.toVector.reverse.foreach(p => Files.deleteIfExists(p))
          }
        })
        _ <- Sync.defer(world.init())
        result <- Abort.run[GitError](body(world))
        _ <- Abort.get(result.mapFailure(e => new AssertionError(e.toString)))
      yield ()
    }

  private def awaitCondition(condition: => Boolean, left: Int = 500): Boolean < Async =
    Sync.defer(condition).map { ready =>
      if ready || left == 0 then ready
      else Async.sleep(10.millis).map(_ => awaitCondition(condition, left - 1))
    }

  private def commit(view: Revision): String =
    view.commitId.getOrElse(throw new AssertionError("no tip"))

  private def seal(view: Revision, b: Batch): Archive =
    val entries = value(view.history.archiveEntries(b.stream, value(StreamVersion.parse(2))))
    value(
      Archive.seal(
        value(Source.parse("events", commit(view))),
        b.stream,
        entries,
        SchemaVersion.first,
        Chunk[Byte](2)
      )
    )

  "Git journal" - {
    "accepts only portable branch names and bounded attempts" in {
      assert(Vector("z", "A" * 128, "events-1_2").forall(n => Branch.parse(n).isSuccess))
      assert(
        Vector("", "-flag", "a..b", "main.lock", "a/b", "a ", "é", "1", "A" * 129)
          .forall(n => Branch.parse(n) == Result.fail(GitError.InvalidBranch))
      )
      assert(Attempts.parse(1).isSuccess && Attempts.parse(16).isSuccess)
      assert(Attempts.parse(0).isFailure && Attempts.parse(17).isFailure)
    }

    "requires a complete lowercase SHA-1 or SHA-256 object name" in {
      for
        short <- Abort.run[GitError](Oid.parse("f" * 40))
        long <- Abort.run[GitError](Oid.parse("1" * 64))
        upper <- Abort.run[GitError](Oid.parse("F" * 40))
        partial <- Abort.run[GitError](Oid.parse("1" * 41))
        symbolic <- Abort.run[GitError](Oid.parse("HEAD"))
      yield
        assert(short.isSuccess && long.isSuccess)
        assert(upper.isFailure && partial.isFailure && symbolic.isFailure)
    }

    "drops conflicts resolved by readback and keeps exact pending proposals" in {
      val a = batch("A", "west-a")
      val b = batch("B", "west-b")
      val first = value(History.empty.append(batch("A", "east-a")))
      val history = value(first.append(batch("B", "east-b")))
      val plan = value(history.plan(Vector(a, b)))
      assert(plan.conflicts.size == 2)
      assert(
        plan.remainingConflicts(Vector(b)) == Vector(
          Conflict(b, history.tail(b.stream), Block.Incompatible)
        )
      )
      assert(plan.remainingConflicts(Vector.empty).isEmpty)
    }

    "rejects a same-length substitution even if the previous commit is its parent" in clones { w =>
      val b = batch("A", "original")
      for
        _ <- w.west.append(b)
        original <- w.west.sync()
        _ <- Sync.defer(git(w.remote, "update-ref", "-d", "refs/heads/events"))
        _ <- w.east.append(batch("A", "replacement"))
        other <- w.east.sync()
        _ <- Sync.defer(
          w.replace(commit(other.revision) + "^{tree}", Some(commit(original.revision)))
        )
        rejected <- Abort.run[GitError](w.west.sync())
        retained <- w.west.published
      yield
        assert(rejected == Result.fail(GitError.Journal(JournalError.Diverged)))
        assert(retained == original.revision)
        assert(other.revision.scan(retained.history.cursor) == Result.fail(JournalError.Diverged))
    }

    "rejects duplicate manifest paths before adoption" in clones { w =>
      val b = batch("A", "base")
      for
        _ <- w.west.append(b)
        first <- w.west.sync()
        _ <- Sync.defer {
          git(w.root, "clone", "-b", "events", "origin.git", "editor")
          val editor = w.root.resolve("editor")
          val manifest = editor.resolve("manifest.json")
          val digest = first.revision.history.tail(b.stream).digest.hex
          val pair = s"""["A","$digest"]"""
          Files.writeString(manifest, Files.readString(manifest).replace(pair, pair + "," + pair))
          Files.writeString(editor.resolve("extra.json"), "{}")
          git(editor, "add", "manifest.json", "extra.json")
          git(editor, "commit", "-m", "duplicate stream")
          git(editor, "push", "origin", "events")
        }
        rejected <- Abort.run[GitError](w.east.sync())
        retained <- w.east.published
      yield
        assert(rejected == Result.fail(GitError.InvalidObject("journal tree")))
        assert(retained.commitId.isEmpty)
    }

    "recovers a lost acknowledgment and leaves staged and unstaged product state untouched" in clones {
      w =>
        val b = batch("team/../A", "west")
        val file = w.eastDir.resolve("product.txt")
        Files.writeString(file, "staged")
        git(w.eastDir, "add", "product.txt")
        Files.writeString(file, "working")
        val before = w.product
        for
          q <- w.west.append(b)
          retry <- w.west.append(b)
          preview <- w.west.preview(b.stream)
          offline <- w.west.published
          prepared <- w.west.prepare()
          sent <- prepared.push
          queue <- w.west.pending
          east <- w.east.sync()
          adopted <- w.west.sync()
          receipt <- w.west.append(b)
        yield
          assert(q == Receipt.Queued(b) && retry == q)
          assert(offline.commitId.isEmpty && preview.map(_.batch) == Vector(b))
          assert(sent == Push.Sent && queue == Vector(b))
          assert(east.revision == adopted.revision && adopted.pending.isEmpty)
          assert(
            east.revision.history
              .read(b.stream) == preview && east.revision.history.tail(b.stream).count == 2
          )
          assert(preview.map(Receipt.Published(_)) == Vector(receipt))
          assert(w.product == before)
          assert(git(w.remote, "rev-list", "--count", "events") == "1")
    }

    "rejects simultaneous root creation and leaves late arrivals in the shared worktree ref" in clones {
      w =>
        val a = batch("A", "a")
        val b = batch("B", "b")
        val c = batch("C", "c")
        git(w.westDir, "worktree", "add", "--detach", "../linked", "HEAD")
        val linked = new Journal(w.root.resolve("linked"), branch)
        for
          _ <- w.west.append(a)
          _ <- w.east.append(b)
          stale <- w.west.prepare()
          winner <- w.east.sync()
          failed <- stale.push
          fresh <- w.west.prepare()
          _ <- linked.append(c)
          sent <- fresh.push
          observed <- w.east.sync()
          pending <- linked.pending
          _ <- w.west.sync()
          last <- linked.published
        yield
          assert(failed == Push.Unconfirmed && sent == Push.Sent)
          assert(pending == Vector(a, c))
          assert(
            value(observed.revision.scan(winner.revision.history.cursor))._1.map(_.batch) == Vector(
              a
            )
          )
          assert(value(last.scan())._1.map(_.batch) == Vector(a, b, c))
    }

    "blocks dependents, publishes independent streams and preserves proposal bases after approval" in clones {
      w =>
        val a = batch("A", "a")
        val b = batch("A", "b")
        val other = batch("B", "other")
        for
          _ <- w.west.append(a)
          preview <- w.west.preview(a.stream)
          dependent = batch(
            "A",
            "later",
            value(History.fromCommitted(preview.map(_.batch))).tail(a.stream)
          )
          _ <- w.west.append(dependent)
          stale <- Abort.run[GitError](w.west.append(batch("A", "stale")))
          _ <- w.east.append(b)
          _ <- w.east.sync()
          _ <- w.west.append(other)
          rejected <- w.west.sync()
          approved <- w.west.sync(replay =
            (proposal, entries) =>
              if (proposal == a && entries.map(_.batch) == Vector(b)) ||
                (proposal == dependent && entries.map(_.batch) == Vector(b, a))
              then Decision.AcceptReplay
              else Decision.RejectReplay
          )
          received <- w.east.sync()
          retry <- w.west.append(a)
        yield
          assert(stale == Result.fail(GitError.Journal(JournalError.ChangedPrefix(a.stream))))
          val observed = rejected.revision.history.tail(a.stream)
          assert(
            rejected.outcome == Outcome.Conflicted(
              Vector(
                Conflict(a, observed, Block.Incompatible),
                Conflict(dependent, observed, Block.Dependency(a.id))
              )
            )
          )
          assert(rejected.pending == Vector(a, dependent))
          assert(rejected.revision.history.read(other.stream).map(_.batch) == Vector(other))
          assert(approved.pending.isEmpty && approved.revision == received.revision)
          val entries = received.revision.history.read(a.stream)
          assert(
            entries.map(_.batch) == Vector(b, a, dependent) && entries
              .map(_.tail.count) == Vector(2L, 4L, 6L)
          )
          assert(entries.lift(1).map(Receipt.Published(_)).contains(retry))
    }

    "keeps a refused first push and rejects identity reuse even with replay permission" in clones {
      w =>
        val a = batch("A", "same")
        val b = batch("B", "same")
        git(w.remote, "config", "receive.hideRefs", "refs/heads/events")
        for
          _ <- w.west.append(a)
          failed <- w.west.sync(attempts = value(Attempts.parse(1)))
          _ <- Sync.defer(git(w.remote, "config", "--unset", "receive.hideRefs"))
          _ <- w.east.append(b)
          _ <- w.east.sync()
          result <- w.west.sync(replay = (_, _) => Decision.AcceptReplay)
        yield
          assert(failed.outcome == Outcome.Deferred && failed.pending == Vector(a))
          assert(result.pending == Vector(a))
          assert(
            result.outcome == Outcome.Conflicted(
              Vector(Conflict(a, Prefix.empty, Block.Identity("same")))
            )
          )
    }

    "rejects stale archives, accepts exact retries and detects removal in a descendant" in clones {
      w =>
        val b = batch("A", "base")
        for
          _ <- w.west.append(b)
          first <- w.west.sync()
          stale = seal(first.revision, b)
          _ <- w.east.append(batch("B", "other"))
          newer <- w.east.sync()
          rejected <- Abort.run[GitError](w.west.sync(archives = Vector(stale)))
          record = seal(newer.revision, b)
          archived <- w.west.sync(archives = Vector(record))
          _ <- w.east.sync()
          _ <- w.east.append(batch("A", "tail", archived.revision.history.tail(b.stream)))
          advanced <- w.east.sync()
          retry <- w.west.sync(archives = Vector(record))
          _ <- Sync.defer(
            w.replace(commit(newer.revision) + "^{tree}", Some(commit(advanced.revision)))
          )
          dropped <- Abort.run[GitError](w.west.sync())
          retained <- w.west.published
        yield
          assert(rejected == Result.fail(GitError.InvalidObject("archive source revision")))
          assert(retry.revision == advanced.revision && retained == advanced.revision)
          assert(retained.archives == Vector(record))
          assert(value(retained.scan(archived.revision.history.cursor))._1.size == 1)
          assert(dropped == Result.fail(GitError.HistoryReplaced))
    }

    "keeps the previous view and queue on replacement, deletion or a malformed tree" in clones {
      w =>
        val a = batch("A", "published")
        val b = batch("B", "pending")
        for
          _ <- w.west.append(a)
          trusted <- w.west.sync()
          _ <- w.west.append(b)
          id = commit(trusted.revision)
          _ <- Sync.defer(w.replace(id + "^{tree}", None))
          orphan <- Abort.run[GitError](w.west.sync())
          _ <- Sync.defer(git(w.remote, "update-ref", "-d", "refs/heads/events"))
          deleted <- Abort.run[GitError](w.west.sync())
          _ <- Sync.defer(git(w.remote, "update-ref", "refs/heads/events", id))
          _ <- Sync.defer(git(w.root, "clone", "-b", "events", "origin.git", "editor"))
          _ <- Git.traverse(Vector("link", "format", "unlisted", "broken", "digest")) { change =>
            val dir = w.root.resolve("editor")
            git(dir, "read-tree", id)
            val name = Batch.fileName(a.stream)
            val manifest = git(dir, "show", s"$id:manifest.json")
            change match
              case "link" | "unlisted" =>
                val mode = if change == "link" then "120000" else "100644"
                val blob = git(dir, "rev-parse", s"$id:manifest.json")
                git(dir, "update-index", "--add", "--cacheinfo", s"$mode,$blob,$change")
              case "broken" =>
                Files.writeString(dir.resolve(name), "{")
                git(dir, "add", name)
              case _ =>
                val bad = if change == "format" then
                  manifest.replace("\"format\":1", "\"format\":2")
                else manifest.replace(trusted.revision.history.tail(a.stream).digest.hex, "0" * 64)
                Files.writeString(dir.resolve("manifest.json"), bad)
                git(dir, "add", "manifest.json")
            git(dir, "commit", "-m", change)
            git(dir, "push", "origin", "events")
            Abort.run[GitError](w.west.sync()).map(r => assert(r.isFailure))
          }
          view <- w.west.published
          queue <- w.west.pending
        yield
          assert(
            orphan == Result.fail(GitError.HistoryReplaced) && deleted == Result.fail(
              GitError.HistoryReplaced
            )
          )
          assert(view == trusted.revision && queue == Vector(b))
    }

    "terminates a blocked push and its transport on interruption without losing the queue" in clones {
      w =>
        val b = batch("A", "cancel")
        val marker = w.westDir.resolve("blocked")
        Scope.run {
          for
            _ <- w.west.append(b)
            prepared <- w.west.prepare()
            // Git invokes the receive command in a shell. Record both PIDs before blocking.
            _ <- Sync.defer(
              git(
                w.westDir,
                "config",
                "remote.origin.receivepack",
                """echo "$PPID $$" > blocked && exec sleep 60 #"""
              )
            )
            fiber <- Fiber.init(prepared.push)
            ready <- awaitCondition(Files.exists(marker) && Files.readString(marker).endsWith("\n"))
            _ = assert(ready)
            processes <- Sync.defer(
              Files
                .readString(marker)
                .trim
                .split(" ")
                .toVector
                .map(pid => ProcessHandle.of(pid.toLong).orElseThrow())
            )
            _ <- Scope.ensure(
              Sync.defer(processes.reverse.foreach(p => if p.isAlive then p.destroyForcibly()))
            )
            interrupted <- fiber.interrupt
            stopped <- awaitCondition(processes.forall(p => !p.isAlive))
            pending <- w.west.pending
          yield
            assert(interrupted && stopped)
            assert(pending == Vector(b))
        }
    }

    "keeps only the previous queue when a ref update is interrupted" in clones { w =>
      val a = batch("A", "a")
      val b = batch("B", "b")
      for
        _ <- w.west.append(a)
        ref <- Sync.defer(
          git(w.westDir, "for-each-ref", "--format=%(refname)", "refs/eventing/journals")
        )
        lock <- Sync.defer(Files.createFile(w.westDir.resolve(".git/" + ref + ".lock")))
        failed <- Abort.run[GitError](w.west.append(b))
        _ <- Sync.defer(Files.delete(lock))
        pending <- w.west.pending
        _ <- w.west.append(b)
        recovered <- w.west.pending
      yield
        assert(failed.isFailure && pending == Vector(a))
        assert(recovered == Vector(a, b))
    }

    "skips an overfull stream without blocking an unrelated append" in clones { w =>
      val data = Chunk.from(Array.fill[Byte](3145728)(1))
      val a = batch("A", "west", payload = data)
      val b = batch("A", "east", payload = data)
      val c = batch("B", "other")
      for
        _ <- w.west.append(a)
        _ <- w.west.append(c)
        _ <- w.east.append(b)
        base <- w.east.sync()
        tail = base.revision.history.tail(a.stream)
        failed <- Abort.run[GitError](w.east.append(batch("A", "large", tail, data)))
        pending <- w.east.pending
        result <- w.west.sync(replay = (_, _) => Decision.AcceptReplay)
      yield
        assert(
          failed == Result.fail(
            GitError.Journal(JournalError.LimitExceeded("published stream or tree"))
          )
        )
        assert(pending.isEmpty && result.pending == Vector(a))
        assert(result.outcome == Outcome.Conflicted(Vector(Conflict(a, tail, Block.Capacity))))
        assert(result.revision.history.read(c.stream).map(_.batch) == Vector(c))
    }
  }
