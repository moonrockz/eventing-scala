package moonrockz.eventing.jsonl

import JsonlTestSupport.*

import java.nio.charset.StandardCharsets
import kyo.*
import kyo.test.*
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StreamId
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

class JsonlConfigAndStemTest extends Test[Async]:
  private def bytes(text: String): Chunk[Byte] =
    Chunk.from(text.getBytes(StandardCharsets.UTF_8))

  "JsonlConfig and JsonlRootDir" - {
    "enforces exact path precedence: empty -> control char -> edge whitespace" in {
      assert(JsonlRootDir.parse("") == Result.Failure(JsonlConfigError.EmptyRootDir))
      assert(
        JsonlRootDir.parse(" /a\t") == Result.Failure(
          JsonlConfigError.InvalidRootDirControlChar(" /a\t")
        )
      )
      assert(
        JsonlRootDir.parse("/a\u0000b") == Result.Failure(
          JsonlConfigError.InvalidRootDirControlChar("/a\u0000b")
        )
      )
      assert(
        JsonlRootDir.parse("/a\u007fb") == Result.Failure(
          JsonlConfigError.InvalidRootDirControlChar("/a\u007fb")
        )
      )
      assert(
        JsonlRootDir.parse(" /store") == Result.Failure(
          JsonlConfigError.InvalidRootDirWhitespace(" /store")
        )
      )
      assert(
        JsonlRootDir.parse("\u0085/store") == Result.Failure(
          JsonlConfigError.InvalidRootDirWhitespace("\u0085/store")
        )
      )
      assert(
        JsonlRootDir.parse("\u00a0/store") == Result.Failure(
          JsonlConfigError.InvalidRootDirWhitespace("\u00a0/store")
        )
      )
      assert(
        JsonlRootDir.parse("/store\u3000") == Result.Failure(
          JsonlConfigError.InvalidRootDirWhitespace("/store\u3000")
        )
      )
      // Non-source whitespace (U+200B) and interior NBSP are accepted matching MoonBit pin.
      assert(JsonlRootDir.parse("\u200b/store").isSuccess)
      assert(JsonlRootDir.parse("/store/a\u00a0b").isSuccess)
    }

    "enforces LockTimeout and StaleLockTtl bounds and explicit layout config" in {
      assert(LockTimeout.parse(-1) == Result.Failure(JsonlConfigError.NegativeLockTimeout(-1)))
      assert(LockTimeout.parse(0).map(_.millis) == Result.Success(0))
      assert(LockTimeout.parse(3_600_000).map(_.millis) == Result.Success(3_600_000))
      assert(
        LockTimeout.parse(3_600_001) == Result.Failure(
          JsonlConfigError.LockTimeoutTooLarge(3_600_001, 3_600_000)
        )
      )

      assert(
        StaleLockTtl.parse(999) == Result.Failure(
          JsonlConfigError.StaleLockTtlTooSmall(999, 1_000)
        )
      )
      assert(StaleLockTtl.parse(1_000).map(_.millis) == Result.Success(1_000))
      assert(StaleLockTtl.parse(3_600_000).map(_.millis) == Result.Success(3_600_000))
      assert(
        StaleLockTtl.parse(3_600_001) == Result.Failure(
          JsonlConfigError.StaleLockTtlTooLarge(3_600_001, 3_600_000)
        )
      )

      assert(JsonlLayout.parse("single_log") == Maybe.Present(JsonlLayout.SingleLog))
      assert(JsonlLayout.parse("per_stream") == Maybe.Present(JsonlLayout.PerStream))
      assert(JsonlLayout.parse("other") == Maybe.Absent)

      for
        clock <- FakeClock.init(Timestamp.parse(0L).mustOk)
        root = JsonlRootDir.parse("/tmp/store").mustOk
        cfg = JsonlConfig.directory(root, clock.clock, JsonlLayout.PerStream)
        updated = cfg
          .withSyncPolicy(SyncPolicy.Full)
          .withRecoveryPolicy(RecoveryPolicy.Strict)
          .withLockTimeout(LockTimeout.parse(250).mustOk)
          .withStaleLockTtl(StaleLockTtl.parse(10_000).mustOk)
      yield
        assert(cfg.layout == JsonlLayout.PerStream)
        assert(cfg.syncPolicy == SyncPolicy.Data)
        assert(cfg.recoveryPolicy == RecoveryPolicy.RepairTornTail)
        assert(cfg.lockTimeout == LockTimeout.default)
        assert(cfg.staleLockTtl == StaleLockTtl.default)
        assert(updated.syncPolicy == SyncPolicy.Full)
        assert(updated.recoveryPolicy == RecoveryPolicy.Strict)
        assert(updated.lockTimeout.millis == 250)
        assert(updated.staleLockTtl.millis == 10_000)
    }
  }

  "SafeFileStem" - {
    "matches MoonBit FNV-1a-64 golden digests and exact slug rules" in {
      val stemA = SafeFileStem.forStream(StreamId.parse("A").mustOk).mustOk.value
      assert(stemA == "a--af63fc4c860222ec")

      val stemUnicode =
        SafeFileStem.forStream(StreamId.parse("é🌙").mustOk).mustOk.value
      assert(stemUnicode == "id--53023fbdce8939a3")

      val stemUnderscore =
        SafeFileStem.forStream(StreamId.parse("A_B").mustOk).mustOk.value
      assert(stemUnderscore.startsWith("a_b--"))

      // 47 'a' chars followed by ".b" caps at 48 ("aaa...a-") BEFORE trimming trailing '-' -> 47 'a's.
      val boundaryId = StreamId.parse(("a" * 47) + ".b").mustOk
      val boundaryStem = SafeFileStem.forStream(boundaryId).mustOk.value
      val slugPart = boundaryStem.substring(0, boundaryStem.indexOf("--"))
      assert(slugPart == "a" * 47)

      // Case-only difference produces distinct stems.
      val upper = SafeFileStem.forStream(StreamId.parse("Session-A").mustOk).mustOk
      val lower = SafeFileStem.forStream(StreamId.parse("session-a").mustOk).mustOk
      assert(upper != lower)

      // Unsafe characters and Windows reserved names produce safe stems.
      val samples = Chunk("session/Agent:42", "../CON", "a*b?c<d>e|f", "🌙" * 100)
      samples.foreach { raw =>
        val sid = StreamId.parse(raw).mustOk
        val stem = SafeFileStem.forStream(sid).mustOk.value
        assert(stem.length <= 66)
        assert(stem.matches("^[a-z0-9_-]{1,48}--[0-9a-f]{16}$"))
        assert(stem != "con")
      }

      val projStem =
        SafeFileStem.forProjection(ProjectionName.parse("audit/v1").mustOk).mustOk
      assert(projStem.value.startsWith("audit-v1--"))
    }

    "rejects lone UTF-16 surrogates to prevent silent stem collisions" in {
      val high = StreamId.parse("\uD800").mustOk
      val low = StreamId.parse("\uDC00").mustOk
      assert(SafeFileStem.forStream(high).isFailure)
      assert(SafeFileStem.forStream(low).isFailure)

      val projHigh = ProjectionName.parse("p\uD800").mustOk
      assert(SafeFileStem.forProjection(projHigh).isFailure)
    }
  }

  "FsPath, ByteOffset, and ByteLength" - {
    "enforces strict path parsing and lexical child containment on join" in {
      assert(FsPath.parse("").isFailure)
      assert(FsPath.parse(" /a\t").isFailure)
      assert(FsPath.parse(" /a").isFailure)
      assert(FsPath.parse("/a\u3000").isFailure)
      assert(FsPath.parse("/a/b/").map(_.value) == Result.Success("/a/b"))
      assert(FsPath.parse("a\\b\\").map(_.value) == Result.Success("a/b"))
      assert(FsPath.parse("/").map(_.value) == Result.Success("/"))

      val base = FsPath.parse("/store/root").mustOk
      assert(base.join("manifest.json").map(_.value) == Result.Success("/store/root/manifest.json"))
      assert(base.join("").isFailure)
      assert(base.join(" lead").isFailure)
      assert(base.join("trail ").isFailure)
      assert(base.join("a\tb").isFailure)
      assert(base.join("a/b").isFailure)
      assert(base.join("a\\b").isFailure)
      assert(base.join(".").isFailure)
      assert(base.join("..").isFailure)
      assert(base.join("C:foo").isFailure)
      assert(base.join("\\\\server").isFailure)
    }

    "enforces 64-bit ByteOffset and 32-bit ByteLength bounds and checked overflow" in {
      assert(ByteOffset.parse(-1L) == Result.Failure(JsonlFsError.InvalidOffset(-1L)))
      assert(ByteOffset.parse(0L).map(_.value) == Result.Success(0L))
      assert(ByteOffset.parse(1L << 32).map(_.value) == Result.Success(1L << 32))
      val max = ByteOffset.parse(Long.MaxValue).mustOk
      val one = ByteLength.parse(1).mustOk
      assert(max.advance(ByteLength.zero) == Result.Success(max))
      assert(max.advance(one).isFailure)
      assert(max.advanceLong(1L).isFailure)
      assert(ByteOffset.zero.advanceLong(-1L).isFailure)

      assert(ByteLength.parse(-1) == Result.Failure(JsonlFsError.InvalidLength(-1)))
      assert(ByteLength.parse(Int.MaxValue).map(_.value) == Result.Success(Int.MaxValue))
    }
  }

  "InMemoryFileSystem" - {
    "satisfies filesystem contract edge cases including synthetic 64-bit sizes" in {
      for
        fs <- InMemoryFileSystem.init
        root = FsPath.parse("/mem/store").mustOk
        streamsDir = root.join("streams").mustOk
        fileA = streamsDir.join("b.jsonl").mustOk
        fileB = streamsDir.join("a.jsonl").mustOk
        hidden = streamsDir.join(".tmp").mustOk
        nestedDir = streamsDir.join("sub").mustOk
        nestedFile = nestedDir.join("nested.jsonl").mustOk
        missing = root.join("missing.jsonl").mustOk
        _ <- Abort.run[JsonlFsError](fs.mkdirAll(nestedDir))
        hasRoot <- fs.hasDir(root)
        hasStreams <- fs.hasDir(streamsDir)
        absentStat <- Abort.run[JsonlFsError](fs.fileStat(missing))
        absentRead <- Abort.run[JsonlFsError](fs.readRange(missing, ByteOffset.zero, Maybe.empty))
        absentRepair <- Abort.run[JsonlFsError](
          fs.repairPrefix(missing, ByteOffset.zero, SyncPolicy.Data)
        )
        _ <- Abort.run[JsonlFsError](fs.appendBytes(fileA, bytes("hello"), SyncPolicy.Data))
        _ <- Abort.run[JsonlFsError](fs.writeAtomic(fileB, bytes("world"), SyncPolicy.Full))
        _ <- Abort.run[JsonlFsError](fs.writeAtomic(hidden, bytes("dot"), SyncPolicy.NoSync))
        _ <- Abort.run[JsonlFsError](fs.writeAtomic(nestedFile, bytes("deep"), SyncPolicy.NoSync))
        listed <- Abort.run[JsonlFsError](fs.listFiles(streamsDir))
        absentList <- Abort.run[JsonlFsError](fs.listFiles(root.join("nope").mustOk))
        eofRead <- Abort.run[JsonlFsError](
          fs.readRange(fileA, ByteOffset.parse(5L).mustOk, Maybe.empty)
        )
        oobRead <- Abort.run[JsonlFsError](
          fs.readRange(fileA, ByteOffset.parse(6L).mustOk, Maybe.empty)
        )
        statBefore <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        _ <- Abort.run[JsonlFsError](fs.writeAtomic(fileB, bytes("12345"), SyncPolicy.Data))
        statAfter <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        // repairPrefix success, identity bump, repairCalls increment, and validLength > fileSize rejection.
        sizeBeforeRepair <- Abort.run[JsonlFsError](fs.fileSize(fileB))
        _ <- Abort.run[JsonlFsError](
          fs.repairPrefix(fileB, ByteOffset.parse(3L).mustOk, SyncPolicy.Data)
        )
        statAfterRepair <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        sizeAfterRepair <- Abort.run[JsonlFsError](fs.fileSize(fileB))
        repairedBytes <- fs.rawFile(fileB)
        repairsCount <- fs.repairCalls
        oobRepair <- Abort.run[JsonlFsError](
          fs.repairPrefix(fileB, ByteOffset.parse(99L).mustOk, SyncPolicy.Data)
        )
        // Synthetic 64-bit large files (2^32 and Long.MaxValue) unbounded read & repair guards.
        hugePath = root.join("huge.jsonl").mustOk
        _ <- fs.injectSyntheticLargeFile(hugePath, ByteOffset.parse(1L << 32).mustOk)
        hugeUnbounded <- Abort.run[JsonlFsError](
          fs.readRange(hugePath, ByteOffset.zero, Maybe.empty)
        )
        hugeEof <- Abort.run[JsonlFsError](
          fs.readRange(hugePath, ByteOffset.parse(1L << 32).mustOk, Maybe.empty)
        )
        hugeRepair <- Abort.run[JsonlFsError](
          fs.repairPrefix(hugePath, ByteOffset.parse(1L << 32).mustOk, SyncPolicy.Data)
        )
        maxPath = root.join("max.jsonl").mustOk
        maxOffset = ByteOffset.parse(Long.MaxValue).mustOk
        _ <- fs.injectSyntheticLargeFile(maxPath, maxOffset)
        maxUnbounded <- Abort.run[JsonlFsError](
          fs.readRange(maxPath, ByteOffset.zero, Maybe.empty)
        )
        maxEof <- Abort.run[JsonlFsError](fs.readRange(maxPath, maxOffset, Maybe.empty))
      yield
        assert(hasRoot && hasStreams)
        assert(absentStat == Result.Success(Maybe.Absent))
        assert(absentRead == Result.Failure(JsonlFsError.NotFound(missing)))
        assert(absentRepair == Result.Failure(JsonlFsError.NotFound(missing)))
        assert(listed == Result.Success(Chunk("a.jsonl", "b.jsonl")))
        assert(absentList == Result.Success(Chunk.empty))
        assert(eofRead == Result.Success(Chunk.empty))
        assert(oobRead.isFailure)
        assert(statBefore != statAfter)
        assert(sizeBeforeRepair == Result.Success(Maybe.Present(ByteOffset.parse(5L).mustOk)))
        assert(sizeAfterRepair == Result.Success(Maybe.Present(ByteOffset.parse(3L).mustOk)))
        assert(statAfterRepair != statAfter)
        assert(repairedBytes == Maybe.Present(bytes("123")))
        assert(repairsCount == 1)
        assert(oobRepair.isFailure)
        assert(hugeUnbounded.isFailure)
        assert(hugeEof == Result.Success(Chunk.empty))
        assert(hugeRepair.isFailure)
        assert(maxUnbounded.isFailure)
        assert(maxEof == Result.Success(Chunk.empty))
    }

    "serializes fibers, never executes body on forced timeout, and releases on cancellation" in {
      for
        fs <- InMemoryFileSystem.init
        lockPath = FsPath.parse("/mem/store/store.lock").mustOk
        ranOnTimeout <- AtomicBoolean.init(false)
        _ <- fs.setForceLockTimeout(true)
        timedOut <- Abort.run[JsonlFsError](
          fs.withLock(lockPath, LockMode.Exclusive, LockTimeout.default, StaleLockTtl.default) {
            ranOnTimeout.set(true)
          }
        )
        ranFlag <- ranOnTimeout.get
        _ <- fs.setForceLockTimeout(false)
        // Typed body failure preserves exact error and releases lock.
        bodyFail <- Abort.run[JsonlFsError](
          fs.withLock(lockPath, LockMode.Shared, LockTimeout.default, StaleLockTtl.default) {
            Abort.fail(JsonlFsError.NotFound(lockPath))
          }
        )
        // Cancellation while holding lock releases gate for immediate reacquisition.
        entered <- Latch.init(1)
        hold <- Latch.init(1)
        fiber <- Fiber.initUnscoped {
          Abort.run[JsonlFsError](
            fs.withLock(lockPath, LockMode.Exclusive, LockTimeout.default, StaleLockTtl.default) {
              entered.release.map(_ => hold.await)
            }
          )
        }
        _ <- entered.await
        _ <- fiber.interrupt
        reacquired <- Abort.run[JsonlFsError](
          fs.withLock(lockPath, LockMode.Exclusive, LockTimeout.default, StaleLockTtl.default)(42)
        )
        // Concurrent appends under lock lose zero bytes.
        logPath = FsPath.parse("/mem/store/concurrent.log").mustOk
        _ <- Async.foreach((1 to 20).toSeq) { idx =>
          Abort
            .run[JsonlFsError](
              fs.withLock(lockPath, LockMode.Exclusive, LockTimeout.default, StaleLockTtl.default) {
                fs.appendBytes(logPath, bytes(s"line-$idx\n"), SyncPolicy.NoSync)
              }
            )
            .unit
        }
        rawOpt <- fs.rawFile(logPath)
      yield
        assert(
          timedOut == Result.Failure(
            JsonlFsError.LockTimeoutExceeded(lockPath, LockTimeout.default)
          )
        )
        assert(!ranFlag)
        assert(bodyFail == Result.Failure(JsonlFsError.NotFound(lockPath)))
        assert(reacquired == Result.Success(42))
        val text = rawOpt.map(c => new String(c.toArray, StandardCharsets.UTF_8)).getOrElse("")
        val lines = text.split("\n").toSet
        assert(lines.size == 20)
    }
  }
end JsonlConfigAndStemTest
