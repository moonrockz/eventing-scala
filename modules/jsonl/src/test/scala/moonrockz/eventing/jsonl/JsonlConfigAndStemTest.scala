package moonrockz.eventing.jsonl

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
      assert(JsonlRootDir.parse("") == Left(JsonlConfigError.EmptyRootDir))
      assert(
        JsonlRootDir.parse(" /a\t") == Left(JsonlConfigError.InvalidRootDirControlChar(" /a\t"))
      )
      assert(
        JsonlRootDir.parse("/a\u0000b") == Left(
          JsonlConfigError.InvalidRootDirControlChar("/a\u0000b")
        )
      )
      assert(
        JsonlRootDir.parse("/a\u007fb") == Left(
          JsonlConfigError.InvalidRootDirControlChar("/a\u007fb")
        )
      )
      assert(
        JsonlRootDir.parse(" /store") == Left(
          JsonlConfigError.InvalidRootDirWhitespace(" /store")
        )
      )
      assert(
        JsonlRootDir.parse("\u0085/store") == Left(
          JsonlConfigError.InvalidRootDirWhitespace("\u0085/store")
        )
      )
      assert(
        JsonlRootDir.parse("\u00a0/store") == Left(
          JsonlConfigError.InvalidRootDirWhitespace("\u00a0/store")
        )
      )
      assert(
        JsonlRootDir.parse("/store\u3000") == Left(
          JsonlConfigError.InvalidRootDirWhitespace("/store\u3000")
        )
      )
      // Non-source whitespace (U+200B) and interior NBSP are accepted matching MoonBit pin.
      assert(JsonlRootDir.parse("\u200b/store").isRight)
      assert(JsonlRootDir.parse("/store/a\u00a0b").isRight)
    }

    "enforces LockTimeout and StaleLockTtl bounds and explicit layout config" in {
      assert(LockTimeout.parse(-1) == Left(JsonlConfigError.NegativeLockTimeout(-1)))
      assert(LockTimeout.parse(0).map(_.millis) == Right(0))
      assert(LockTimeout.parse(3_600_000).map(_.millis) == Right(3_600_000))
      assert(
        LockTimeout.parse(3_600_001) == Left(
          JsonlConfigError.LockTimeoutTooLarge(3_600_001, 3_600_000)
        )
      )

      assert(
        StaleLockTtl.parse(999) == Left(JsonlConfigError.StaleLockTtlTooSmall(999, 1_000))
      )
      assert(StaleLockTtl.parse(1_000).map(_.millis) == Right(1_000))
      assert(StaleLockTtl.parse(3_600_000).map(_.millis) == Right(3_600_000))
      assert(
        StaleLockTtl.parse(3_600_001) == Left(
          JsonlConfigError.StaleLockTtlTooLarge(3_600_001, 3_600_000)
        )
      )

      assert(JsonlLayout.parse("single_log") == Maybe.Present(JsonlLayout.SingleLog))
      assert(JsonlLayout.parse("per_stream") == Maybe.Present(JsonlLayout.PerStream))
      assert(JsonlLayout.parse("other") == Maybe.Absent)

      for
        clock <- FakeClock.init(Timestamp.parse(0L).toOption.get)
        root = JsonlRootDir.parse("/tmp/store").toOption.get
        cfg = JsonlConfig.directory(root, clock.clock, JsonlLayout.PerStream)
        updated = cfg
          .withSyncPolicy(SyncPolicy.Full)
          .withRecoveryPolicy(RecoveryPolicy.Strict)
          .withLockTimeout(LockTimeout.parse(250).toOption.get)
          .withStaleLockTtl(StaleLockTtl.parse(10_000).toOption.get)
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
      val stemA = SafeFileStem.forStream(StreamId.parse("A").toOption.get).toOption.get.value
      assert(stemA == "a--af63fc4c860222ec")

      val stemUnicode =
        SafeFileStem.forStream(StreamId.parse("é🌙").toOption.get).toOption.get.value
      assert(stemUnicode == "id--53023fbdce8939a3")

      val stemUnderscore =
        SafeFileStem.forStream(StreamId.parse("A_B").toOption.get).toOption.get.value
      assert(stemUnderscore.startsWith("a_b--"))

      // 47 'a' chars followed by ".b" caps at 48 ("aaa...a-") BEFORE trimming trailing '-' -> 47 'a's.
      val boundaryId = StreamId.parse(("a" * 47) + ".b").toOption.get
      val boundaryStem = SafeFileStem.forStream(boundaryId).toOption.get.value
      val slugPart = boundaryStem.substring(0, boundaryStem.indexOf("--"))
      assert(slugPart == "a" * 47)

      // Case-only difference produces distinct stems.
      val upper = SafeFileStem.forStream(StreamId.parse("Session-A").toOption.get).toOption.get
      val lower = SafeFileStem.forStream(StreamId.parse("session-a").toOption.get).toOption.get
      assert(upper != lower)

      // Unsafe characters and Windows reserved names produce safe stems.
      val samples = Chunk("session/Agent:42", "../CON", "a*b?c<d>e|f", "🌙" * 100)
      samples.foreach { raw =>
        val sid = StreamId.parse(raw).toOption.get
        val stem = SafeFileStem.forStream(sid).toOption.get.value
        assert(stem.length <= 66)
        assert(stem.matches("^[a-z0-9_-]{1,48}--[0-9a-f]{16}$"))
        assert(stem != "con")
      }

      val projStem =
        SafeFileStem.forProjection(ProjectionName.parse("audit/v1").toOption.get).toOption.get
      assert(projStem.value.startsWith("audit-v1--"))
    }

    "rejects lone UTF-16 surrogates to prevent silent stem collisions" in {
      val high = StreamId.parse("\uD800").toOption.get
      val low = StreamId.parse("\uDC00").toOption.get
      assert(SafeFileStem.forStream(high).isLeft)
      assert(SafeFileStem.forStream(low).isLeft)

      val projHigh = ProjectionName.parse("p\uD800").toOption.get
      assert(SafeFileStem.forProjection(projHigh).isLeft)
    }
  }

  "FsPath, ByteOffset, and ByteLength" - {
    "enforces strict path parsing and lexical child containment on join" in {
      assert(FsPath.parse("").isLeft)
      assert(FsPath.parse(" /a\t").isLeft)
      assert(FsPath.parse(" /a").isLeft)
      assert(FsPath.parse("/a\u3000").isLeft)
      assert(FsPath.parse("/a/b/").map(_.value) == Right("/a/b"))
      assert(FsPath.parse("a\\b\\").map(_.value) == Right("a/b"))
      assert(FsPath.parse("/").map(_.value) == Right("/"))

      val base = FsPath.parse("/store/root").toOption.get
      assert(base.join("manifest.json").map(_.value) == Right("/store/root/manifest.json"))
      assert(base.join("").isLeft)
      assert(base.join(" lead").isLeft)
      assert(base.join("trail ").isLeft)
      assert(base.join("a\tb").isLeft)
      assert(base.join("a/b").isLeft)
      assert(base.join("a\\b").isLeft)
      assert(base.join(".").isLeft)
      assert(base.join("..").isLeft)
      assert(base.join("C:foo").isLeft)
      assert(base.join("\\\\server").isLeft)
    }

    "enforces 64-bit ByteOffset and 32-bit ByteLength bounds and checked overflow" in {
      assert(ByteOffset.parse(-1L) == Left(JsonlFsError.InvalidOffset(-1L)))
      assert(ByteOffset.parse(0L).map(_.value) == Right(0L))
      assert(ByteOffset.parse(1L << 32).map(_.value) == Right(1L << 32))
      val max = ByteOffset.parse(Long.MaxValue).toOption.get
      val one = ByteLength.parse(1).toOption.get
      assert(max.advance(ByteLength.zero) == Right(max))
      assert(max.advance(one).isLeft)
      assert(max.advanceLong(1L).isLeft)
      assert(ByteOffset.zero.advanceLong(-1L).isLeft)

      assert(ByteLength.parse(-1) == Left(JsonlFsError.InvalidLength(-1)))
      assert(ByteLength.parse(Int.MaxValue).map(_.value) == Right(Int.MaxValue))
    }
  }

  "InMemoryFileSystem" - {
    "satisfies filesystem contract edge cases including synthetic 64-bit sizes" in {
      for
        fs <- InMemoryFileSystem.init
        root = FsPath.parse("/mem/store").toOption.get
        streamsDir = root.join("streams").toOption.get
        fileA = streamsDir.join("b.jsonl").toOption.get
        fileB = streamsDir.join("a.jsonl").toOption.get
        hidden = streamsDir.join(".tmp").toOption.get
        nestedDir = streamsDir.join("sub").toOption.get
        nestedFile = nestedDir.join("nested.jsonl").toOption.get
        missing = root.join("missing.jsonl").toOption.get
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
        absentList <- Abort.run[JsonlFsError](fs.listFiles(root.join("nope").toOption.get))
        eofRead <- Abort.run[JsonlFsError](
          fs.readRange(fileA, ByteOffset.parse(5L).toOption.get, Maybe.empty)
        )
        oobRead <- Abort.run[JsonlFsError](
          fs.readRange(fileA, ByteOffset.parse(6L).toOption.get, Maybe.empty)
        )
        statBefore <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        _ <- Abort.run[JsonlFsError](fs.writeAtomic(fileB, bytes("12345"), SyncPolicy.Data))
        statAfter <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        // repairPrefix success, identity bump, repairCalls increment, and validLength > fileSize rejection.
        sizeBeforeRepair <- Abort.run[JsonlFsError](fs.fileSize(fileB))
        _ <- Abort.run[JsonlFsError](
          fs.repairPrefix(fileB, ByteOffset.parse(3L).toOption.get, SyncPolicy.Data)
        )
        statAfterRepair <- Abort.run[JsonlFsError](fs.fileStat(fileB))
        sizeAfterRepair <- Abort.run[JsonlFsError](fs.fileSize(fileB))
        repairedBytes <- fs.rawFile(fileB)
        repairsCount <- fs.repairCalls
        oobRepair <- Abort.run[JsonlFsError](
          fs.repairPrefix(fileB, ByteOffset.parse(99L).toOption.get, SyncPolicy.Data)
        )
        // Synthetic 64-bit large files (2^32 and Long.MaxValue) unbounded read & repair guards.
        hugePath = root.join("huge.jsonl").toOption.get
        _ <- fs.injectSyntheticLargeFile(hugePath, ByteOffset.parse(1L << 32).toOption.get)
        hugeUnbounded <- Abort.run[JsonlFsError](
          fs.readRange(hugePath, ByteOffset.zero, Maybe.empty)
        )
        hugeEof <- Abort.run[JsonlFsError](
          fs.readRange(hugePath, ByteOffset.parse(1L << 32).toOption.get, Maybe.empty)
        )
        hugeRepair <- Abort.run[JsonlFsError](
          fs.repairPrefix(hugePath, ByteOffset.parse(1L << 32).toOption.get, SyncPolicy.Data)
        )
        maxPath = root.join("max.jsonl").toOption.get
        maxOffset = ByteOffset.parse(Long.MaxValue).toOption.get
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
        assert(sizeBeforeRepair == Result.Success(Maybe.Present(ByteOffset.parse(5L).toOption.get)))
        assert(sizeAfterRepair == Result.Success(Maybe.Present(ByteOffset.parse(3L).toOption.get)))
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
        lockPath = FsPath.parse("/mem/store/store.lock").toOption.get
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
        logPath = FsPath.parse("/mem/store/concurrent.log").toOption.get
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
