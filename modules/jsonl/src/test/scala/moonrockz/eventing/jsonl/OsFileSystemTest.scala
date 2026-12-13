package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.*
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

class OsFileSystemTest extends Test[Async]:
  private def utf8(s: String): Chunk[Byte] =
    Chunk.from(s.getBytes(StandardCharsets.UTF_8))

  private def unwrap[E, A](result: Result[E, A]): A < Abort[Throwable] =
    Abort.get(result.mapFailure(err => new IllegalStateException(err.toString)))

  private def withTempRoot[A](
      prefix: String
  )(body: FsPath => A < (Async & Abort[Throwable])): A < (Async & Abort[Throwable]) =
    Scope.run {
      Abort
        .run[FileSystemException](FileSystem.host.tempDir(prefix))
        .map {
          case Result.Success(handle) =>
            unwrap(FsPath.parse(OsFileSystem.pathString(handle.path))).map { rootPath =>
              Scope
                .ensure(
                  Async.uninterruptible(
                    Abort.run[FileSystemException](FileSystem.host.removeAll(handle.path)).unit
                  )
                )
                .map(_ => body(rootPath))
            }
          case Result.Failure(err) => Abort.fail(err)
          case Result.Panic(cause) => Abort.panic(cause)
        }
    }

  private def awaitFileExists(path: Path, maxMs: Int): Boolean < Async =
    def loop(elapsed: Int): Boolean < Async =
      Abort.run[FileSystemException](FileSystem.host.exists(path)).map {
        case Result.Success(true) => true
        case _                    =>
          if elapsed >= maxMs then false
          else Async.sleep(10.millis).map(_ => loop(elapsed + 10))
      }
    loop(0)

  "OsFileSystem I/O, streaming repair, and fileStat" - {
    "supports >64 KiB chunked readRange and repairPrefix, CreateNew collision retry, zero-length repair, all SyncPolicy modes, and sorted non-hidden listFiles" in {
      withTempRoot("eventing-jsonl-os-io-") { root =>
        for
          fs <- OsFileSystem.init
          sub <- unwrap(root.join("sub"))
          nested <- unwrap(sub.join("deep"))
          _ <- Abort.run[JsonlFsError](fs.mkdirAll(nested))
          bigFile <- unwrap(sub.join("big.jsonl"))
          // 160_000 bytes spans 3 x 64 KiB chunks.
          payloadA = Chunk.from(Array.tabulate[Byte](100_000)(i => ('a' + (i % 26)).toByte))
          payloadB = Chunk.from(Array.tabulate[Byte](60_000)(i => ('A' + (i % 26)).toByte))
          _ <- Abort.run[JsonlFsError](fs.appendBytes(bigFile, payloadA, SyncPolicy.Data))
          _ <- Abort.run[JsonlFsError](fs.appendBytes(bigFile, payloadB, SyncPolicy.Full))
          fullRead <- Abort.run[JsonlFsError](fs.readRange(bigFile, ByteOffset.zero, Maybe.empty))
          off65k <- unwrap(ByteOffset.parse(65_000L))
          len40k <- unwrap(ByteLength.parse(40_000))
          midSlice <- Abort.run[JsonlFsError](
            fs.readRange(bigFile, off65k, Maybe.Present(len40k))
          )
          // Pre-seed the EXACT next colliding temp candidate (`seq = 1`) with longer stale content
          // so reserveSiblingTemp genuinely hits FileAlreadyExistsException and retries to seq = 2!
          collidingRecover <- unwrap(
            FsPath.parse(s"${bigFile.value}.recover.${fs.instanceNonce}.1.tmp")
          )
          staleContent = utf8("STALE-TAIL-DATA" * 1000)
          _ <- Abort.run[JsonlFsError](
            fs.appendBytes(collidingRecover, staleContent, SyncPolicy.NoSync)
          )
          off100k <- unwrap(ByteOffset.parse(100_000L))
          _ <- Abort.run[JsonlFsError](fs.repairPrefix(bigFile, off100k, SyncPolicy.NoSync))
          afterRepair <- Abort.run[JsonlFsError](
            fs.readRange(bigFile, ByteOffset.zero, Maybe.empty)
          )
          // Zero-length prefix repair produces exact empty file.
          _ <- Abort.run[JsonlFsError](fs.repairPrefix(bigFile, ByteOffset.zero, SyncPolicy.Data))
          afterZeroRepair <- Abort.run[JsonlFsError](
            fs.readRange(bigFile, ByteOffset.zero, Maybe.empty)
          )
          // Pre-seed exact next colliding writeAtomic temp candidate (`seq = 4`) as well!
          zFile <- unwrap(sub.join("z.jsonl"))
          collidingWrite <- unwrap(FsPath.parse(s"${zFile.value}.tmp.${fs.instanceNonce}.4.tmp"))
          _ <- Abort.run[JsonlFsError](
            fs.appendBytes(collidingWrite, staleContent, SyncPolicy.NoSync)
          )
          _ <- Abort.run[JsonlFsError](fs.writeAtomic(zFile, utf8("z"), SyncPolicy.Data))
          aFile <- unwrap(sub.join("a.jsonl"))
          _ <- Abort.run[JsonlFsError](fs.writeAtomic(aFile, utf8("a"), SyncPolicy.Full))
          hiddenFile <- unwrap(sub.join(".hidden"))
          _ <- Abort.run[JsonlFsError](fs.writeAtomic(hiddenFile, utf8("h"), SyncPolicy.NoSync))
          // Remove our two pre-seeded collision fixtures before checking clean sorted listFiles.
          _ <- Abort.run[FileSystemException](FileSystem.host.remove(Path(collidingRecover.value)))
          _ <- Abort.run[FileSystemException](FileSystem.host.remove(Path(collidingWrite.value)))
          listed <- Abort.run[JsonlFsError](fs.listFiles(sub))
          zContent <- Abort.run[JsonlFsError](fs.readRange(zFile, ByteOffset.zero, Maybe.empty))
          missingFile <- unwrap(sub.join("missing.jsonl"))
          missingRead <- Abort.run[JsonlFsError](
            fs.readRange(missingFile, ByteOffset.zero, Maybe.empty)
          )
          missingStat <- Abort.run[JsonlFsError](fs.fileStat(missingFile))
        yield
          assert(fullRead == Result.Success(payloadA ++ payloadB))
          assert(midSlice == Result.Success((payloadA ++ payloadB).slice(65_000, 105_000)))
          assert(afterRepair == Result.Success(payloadA))
          assert(afterZeroRepair == Result.Success(Chunk.empty))
          assert(zContent == Result.Success(utf8("z")))
          assert(listed == Result.Success(Chunk("a.jsonl", "big.jsonl", "deep", "z.jsonl")))
          assert(missingRead match
            case Result.Failure(JsonlFsError.NotFound(_)) => true
            case _                                        => false)
          assert(missingStat == Result.Success(Maybe.Absent))
      }
    }

    "detects equal-size and larger atomic replacements on an already-open JsonlStore handle via fileStat" in {
      withTempRoot("eventing-jsonl-os-replace-") { root =>
        for
          ts <- unwrap(Timestamp.parse(1_700_000_000_000L))
          clock <- FakeClock.init(ts)
          rootDir <- unwrap(JsonlRootDir.parse(root.value))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog)
          store <- Abort.run[JsonlOpenError](JsonlStore.openOs(cfg)).map {
            case Result.Success(s)   => s
            case Result.Failure(err) => Abort.fail(new RuntimeException(err.toString))
            case Result.Panic(cause) => Abort.panic(cause)
          }
          s1 <- unwrap(StreamId.parse("s1"))
          e1 <- unwrap(EventId.parse("e1"))
          t1 <- unwrap(EventType.parse("t1"))
          _ <- Abort.run[EventStoreError](
            store.eventStore.append(
              s1,
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  e1,
                  t1,
                  payload = Payload.Json(Structure.Value.Integer(1L))
                )
              )
            )
          )
          logPath <- unwrap(root.join("events.jsonl"))
          e9 <- unwrap(EventId.parse("e9"))
          // Atomically replace events.jsonl with a DIFFERENT valid event of the EXACT same byte length!
          replEvt = StoredEvent(
            eventId = e9,
            streamId = s1,
            streamVersion = StreamVersion.first,
            globalPosition = GlobalPosition.first,
            eventType = t1,
            recordedAt = ts,
            data = Payload.Json(Structure.Value.Integer(9L))
          )
          replBytes <- unwrap(JsonlCodec.encodeEventBatch(Chunk(replEvt)))
          expectedLen <- unwrap(ByteOffset.parse(replBytes.size.toLong))
          origSize <- Abort.run[JsonlFsError](store.fs.fileSize(logPath))
          _ <- Abort.run[JsonlFsError](store.fs.writeAtomic(logPath, replBytes, SyncPolicy.Data))
          afterSameSize <- Abort.run[EventStoreError](
            store.eventStore.readAll(ReadAllOptions.default)
          )
          // Larger replacement with different prefix also reloads cleanly.
          e7 <- unwrap(EventId.parse("e7"))
          e8 <- unwrap(EventId.parse("e8"))
          v2 <- unwrap(StreamVersion.parse(2L))
          gp2 <- unwrap(GlobalPosition.parse(2L))
          replEvt1 = replEvt.copy(eventId = e7)
          replEvt2 = replEvt.copy(eventId = e8, streamVersion = v2, globalPosition = gp2)
          largerBytes <- unwrap(JsonlCodec.encodeEventBatch(Chunk(replEvt1, replEvt2)))
          _ <- Abort.run[JsonlFsError](store.fs.writeAtomic(logPath, largerBytes, SyncPolicy.Data))
          afterLarger <- Abort.run[EventStoreError](
            store.eventStore.readAll(ReadAllOptions.default)
          )
          _ <- Abort.run[EventStoreError](store.close)
        yield
          assert(origSize == Result.Success(Maybe.Present(expectedLen)))
          assert(afterSameSize.map(_.map(_.eventId)) == Result.Success(Chunk(e9)))
          assert(afterLarger.map(_.map(_.eventId)) == Result.Success(Chunk(e7, e8)))
      }
    }
  }

  "OsFileSystem locking and cross-process coordination" - {
    "preserves Tier 1 permits across timeouts and cancellations, never times out long body, drains on close, and canonicalizes lock aliases" in {
      withTempRoot("eventing-jsonl-os-lock-") { root =>
        for
          fs <- OsFileSystem.init
          lockLower <- unwrap(root.join("store.lock"))
          lockUpper <- unwrap(root.join("STORE.lock"))
          t0 <- unwrap(LockTimeout.parse(0))
          t30 <- unwrap(LockTimeout.parse(30))
          t80 <- unwrap(LockTimeout.parse(80))
          t500 <- unwrap(LockTimeout.parse(500))
          // 1. Body lasting 140 ms succeeds under 80 ms acquisition timeout (timeout bounds wait only!).
          longBodyRes <- Abort.run[JsonlFsError](
            fs.withLock(lockLower, LockMode.Exclusive, t80, StaleLockTtl.default) {
              Async.sleep(140.millis).map(_ => 77)
            }
          )
          // 2. Contended Tier 1 gate: 0ms immediate + 30ms bounded fail without losing permits;
          //    interrupting body releases permit cleanly for reacquisition (P1-4).
          entered <- Latch.init(1)
          hold <- Latch.init(1)
          holder <- Fiber.initUnscoped {
            Abort.run[JsonlFsError](
              fs.withLock(
                lockLower,
                LockMode.Exclusive,
                LockTimeout.default,
                StaleLockTtl.default
              ) {
                entered.release.map(_ => hold.await)
              }
            )
          }
          _ <- entered.await
          imm <- Abort.run[JsonlFsError](
            fs.withLock(lockLower, LockMode.Exclusive, t0, StaleLockTtl.default)(1)
          )
          bounded <- Abort.run[JsonlFsError](
            fs.withLock(lockUpper, LockMode.Shared, t30, StaleLockTtl.default)(2)
          )
          _ <- holder.interrupt
          _ <- holder.getResult
          afterInterrupt <- Abort.run[JsonlFsError](
            fs.withLock(lockLower, LockMode.Exclusive, t500, StaleLockTtl.default)(99)
          )
          // 3. Separate OsFileSystem handles coordinate via Tier 2 OS lock on canonical base
          //    (testing both exact store.lock and case alias STORE.lock — P2-3).
          fs2 <- OsFileSystem.init
          e2 <- Latch.init(1)
          h2 <- Latch.init(1)
          f2 <- Fiber.initUnscoped {
            Abort.run[JsonlFsError](
              fs.withLock(
                lockLower,
                LockMode.Exclusive,
                LockTimeout.default,
                StaleLockTtl.default
              ) {
                e2.release.map(_ => h2.await)
              }
            )
          }
          _ <- e2.await
          aliasContended <- Abort.run[JsonlFsError](
            fs2.withLock(lockUpper, LockMode.Shared, t30, StaleLockTtl.default)(3)
          )
          _ <- h2.release
          _ <- f2.get
          // Shared + Shared across two independent handles succeeds concurrently!
          s1Entered <- Latch.init(1)
          s1Release <- Latch.init(1)
          s1Fiber <- Fiber.initUnscoped {
            Abort.run[JsonlFsError](
              fs.withLock(lockLower, LockMode.Shared, LockTimeout.default, StaleLockTtl.default) {
                s1Entered.release.map(_ => s1Release.await)
              }
            )
          }
          _ <- s1Entered.await
          shared2 <- Abort.run[JsonlFsError](
            fs2.withLock(lockLower, LockMode.Shared, t30, StaleLockTtl.default)(123)
          )
          _ <- s1Release.release
          _ <- s1Fiber.get
          // 4. JsonlStore.close drains active Tier 1 lock holder via withInProcessGate before finishing!
          ts <- unwrap(Timestamp.parse(1_700_000_000_000L))
          clock <- FakeClock.init(ts)
          storeSub <- unwrap(root.join("drain-store"))
          rootDir <- unwrap(JsonlRootDir.parse(storeSub.value))
          store <- Abort
            .run[JsonlOpenError](
              JsonlStore.openOs(JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog))
            )
            .map {
              case Result.Success(s)   => s
              case Result.Failure(err) => Abort.fail(new RuntimeException(err.toString))
              case Result.Panic(cause) => Abort.panic(cause)
            }
          storeLock <- unwrap(storeSub.join("store.lock"))
          drainEntered <- Latch.init(1)
          drainHold <- Latch.init(1)
          closeDone <- AtomicBoolean.init(false)
          activeOp <- Fiber.initUnscoped {
            Abort.run[JsonlFsError](
              store.fs.withLock(
                storeLock,
                LockMode.Exclusive,
                LockTimeout.default,
                StaleLockTtl.default
              ) {
                drainEntered.release.map(_ => drainHold.await)
              }
            )
          }
          _ <- drainEntered.await
          closeFiber <- Fiber.initUnscoped {
            Abort.run[EventStoreError](store.close).map { res =>
              closeDone.set(true).map(_ => res)
            }
          }
          _ <- Async.sleep(25.millis)
          closedWhileHeld <- closeDone.get
          _ <- drainHold.release
          _ <- activeOp.get
          closeRes <- closeFiber.get
          afterCloseRead <- Abort.run[EventStoreError](
            store.eventStore.readAll(ReadAllOptions.default)
          )
        yield
          assert(longBodyRes == Result.Success(77))
          assert(imm match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(bounded match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(afterInterrupt == Result.Success(99))
          assert(aliasContended match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(shared2 == Result.Success(123))
          assert(!closedWhileHeld)
          assert(closeRes == Result.Success(()))
          assert(afterCloseRead match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
      }
    }

    "enforces bidirectional two-process POSIX lock exclusion, single-deadline budget, and store.lock persistence" in {
      withTempRoot("eventing-jsonl-os-xproc-") { root =>
        for
          fs <- OsFileSystem.init
          lockPath <- unwrap(root.join("store.lock"))
          sentinelStr = lockPath.value
          readyPath <- unwrap(root.join("child.ready"))
          probeOutPath <- unwrap(root.join("probe.out"))
          // 1. Reverse-direction two-process test: OsFileSystem acquires Exclusive FIRST, then
          //    an independent child process probes OS lock exclusion & marker/claim format!
          //    (Directly verifies JVM & Native never drop their fcntl lock before body runs.)
          pyProbeScript =
            s"""import fcntl, os
               |sentinel = ${"\""}$sentinelStr${"\""}
               |node_excl = sentinel + ".exclusive"
               |out_file = ${"\""}${probeOutPath.value}${"\""}
               |if os.path.exists(node_excl):
               |    lines = [l.rstrip("\\r") for l in open(node_excl).read().splitlines()]
               |    ok = len(lines) == 3 and lines[0] != "" and lines[1].isdigit() and lines[2] != ""
               |    open(out_file, "w").write("NODE_CLAIM" if ok else "BAD_NODE_CLAIM")
               |else:
               |    fd = os.open(sentinel, os.O_RDWR)
               |    marker = os.read(fd, 128).decode("utf-8", errors="replace").strip()
               |    try:
               |        fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
               |        fcntl.lockf(fd, fcntl.LOCK_UN)
               |        open(out_file, "w").write("NOT_LOCKED:" + marker)
               |    except BlockingIOError:
               |        open(out_file, "w").write("BUSY_POSIX:" + marker)
               |    os.close(fd)
               |""".stripMargin
          probeResult <- Abort.run[JsonlFsError](
            fs.withLock(
              lockPath,
              LockMode.Exclusive,
              LockTimeout.default,
              StaleLockTtl.default
            ) {
              Scope.run {
                Abort
                  .run[CommandException](Command("python3", "-c", pyProbeScript).spawn)
                  .map {
                    case Result.Success(p) =>
                      Abort.run[CommandException](p.waitFor).map(_ => ())
                    case Result.Failure(err) =>
                      Abort.fail(JsonlFsError.IoFailure("spawn", lockPath, err.getMessage))
                    case Result.Panic(cause) => Abort.panic(cause)
                  }
              }
            }
          )
          probeBytes <- Abort.run[JsonlFsError](
            fs.readRange(probeOutPath, ByteOffset.zero, Maybe.empty)
          )
          probeText = probeBytes match
            case Result.Success(b) => new String(b.toArray, StandardCharsets.UTF_8).trim
            case _                 => ""
          afterReleaseEntries <- Abort.run[JsonlFsError](fs.listFiles(root))
          sentinelAfterSize <- Abort.run[JsonlFsError](fs.fileSize(lockPath))

          // 2. Forward two-process test + single-deadline non-extension across Tier 1 & Tier 2:
          //    External Python process holds fcntl LOCK_EX + exclusive:<pid> until stop file exists.
          stopExclPath <- unwrap(root.join("excl.stop"))
          pyExclScript =
            s"""import fcntl, os, time
               |fd = os.open(${"\""}$sentinelStr${"\""}, os.O_CREAT | os.O_RDWR, 0o644)
               |fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
               |os.ftruncate(fd, 0)
               |os.lseek(fd, 0, os.SEEK_SET)
               |os.write(fd, f"exclusive:{os.getpid()}\\n".encode())
               |tmp = ${"\""}${readyPath.value}.tmp${"\""}
               |with open(tmp, "w") as f:
               |  f.write("ok")
               |os.replace(tmp, ${"\""}${readyPath.value}${"\""})
               |deadline = time.monotonic() + 30.0
               |while not os.path.exists(${"\""}${stopExclPath.value}${"\""}) and time.monotonic() < deadline:
               |  time.sleep(0.01)
               |os.ftruncate(fd, 0)
               |fcntl.lockf(fd, fcntl.LOCK_UN)
               |os.close(fd)
               |""".stripMargin
          t0 <- unwrap(LockTimeout.parse(0))
          t80 <- unwrap(LockTimeout.parse(80))
          t2000 <- unwrap(LockTimeout.parse(2_000))
          fwdRes <- Scope.run {
            for
              proc <- Abort
                .run[CommandException](Command("python3", "-c", pyExclScript).spawn)
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(err)
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              _ <- Scope.ensure(
                Abort
                  .run[JsonlFsError](fs.writeAtomic(stopExclPath, utf8("stop"), SyncPolicy.NoSync))
                  .unit
              )
              ready <- awaitFileExists(Path(readyPath.value), 5_000)
              immFail <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t0, StaleLockTtl.default)(1)
              )
              // Single-deadline check: hold Tier 1 gate for 60 ms while Tier 2 is held by child;
              // a waiter with 80 ms total budget MUST fail quickly on the shared deadline (~80 ms)
              // rather than getting a fresh 80 ms Tier 2 budget after Tier 1 finishes!
              gateEntered <- Latch.init(1)
              gateHolder <- Fiber.initUnscoped {
                Abort.run[JsonlFsError](
                  fs.withInProcessGate {
                    gateEntered.release.map(_ => Async.sleep(60.millis))
                  }
                )
              }
              _ <- gateEntered.await
              startMs <- Clock.now.map(_.toJava.toEpochMilli)
              singleDeadlineFail <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t80, StaleLockTtl.default)(2)
              )
              elapsedMs <- Clock.now.map(_.toJava.toEpochMilli - startMs)
              _ <- gateHolder.get
              // Signal child to release after 40ms while bounded 2000ms wait acquires once released!
              releaser <- Fiber.initUnscoped {
                Async.sleep(40.millis).flatMap { _ =>
                  Abort
                    .run[JsonlFsError](
                      fs.writeAtomic(stopExclPath, utf8("stop"), SyncPolicy.NoSync)
                    )
                    .unit
                }
              }
              eventualOk <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t2000, StaleLockTtl.default)(42)
              )
              _ <- releaser.get
              _ <- Abort.run[CommandException](proc.waitFor).unit
            yield (ready, immFail, singleDeadlineFail, elapsedMs, eventualOk)
          }
        yield
          assert(probeResult == Result.Success(()))
          assert(
            probeText == "NODE_CLAIM" || probeText.startsWith("BUSY_POSIX:exclusive:")
          )
          assert(afterReleaseEntries match
            case Result.Success(names) =>
              !names.exists(_.contains(".kyo-lock")) &&
              (probeText == "NODE_CLAIM" || names.contains("store.lock"))
            case _ => false)
          if probeText.startsWith("BUSY_POSIX:") then
            assert(sentinelAfterSize == Result.Success(Maybe.Present(ByteOffset.zero)))
          assert(fwdRes._1)
          assert(fwdRes._2 match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(fwdRes._3 match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(fwdRes._4 < 280L)
          assert(fwdRes._5 == Result.Success(42))
      }
    }

    "supports two-process Shared+Shared concurrency, dead same-host RC7 reclaim, foreign-host & live legacy claim rejection, and deleted-claim body preservation" in {
      withTempRoot("eventing-jsonl-os-shared-node-") { root =>
        for
          fs <- OsFileSystem.init
          lockPath <- unwrap(root.join("store.lock"))
          sentinelStr = lockPath.value
          sharedReadyPath <- unwrap(root.join("shared.ready"))
          sharedStopPath <- unwrap(root.join("shared.stop"))
          nodePidPath <- unwrap(root.join("sleeper.pid"))
          sleeperStopPath <- unwrap(root.join("sleeper.stop"))
          deadPidPath <- unwrap(root.join("dead.pid"))
          t40 <- unwrap(LockTimeout.parse(40))
          t100 <- unwrap(LockTimeout.parse(100))
          t500 <- unwrap(LockTimeout.parse(500))
          stale1s <- unwrap(StaleLockTtl.parse(1_000))
          pySharedScript =
            s"""import fcntl, os, time
               |fd = os.open(${"\""}$sentinelStr${"\""}, os.O_CREAT | os.O_RDWR, 0o644)
               |fcntl.lockf(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
               |tmp = ${"\""}${sharedReadyPath.value}.tmp${"\""}
               |with open(tmp, "w") as f:
               |  f.write("ok")
               |os.replace(tmp, ${"\""}${sharedReadyPath.value}${"\""})
               |deadline = time.monotonic() + 30.0
               |while not os.path.exists(${"\""}${sharedStopPath.value}${"\""}) and time.monotonic() < deadline:
               |  time.sleep(0.01)
               |fcntl.lockf(fd, fcntl.LOCK_UN)
               |os.close(fd)
               |""".stripMargin
          pySleeperScript =
            s"""import os, time
               |tmp = ${"\""}${nodePidPath.value}.tmp${"\""}
               |with open(tmp, "w") as f:
               |  f.write(str(os.getpid()))
               |os.replace(tmp, ${"\""}${nodePidPath.value}${"\""})
               |deadline = time.monotonic() + 30.0
               |while not os.path.exists(${"\""}${sleeperStopPath.value}${"\""}) and time.monotonic() < deadline:
               |  time.sleep(0.01)
               |""".stripMargin
          pyDeadPidScript =
            s"""import os
               |tmp = ${"\""}${deadPidPath.value}.tmp${"\""}
               |with open(tmp, "w") as f:
               |  f.write(str(os.getpid()))
               |os.replace(tmp, ${"\""}${deadPidPath.value}${"\""})
               |""".stripMargin
          res <- Scope.run {
            for
              // 1. Two-process Shared + Shared concurrency: Python holds LOCK_SH until stop sentinel;
              //    OsFileSystem Shared succeeds concurrently!
              sharedProc <- Abort
                .run[CommandException](Command("python3", "-c", pySharedScript).spawn)
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(err)
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              _ <- Scope.ensure(
                Abort
                  .run[JsonlFsError](
                    fs.writeAtomic(sharedStopPath, utf8("stop"), SyncPolicy.NoSync)
                  )
                  .unit
              )
              sharedReady <- awaitFileExists(Path(sharedReadyPath.value), 5_000)
              sharedConcurrent <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Shared, t100, StaleLockTtl.default)(55)
              )
              _ <- Abort
                .run[JsonlFsError](fs.writeAtomic(sharedStopPath, utf8("stop"), SyncPolicy.NoSync))
                .unit
              _ <- Abort.run[CommandException](sharedProc.waitFor).unit

              // 2. Dead same-host Kyo RC7 3-line claim (`<host>\n<deadPid>\n<token>`):
              //    Reclaimed on Scala.js NodePathLock AND ignored as dead on JVM/Native!
              deadProc <- Abort
                .run[CommandException](Command("python3", "-c", pyDeadPidScript).spawn)
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(err)
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              _ <- Abort.run[CommandException](deadProc.waitFor).unit
              deadPidBytes <- Abort.run[JsonlFsError](
                fs.readRange(deadPidPath, ByteOffset.zero, Maybe.empty)
              )
              deadPid = deadPidBytes match
                case Result.Success(b) => new String(b.toArray, StandardCharsets.UTF_8).trim
                case _                 => "999999"
              exclClaimPath <- unwrap(root.join("store.lock.exclusive"))
              sameHostDeadClaim = s"${PlatformLock.localHostname}\n$deadPid\ndeadbeef01"
              _ <- Abort.run[JsonlFsError](
                fs.writeAtomic(exclClaimPath, utf8(sameHostDeadClaim), SyncPolicy.NoSync)
              )
              deadClaimRecovered <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t500, StaleLockTtl.default)(777)
              )
              _ <- Abort
                .run[FileSystemException](FileSystem.host.remove(Path(exclClaimPath.value)))
                .unit

              // 3. Foreign-host Kyo RC7 3-line claim (`foreign-host.invalid\n<deadPid>\n<token>`):
              //    Conservatively treated as alive across ALL 3 targets -> LockTimeoutExceeded!
              foreignClaim = s"foreign-host.invalid\n$deadPid\ndeadbeef02"
              _ <- Abort.run[JsonlFsError](
                fs.writeAtomic(exclClaimPath, utf8(foreignClaim), SyncPolicy.NoSync)
              )
              foreignBlocked <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t40, stale1s)(778)
              )
              _ <- Abort
                .run[FileSystemException](FileSystem.host.remove(Path(exclClaimPath.value)))
                .unit

              // 4. Live aged legacy MoonBit claim file (`store.lock.exclusive` with live PID & acquired_at_ms=1):
              //    MUST abort with LockTimeoutExceeded on ALL targets!
              sleeper <- Abort
                .run[CommandException](Command("python3", "-c", pySleeperScript).spawn)
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(err)
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              _ <- Scope.ensure(
                Abort
                  .run[JsonlFsError](
                    fs.writeAtomic(sleeperStopPath, utf8("stop"), SyncPolicy.NoSync)
                  )
                  .unit
              )
              pidReady <- awaitFileExists(Path(nodePidPath.value), 5_000)
              pidBytes <- Abort.run[JsonlFsError](
                fs.readRange(nodePidPath, ByteOffset.zero, Maybe.empty)
              )
              livePid = pidBytes match
                case Result.Success(b) => new String(b.toArray, StandardCharsets.UTF_8).trim
                case _                 => "1"
              legacyClaim =
                s"""{"pid":$livePid,"acquired_at_ms":1,"token":"legacy-moonbit-claim"}"""
              _ <- Abort.run[JsonlFsError](
                fs.writeAtomic(exclClaimPath, utf8(legacyClaim), SyncPolicy.NoSync)
              )
              liveNodeBlocked <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t40, stale1s)(7)
              )
              _ <- Abort
                .run[FileSystemException](FileSystem.host.remove(Path(exclClaimPath.value)))
                .unit
              _ <- Abort
                .run[JsonlFsError](fs.writeAtomic(sleeperStopPath, utf8("stop"), SyncPolicy.NoSync))
                .unit
              _ <- Abort.run[CommandException](sleeper.waitFor).unit

              // 5. Shared reader publishes 3-line RC7 `<sentinel>.shared.*` claim so Node exclusive
              //    writers wait for existing POSIX shared readers (and dead shared claims are reclaimed)!
              sharedClaimDuringHold <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Shared, LockTimeout.default, StaleLockTtl.default) {
                  fs.listFiles(root).map { names =>
                    names.filter(_.startsWith("store.lock.shared."))
                  }
                }
              )
              sharedClaimsAfterRelease <- Abort.run[JsonlFsError](
                fs.listFiles(root).map(_.filter(_.startsWith("store.lock.shared.")))
              )
              // Simulate a live POSIX shared reader claim file (`store.lock.shared.posix-<livePid2>-1`):
              // Exclusive MUST block (LockTimeoutExceeded) on ALL 3 targets (including Node.js!),
              // while Shared MUST succeed concurrently!
              nodePidPath2 <- unwrap(root.join("sleeper2.pid"))
              sleeper2StopPath <- unwrap(root.join("sleeper2.stop"))
              pySleeperScript2 =
                s"""import os, time
                   |tmp = ${"\""}${nodePidPath2.value}.tmp${"\""}
                   |with open(tmp, "w") as f:
                   |  f.write(str(os.getpid()))
                   |os.replace(tmp, ${"\""}${nodePidPath2.value}${"\""})
                   |deadline = time.monotonic() + 30.0
                   |while not os.path.exists(${"\""}${sleeper2StopPath.value}${"\""}) and time.monotonic() < deadline:
                   |  time.sleep(0.01)
                   |""".stripMargin
              sleeper2 <- Abort
                .run[CommandException](Command("python3", "-c", pySleeperScript2).spawn)
                .map {
                  case Result.Success(p)   => p
                  case Result.Failure(err) => Abort.fail(err)
                  case Result.Panic(cause) => Abort.panic(cause)
                }
              _ <- Scope.ensure(
                Abort
                  .run[JsonlFsError](
                    fs.writeAtomic(sleeper2StopPath, utf8("stop"), SyncPolicy.NoSync)
                  )
                  .unit
              )
              _ <- awaitFileExists(Path(nodePidPath2.value), 5_000)
              pidBytes2 <- Abort.run[JsonlFsError](
                fs.readRange(nodePidPath2, ByteOffset.zero, Maybe.empty)
              )
              livePid2 = pidBytes2 match
                case Result.Success(b) => new String(b.toArray, StandardCharsets.UTF_8).trim
                case _                 => livePid
              liveSharedClaimPath2 <- unwrap(root.join(s"store.lock.shared.posix-$livePid2-1"))
              liveSharedClaimBody2 = s"${PlatformLock.localHostname}\n$livePid2\nposix-$livePid2-1"
              _ <- Abort.run[JsonlFsError](
                fs.writeAtomic(liveSharedClaimPath2, utf8(liveSharedClaimBody2), SyncPolicy.NoSync)
              )
              exclBlockedBySharedReader <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t40, stale1s)(901)
              )
              sharedAllowedWithSharedReader <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Shared, t100, stale1s)(902)
              )
              _ <- Abort
                .run[FileSystemException](FileSystem.host.remove(Path(liveSharedClaimPath2.value)))
                .unit
              _ <- Abort
                .run[JsonlFsError](
                  fs.writeAtomic(sleeper2StopPath, utf8("stop"), SyncPolicy.NoSync)
                )
                .unit
              _ <- Abort.run[CommandException](sleeper2.waitFor).unit
              // Dead same-host POSIX shared claim (`store.lock.shared.posix-<deadPid>-1`) is ignored/reclaimed!
              deadSharedClaimPath <- unwrap(root.join(s"store.lock.shared.posix-$deadPid-1"))
              deadSharedClaimBody = s"${PlatformLock.localHostname}\n$deadPid\nposix-$deadPid-1"
              _ <- Abort.run[JsonlFsError](
                fs.writeAtomic(deadSharedClaimPath, utf8(deadSharedClaimBody), SyncPolicy.NoSync)
              )
              exclReclaimsDeadShared <- Abort.run[JsonlFsError](
                fs.withLock(lockPath, LockMode.Exclusive, t500, StaleLockTtl.default)(903)
              )
              _ <- Abort
                .run[FileSystemException](FileSystem.host.remove(Path(deadSharedClaimPath.value)))
                .unit

              // 6. Deleted claim file during body execution preserves body result (ownership loss never masks body).
              deletedDuringBody <- Abort.run[JsonlFsError](
                fs.withLock(
                  lockPath,
                  LockMode.Exclusive,
                  LockTimeout.default,
                  StaleLockTtl.default
                ) {
                  Abort
                    .run[FileSystemException](FileSystem.host.remove(Path(exclClaimPath.value)))
                    .map(_ => 88)
                }
              )
            yield (
              sharedReady,
              sharedConcurrent,
              deadClaimRecovered,
              foreignBlocked,
              pidReady,
              liveNodeBlocked,
              deletedDuringBody,
              sharedClaimDuringHold,
              sharedClaimsAfterRelease,
              exclBlockedBySharedReader,
              sharedAllowedWithSharedReader,
              exclReclaimsDeadShared
            )
          }
        yield
          assert(res._1)
          assert(res._2 == Result.Success(55))
          assert(res._3 == Result.Success(777))
          assert(res._4 match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(res._5)
          assert(res._6 match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(res._7 == Result.Success(88))
          assert(res._8 match
            case Result.Success(claims) => claims.nonEmpty
            case _                      => false)
          assert(res._9 == Result.Success(Chunk.empty))
          assert(res._10 match
            case Result.Failure(JsonlFsError.LockTimeoutExceeded(_, _)) => true
            case _                                                      => false)
          assert(res._11 == Result.Success(902))
          assert(res._12 == Result.Success(903))
      }
    }
  }
end OsFileSystemTest
