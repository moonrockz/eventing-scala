package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.*
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

/** Acceptance suite porting all 7 Gherkin scenarios from
  * `tests/jsonl-acceptance/features/jsonl_durability_and_recovery.feature` across JVM, Scala.js
  * (Node.js), and Scala Native.
  */
class JsonlDurabilityAndRecoveryAcceptance extends Test[Async]:
  private def utf8(s: String): Chunk[Byte] =
    Chunk.from(s.getBytes(StandardCharsets.UTF_8))

  private def sid(raw: String): StreamId = StreamId.parse(raw).toOption.get
  private def eid(raw: String): EventId = EventId.parse(raw).toOption.get
  private def et(raw: String): EventType = EventType.parse(raw).toOption.get
  private def proj(raw: String): ProjectionName = ProjectionName.parse(raw).toOption.get
  private def sv(v: Long): StreamVersion = StreamVersion.parse(v).toOption.get
  private def gp(p: Long): GlobalPosition = GlobalPosition.parse(p).toOption.get
  private def ts(t: Long): Timestamp = Timestamp.parse(t).toOption.get

  private def withTempRoot[A](
      prefix: String
  )(body: JsonlRootDir => A < (Async & Abort[Throwable])): A < (Async & Abort[Throwable]) =
    Scope.run {
      Abort
        .run[FileSystemException](FileSystem.host.tempDir(prefix))
        .map {
          case Result.Success(handle) =>
            val rd = JsonlRootDir.parse(OsFileSystem.pathString(handle.path)).toOption.get
            Scope
              .ensure(
                Async.uninterruptible(
                  Abort.run[FileSystemException](FileSystem.host.removeAll(handle.path)).unit
                )
              )
              .map(_ => body(rd))
          case Result.Failure(err) => Abort.fail(err)
          case Result.Panic(cause) => Abort.panic(cause)
        }
    }

  private def openOsOrFail(
      cfg: JsonlConfig
  ): JsonlStore[OsFileSystem] < (Async & Abort[Throwable]) =
    Abort.run[JsonlOpenError](JsonlStore.openOs(cfg)).map {
      case Result.Success(s)   => s
      case Result.Failure(err) => Abort.fail(new RuntimeException(s"unexpected open error: $err"))
      case Result.Panic(cause) => Abort.panic(cause)
    }

  "Feature: JSONL EventStore durability, layouts, manifest guards, recovery, and cross-handle sync" - {
    "Scenario: SingleLog store persists events, checkpoints, and snapshots across reopen" in {
      withTempRoot("jsonl-acc-s1-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog)
          store <- openOsOrFail(cfg)
          meta = EventMetadata.empty
            .withCorrelationId(Maybe.Present(CorrelationId.parse("corr-acc").toOption.get))
            .withCustom("note", "line1\nline2\u0000é🌙")
          jsonEvt = ProposedEvent(
            eid("e-json"),
            et("acc.json.v1"),
            payload = Payload.Json(
              Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(42L)))
            ),
            metadata = meta
          )
          binEvt = ProposedEvent(
            eid("e-bin"),
            et("acc.bin.v1"),
            payload = Payload.Binary(
              Chunk(0x00.toByte, 0xde.toByte, 0xad.toByte, 0xff.toByte),
              ContentType.parse("application/octet-stream").toOption.get
            )
          )
          _ <- Abort.run[EventStoreError](
            store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(jsonEvt, binEvt))
          )
          _ <- Abort.run[EventStoreError](store.checkpointStore.save(proj("p1"), gp(2)))
          snap = Snapshot(
            streamId = sid("s1"),
            streamVersion = sv(2),
            schemaVersion = SchemaVersion.first,
            payload = binEvt.payload,
            recordedAt = ts(1_700_000_000_005L)
          )
          _ <- Abort.run[EventStoreError](store.snapshotStore.save(snap))
          _ <- Abort.run[EventStoreError](store.close)
          reopened <- openOsOrFail(cfg)
          reloadedEvents <- Abort.run[EventStoreError](
            reopened.eventStore.readAll(ReadAllOptions.default)
          )
          reloadedCp <- Abort.run[EventStoreError](reopened.checkpointStore.load(proj("p1")))
          reloadedSnap <- Abort.run[EventStoreError](reopened.snapshotStore.load(sid("s1")))
          _ <- Abort.run[EventStoreError](reopened.close)
        yield
          assert(
            reloadedEvents.map(_.map(_.eventId)) ==
              Result.Success(Chunk(eid("e-json"), eid("e-bin")))
          )
          assert(reloadedEvents.map(_(0).metadata) == Result.Success(meta))
          assert(reloadedEvents.map(_(1).data) == Result.Success(binEvt.payload))
          assert(reloadedCp == Result.Success(Maybe.Present(gp(2))))
          assert(reloadedSnap == Result.Success(Maybe.Present(snap)))
      }
    }

    "Scenario: PerStream store isolates unsafe and case-distinct stream IDs across reopen" in {
      withTempRoot("jsonl-acc-s2-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.PerStream)
          store <- openOsOrFail(cfg)
          ids = Chunk("session/Agent:42", "CON", "Session-A", "session-a")
          _ <- Kyo.foreach(ids.zipWithIndex) { case (raw, idx) =>
            Abort
              .run[EventStoreError](
                store.eventStore.append(
                  sid(raw),
                  ExpectedVersion.NoStream,
                  Chunk(
                    ProposedEvent(
                      eid(s"e-$idx"),
                      et("acc.per.v1"),
                      payload = Payload.Json(Structure.Value.Str(raw))
                    )
                  )
                )
              )
              .unit
          }
          streamsDir = FsPath.fromRootDir(rootDir).join("streams").toOption.get
          streamFiles <- Abort.run[JsonlFsError](store.fs.listFiles(streamsDir))
          _ <- Abort.run[EventStoreError](store.close)
          reopened <- openOsOrFail(cfg)
          all <- Abort.run[EventStoreError](reopened.eventStore.readAll(ReadAllOptions.default))
          _ <- Abort.run[EventStoreError](reopened.close)
        yield
          assert(streamFiles.map(_.size) == Result.Success(4))
          assert(
            all.map(_.map(_.streamId.value)) ==
              Result.Success(Chunk("session/Agent:42", "CON", "Session-A", "session-a"))
          )
      }
    }

    "Scenario: Manifest guards reject layout mismatches and future format versions" in {
      withTempRoot("jsonl-acc-s3-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          perCfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.PerStream)
          singleCfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog)
          store <- openOsOrFail(perCfg)
          _ <- Abort.run[EventStoreError](store.close)
          mismatch <- Abort.run[JsonlOpenError](JsonlStore.openOs(singleCfg))
          fs <- OsFileSystem.init
          manifestPath = FsPath.fromRootDir(rootDir).join("manifest.json").toOption.get
          _ <- Abort.run[JsonlFsError](
            fs.writeAtomic(
              manifestPath,
              utf8("""{"format_version":99,"layout":"per_stream"}"""),
              SyncPolicy.Data
            )
          )
          futureVer <- Abort.run[JsonlOpenError](JsonlStore.openOs(perCfg))
        yield
          assert(
            mismatch == Result.Failure(
              JsonlOpenError.LayoutMismatch(JsonlLayout.SingleLog, JsonlLayout.PerStream)
            )
          )
          assert(futureVer == Result.Failure(JsonlOpenError.UnsupportedFormatVersion(99, 1)))
      }
    }

    "Scenario: Torn trailing lines and incomplete batches are repaired under RepairTornTail and rejected under Strict" in {
      withTempRoot("jsonl-acc-s4-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog)
          store <- openOsOrFail(cfg)
          _ <- Abort.run[EventStoreError](
            store.eventStore.append(
              sid("s1"),
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  eid("e1"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(1L))
                ),
                ProposedEvent(
                  eid("e2"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(2L))
                )
              )
            )
          )
          _ <- Abort.run[EventStoreError](store.close)
          fs <- OsFileSystem.init
          logPath = FsPath.fromRootDir(rootDir).join("events.jsonl").toOption.get
          // Append an incomplete batch line (index 0 of 2) plus truncated bytes.
          partialEvt = StoredEvent(
            eventId = eid("e-partial"),
            streamId = sid("s1"),
            streamVersion = sv(3),
            globalPosition = gp(3),
            eventType = et("t1"),
            recordedAt = ts(1_700_000_000_003L),
            data = Payload.Json(Structure.Value.Integer(3L))
          )
          partialLine = JsonlCodec
            .encodeEventLine(partialEvt, Maybe.Present(BatchPosition.parse(0, 2).toOption.get))
            .toOption
            .get
          _ <- Abort.run[JsonlFsError](
            fs.appendBytes(logPath, utf8(s"""$partialLine\n{"v":1,"cut"""), SyncPolicy.Data)
          )
          tornBeforeStrict <- Abort.run[JsonlFsError](
            fs.readRange(logPath, ByteOffset.zero, Maybe.empty)
          )
          strictOpen <- Abort.run[JsonlOpenError](
            JsonlStore.openOs(cfg.withRecoveryPolicy(RecoveryPolicy.Strict))
          )
          tornAfterStrict <- Abort.run[JsonlFsError](
            fs.readRange(logPath, ByteOffset.zero, Maybe.empty)
          )
          repaired <- openOsOrFail(cfg.withRecoveryPolicy(RecoveryPolicy.RepairTornTail))
          _ <- Abort.run[EventStoreError](
            repaired.eventStore.append(
              sid("s1"),
              ExpectedVersion.Exact(sv(2)),
              Chunk(
                ProposedEvent(
                  eid("e3"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(3L))
                )
              )
            )
          )
          events <- Abort.run[EventStoreError](
            repaired.eventStore.readStream(sid("s1"), ReadStreamOptions.default)
          )
          _ <- Abort.run[EventStoreError](repaired.close)
        yield
          assert(strictOpen match
            case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
            case _                                               => false)
          assert(tornBeforeStrict == tornAfterStrict)
          assert(
            events.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"), eid("e2"), eid("e3")))
          )
      }
    }

    "Scenario: Mid-file corruption always fails without discarding committed history" in {
      withTempRoot("jsonl-acc-s5-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.SingleLog)
          store <- openOsOrFail(cfg)
          _ <- Abort.run[EventStoreError](
            store.eventStore.append(
              sid("s1"),
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  eid("e1"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(1L))
                )
              )
            )
          )
          _ <- Abort.run[EventStoreError](store.close)
          fs <- OsFileSystem.init
          logPath = FsPath.fromRootDir(rootDir).join("events.jsonl").toOption.get
          evt2 = StoredEvent(
            eventId = eid("e2"),
            streamId = sid("s1"),
            streamVersion = sv(2),
            globalPosition = gp(2),
            eventType = et("t1"),
            recordedAt = ts(1_700_000_000_002L),
            data = Payload.Json(Structure.Value.Integer(2L))
          )
          line2 = JsonlCodec.encodeEventBatch(Chunk(evt2)).toOption.get
          _ <- Abort.run[JsonlFsError](
            fs.appendBytes(logPath, utf8("{corrupt-mid}\n") ++ line2, SyncPolicy.Data)
          )
          before <- Abort.run[JsonlFsError](fs.readRange(logPath, ByteOffset.zero, Maybe.empty))
          openRes <- Abort.run[JsonlOpenError](
            JsonlStore.openOs(cfg.withRecoveryPolicy(RecoveryPolicy.RepairTornTail))
          )
          after <- Abort.run[JsonlFsError](fs.readRange(logPath, ByteOffset.zero, Maybe.empty))
        yield
          assert(openRes match
            case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
            case _                                               => false)
          assert(before == after)
      }
    }

    "Scenario: Concurrent open handles synchronize incremental appends and enforce optimistic concurrency" in {
      withTempRoot("jsonl-acc-s6-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          cfg = JsonlConfig.directory(rootDir, clock.clock, JsonlLayout.PerStream)
          handleA <- openOsOrFail(cfg)
          handleB <- openOsOrFail(cfg)
          _ <- Abort.run[EventStoreError](
            handleA.eventStore.append(
              sid("session-1"),
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  eid("e1"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(1L))
                )
              )
            )
          )
          _ <- Abort.run[EventStoreError](
            handleB.eventStore.append(
              sid("session-1"),
              ExpectedVersion.Exact(sv(1)),
              Chunk(
                ProposedEvent(
                  eid("e2"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(2L))
                ),
                ProposedEvent(
                  eid("e3"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(3L))
                )
              )
            )
          )
          seenByA <- Abort.run[EventStoreError](
            handleA.eventStore.readStream(sid("session-1"), ReadStreamOptions.default)
          )
          staleConflict <- Abort.run[EventStoreError](
            handleA.eventStore.append(
              sid("session-1"),
              ExpectedVersion.Exact(sv(1)),
              Chunk(
                ProposedEvent(
                  eid("e-stale"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(9L))
                )
              )
            )
          )
          _ <- Abort.run[EventStoreError](handleA.close)
          _ <- Abort.run[EventStoreError](handleB.close)
        yield
          assert(
            seenByA.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"), eid("e2"), eid("e3")))
          )
          assert(staleConflict match
            case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, Maybe.Present(v))) =>
              v == sv(3)
            case _ => false)
      }
    }

    "Scenario: Contended exclusive lock fails within LockTimeout" in {
      withTempRoot("jsonl-acc-s7-") { rootDir =>
        for
          clock <- FakeClock.init(ts(1_700_000_000_000L))
          t50 = LockTimeout.parse(50).toOption.get
          cfg = JsonlConfig
            .directory(rootDir, clock.clock, JsonlLayout.SingleLog)
            .withLockTimeout(t50)
          store <- openOsOrFail(cfg)
          extFs <- OsFileSystem.init
          lockPath = FsPath.fromRootDir(rootDir).join("store.lock").toOption.get
          entered <- Latch.init(1)
          release <- Latch.init(1)
          extHolder <- Fiber.initUnscoped {
            Abort.run[JsonlFsError](
              extFs
                .withLock(lockPath, LockMode.Exclusive, LockTimeout.default, StaleLockTtl.default) {
                  entered.release.map(_ => release.await)
                }
            )
          }
          _ <- entered.await
          openTimedOut <- Abort.run[JsonlOpenError](JsonlStore.openOs(cfg))
          appendTimedOut <- Abort.run[EventStoreError](
            store.eventStore.append(
              sid("s1"),
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  eid("e1"),
                  et("t1"),
                  payload = Payload.Json(Structure.Value.Integer(1L))
                )
              )
            )
          )
          _ <- release.release
          _ <- extHolder.get
          _ <- Abort.run[EventStoreError](store.close)
        yield
          assert(openTimedOut match
            case Result.Failure(JsonlOpenError.LockTimeoutExceeded(_, timeout)) =>
              timeout == t50
            case _ => false)
          assert(appendTimedOut match
            case Result.Failure(EventStoreError.StorageError(msg)) =>
              msg.contains("lock timeout")
            case _ => false)
      }
    }
  }
end JsonlDurabilityAndRecoveryAcceptance
