package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.*
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

class JsonlStoreTest extends Test[Async]:
  private def utf8(s: String): Chunk[Byte] =
    Chunk.from(s.getBytes(StandardCharsets.UTF_8))

  private def sid(raw: String): StreamId = StreamId.parse(raw).toOption.get
  private def st(raw: String): StreamType = StreamType.parse(raw).toOption.get
  private def eid(raw: String): EventId = EventId.parse(raw).toOption.get
  private def et(raw: String): EventType = EventType.parse(raw).toOption.get
  private def proj(raw: String): ProjectionName = ProjectionName.parse(raw).toOption.get
  private def sv(v: Long): StreamVersion = StreamVersion.parse(v).toOption.get
  private def gp(p: Long): GlobalPosition = GlobalPosition.parse(p).toOption.get
  private def ts(t: Long): Timestamp = Timestamp.parse(t).toOption.get
  private def root(raw: String): JsonlRootDir = JsonlRootDir.parse(raw).toOption.get

  private def proposed(id: String, n: Long): ProposedEvent =
    ProposedEvent(
      eventId = eid(id),
      eventType = et("test.event.v1"),
      payload = Payload.Json(Structure.Value.Record(Chunk("n" -> Structure.Value.Integer(n))))
    )

  private def makeStored(
      stream: String,
      ver: Long,
      pos: Long,
      id: String,
      n: Long = 1L
  ): StoredEvent[Payload] =
    StoredEvent(
      eventId = eid(id),
      streamId = sid(stream),
      streamType = Maybe.empty,
      streamVersion = sv(ver),
      globalPosition = gp(pos),
      eventType = et("test.event.v1"),
      schemaVersion = SchemaVersion.first,
      recordedAt = ts(1_700_000_000_000L + pos),
      metadata = EventMetadata.empty,
      data = Payload.Json(Structure.Value.Record(Chunk("n" -> Structure.Value.Integer(n))))
    )

  private def countingClock(
      initial: Timestamp
  ): (EventClock, AtomicInt) < Sync =
    AtomicInt.init(0).map { calls =>
      val clk = new EventClock:
        override def now: Timestamp < Sync = calls.incrementAndGet.map(_ => initial)
      (clk, calls)
    }

  private def openOrFail[FS <: JsonlFileSystem](
      fs: FS,
      cfg: JsonlConfig
  ): JsonlStore[FS] < (Async & Abort[Throwable]) =
    Abort.run[JsonlOpenError](JsonlStore.open(fs, cfg)).map {
      case Result.Success(s)   => s
      case Result.Failure(err) => Abort.fail(new RuntimeException(s"unexpected open error: $err"))
      case Result.Panic(cause) => Abort.panic(cause)
    }

  "JsonlStore manifest and layouts" - {
    "initializes manifest, rejects layout mismatch, future versions (known & unknown layouts), and corrupt manifest" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/manifest")
        cfgPer = JsonlConfig.directory(dir, clock.clock, JsonlLayout.PerStream)
        cfgSingle = JsonlConfig.directory(dir, clock.clock, JsonlLayout.SingleLog)
        store <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfgPer))
        _ <- (store match
          case Result.Success(s) => Abort.run[EventStoreError](s.close).unit
          case _                 => ((): Unit < Async)
        )
        mismatch <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfgSingle))
        // Future version with known layout token.
        manifestPath = FsPath.fromRootDir(dir).join("manifest.json").toOption.get
        v2Known = utf8("""{"format_version":2,"layout":"per_stream"}""")
        _ <- fs.injectRawFile(manifestPath, v2Known)
        resV2Known <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfgPer))
        bytesAfterV2Known <- fs.rawFile(manifestPath)
        // Future version with unknown layout token MUST still return UnsupportedFormatVersion (P2-4).
        v2Unknown = utf8("""{"format_version":2,"layout":"sharded_v2"}""")
        _ <- fs.injectRawFile(manifestPath, v2Unknown)
        resV2Unknown <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfgPer))
        bytesAfterV2Unknown <- fs.rawFile(manifestPath)
        // Corrupt manifest JSON.
        _ <- fs.injectRawFile(manifestPath, utf8("{not-json"))
        resCorrupt <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfgPer))
      yield
        assert(store.isSuccess)
        assert(
          mismatch == Result.Failure(
            JsonlOpenError.LayoutMismatch(JsonlLayout.SingleLog, JsonlLayout.PerStream)
          )
        )
        assert(resV2Known == Result.Failure(JsonlOpenError.UnsupportedFormatVersion(2, 1)))
        assert(bytesAfterV2Known == Maybe.Present(v2Known))
        assert(resV2Unknown == Result.Failure(JsonlOpenError.UnsupportedFormatVersion(2, 1)))
        assert(bytesAfterV2Unknown == Maybe.Present(v2Unknown))
        assert(resCorrupt match
          case Result.Failure(JsonlOpenError.CorruptManifest(_)) => true
          case _                                                 => false)
    }

    "isolates PerStream files with no global index file and serves warm lazy reads in exact range calls" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/per-stream")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.PerStream)
        store <- openOrFail(fs, cfg)
        es = store.eventStore
        _ <- Abort.run[EventStoreError](
          es.append(
            sid("s1"),
            ExpectedVersion.NoStream,
            Chunk(proposed("e1", 10), proposed("e2", 20)),
            Maybe.Present(st("acct"))
          )
        )
        _ <- Abort.run[EventStoreError](
          es.append(
            sid("s2"),
            ExpectedVersion.NoStream,
            Chunk(proposed("e3", 30)),
            Maybe.Present(st("acct"))
          )
        )
        _ <- Abort.run[EventStoreError](
          es.append(
            sid("s1"),
            ExpectedVersion.Exact(sv(2)),
            Chunk(proposed("e4", 40)),
            Maybe.Present(st("acct"))
          )
        )
        paths <- fs.allFilePaths
        // Warm lazy readStream(batchSize = 1) performs exactly 1 readRange call.
        readsBefore <- fs.readRangeCalls
        page <- Abort.run[EventStoreError](
          es.readStream(
            sid("s1"),
            ReadStreamOptions.default.withBatchSize(Maybe.Present(BatchSize.parse(1).toOption.get))
          )
        )
        readsAfter <- fs.readRangeCalls
        _ <- Abort.run[EventStoreError](store.close)
        // Cold reopen reconstructs ascending global order across both streams.
        reopened <- openOrFail(fs, cfg)
        all <- Abort.run[EventStoreError](reopened.eventStore.readAll(ReadAllOptions.default))
        _ <- Abort.run[EventStoreError](reopened.close)
      yield
        val stem1 = SafeFileStem.forStream(sid("s1")).toOption.get.value
        val stem2 = SafeFileStem.forStream(sid("s2")).toOption.get.value
        assert(
          paths == Chunk(
            "/store/per-stream/manifest.json",
            s"/store/per-stream/streams/$stem1.jsonl",
            s"/store/per-stream/streams/$stem2.jsonl"
          )
        )
        assert(page.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"))))
        assert(readsAfter - readsBefore == 1)
        assert(
          all.map(_.map(_.eventId)) == Result.Success(
            Chunk(eid("e1"), eid("e2"), eid("e3"), eid("e4"))
          )
        )
    }

    "rejects non-ascending SingleLog global positions and misfiled PerStream records before repair or publication" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        // 1. SingleLog with global positions [2, 1] across distinct streams MUST fail on open (P1-5).
        singleDir = root("/store/bad-single")
        singlePath = FsPath.fromRootDir(singleDir).join("events.jsonl").toOption.get
        manifestSingle = FsPath.fromRootDir(singleDir).join("manifest.json").toOption.get
        _ <- fs.injectRawFile(
          manifestSingle,
          utf8("""{"format_version":1,"layout":"single_log"}""")
        )
        lineGp2 = JsonlCodec.encodeEventBatch(Chunk(makeStored("s1", 1, 2, "e-gp2"))).toOption.get
        lineGp1 = JsonlCodec.encodeEventBatch(Chunk(makeStored("s2", 1, 1, "e-gp1"))).toOption.get
        _ <- fs.injectRawFile(singlePath, lineGp2 ++ lineGp1)
        badSingleOpen <- Abort.run[JsonlOpenError](
          JsonlStore.open(fs, JsonlConfig.directory(singleDir, clock.clock, JsonlLayout.SingleLog))
        )
        // 2. PerStream with stream s1's event placed under s2's filename MUST fail on open (P1-5).
        perDir = root("/store/bad-per")
        manifestPer = FsPath.fromRootDir(perDir).join("manifest.json").toOption.get
        stem2 = SafeFileStem.forStream(sid("s2")).toOption.get.value
        wrongFile = FsPath
          .fromRootDir(perDir)
          .join("streams")
          .toOption
          .get
          .join(s"$stem2.jsonl")
          .toOption
          .get
        _ <- fs.injectRawFile(manifestPer, utf8("""{"format_version":1,"layout":"per_stream"}"""))
        _ <- fs.injectRawFile(
          wrongFile,
          JsonlCodec.encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e-misfiled"))).toOption.get
        )
        badPerOpen <- Abort.run[JsonlOpenError](
          JsonlStore.open(fs, JsonlConfig.directory(perDir, clock.clock, JsonlLayout.PerStream))
        )
      yield
        assert(badSingleOpen match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
        assert(badPerOpen match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
    }
  }

  "JsonlStore sync, recovery, and validation invariants" - {
    "validates full candidate index BEFORE calling repairPrefix and preserves index when second repair fails" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/validate-before-repair")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.PerStream)
        streamsDir = FsPath.fromRootDir(dir).join("streams").toOption.get
        stemA = SafeFileStem.forStream(sid("sa")).toOption.get.value
        stemB = SafeFileStem.forStream(sid("sb")).toOption.get.value
        fileA = streamsDir.join(s"$stemA.jsonl").toOption.get
        fileB = streamsDir.join(s"$stemB.jsonl").toOption.get
        _ <- fs.injectRawFile(
          FsPath.fromRootDir(dir).join("manifest.json").toOption.get,
          utf8("""{"format_version":1,"layout":"per_stream"}""")
        )
        validA = JsonlCodec.encodeEventBatch(Chunk(makeStored("sa", 1, 1, "dup-id"))).toOption.get
        tornA = validA ++ utf8("""{"v":1,"torn""")
        dupB = JsonlCodec.encodeEventBatch(Chunk(makeStored("sb", 1, 2, "dup-id"))).toOption.get
        _ <- fs.injectRawFile(fileA, tornA)
        _ <- fs.injectRawFile(fileB, dupB)
        openErr <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfg))
        repairsAfterConflict <- fs.repairCalls
        rawAAfterConflict <- fs.rawFile(fileA)

        // Now fix fileB to have a distinct ID AND a torn tail, and fail the 2nd repair call.
        validB = JsonlCodec.encodeEventBatch(Chunk(makeStored("sb", 1, 2, "unique-b"))).toOption.get
        tornB = validB ++ utf8("""{"v":1,"tornB""")
        _ <- fs.injectRawFile(fileB, tornB)
        _ <- fs.setFailRepairOnCall(Maybe.Present(2))
        openErr2 <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfg))
        // Clear fault and reopen cleanly: both files recover cleanly.
        _ <- fs.setFailRepairOnCall(Maybe.empty)
        recovered <- openOrFail(fs, cfg)
        all <- Abort.run[EventStoreError](recovered.eventStore.readAll(ReadAllOptions.default))
        // Now inject torn tails on BOTH files on the ALREADY-OPEN store and fail the 2nd repair:
        // published indexRef must stay unchanged until repairs succeed, then recover cleanly once fault clears.
        _ <- fs.injectRawAppend(fileA, utf8("""{"v":1,"tornA2"""))
        _ <- fs.injectRawAppend(fileB, utf8("""{"v":1,"tornB2"""))
        repairsBeforeOpenFail <- fs.repairCalls
        _ <- fs.setFailRepairOnCall(Maybe.Present(repairsBeforeOpenFail + 2))
        openSyncFail <- Abort.run[EventStoreError](
          recovered.eventStore.readAll(ReadAllOptions.default)
        )
        _ <- fs.setFailRepairOnCall(Maybe.empty)
        afterOpenRecover <- Abort.run[EventStoreError](
          recovered.eventStore.readAll(ReadAllOptions.default)
        )
        _ <- Abort.run[EventStoreError](recovered.close)
      yield
        assert(openErr match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
        assert(repairsAfterConflict == 0)
        assert(rawAAfterConflict == Maybe.Present(tornA))
        assert(openErr2.isFailure)
        assert(all.map(_.map(_.eventId)) == Result.Success(Chunk(eid("dup-id"), eid("unique-b"))))
        assert(openSyncFail.isFailure)
        assert(
          afterOpenRecover.map(_.map(_.eventId)) ==
            Result.Success(Chunk(eid("dup-id"), eid("unique-b")))
        )
    }

    "preserves complete LF-terminated v:2 EOF records under both RepairTornTail and Strict policies" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/eof-v2")
        manifestPath = FsPath.fromRootDir(dir).join("manifest.json").toOption.get
        logPath = FsPath.fromRootDir(dir).join("events.jsonl").toOption.get
        _ <- fs.injectRawFile(manifestPath, utf8("""{"format_version":1,"layout":"single_log"}"""))
        validPrefix = JsonlCodec.encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e1"))).toOption.get
        v2Line = utf8(
          """{"v":2,"global_position":2,"stream_id":"s1","stream_version":2,"event_id":"e2","event_type":"t1","schema_version":1,"recorded_at":1700000000002,"payload":{"json":{"n":2}}}""" + "\n"
        )
        original = validPrefix ++ v2Line
        _ <- fs.injectRawFile(logPath, original)
        repairOpen <- Abort.run[JsonlOpenError](
          JsonlStore.open(
            fs,
            JsonlConfig
              .directory(dir, clock.clock, JsonlLayout.SingleLog)
              .withRecoveryPolicy(RecoveryPolicy.RepairTornTail)
          )
        )
        strictOpen <- Abort.run[JsonlOpenError](
          JsonlStore.open(
            fs,
            JsonlConfig
              .directory(dir, clock.clock, JsonlLayout.SingleLog)
              .withRecoveryPolicy(RecoveryPolicy.Strict)
          )
        )
        repairs <- fs.repairCalls
        afterBytes <- fs.rawFile(logPath)
      yield
        assert(repairOpen match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
        assert(strictOpen match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
        assert(repairs == 0)
        assert(afterBytes == Maybe.Present(original))
    }

    "detects external appends, shrink, disappearance, equal-size/larger replacement, and in-place record mismatch" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/sync-replace")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.SingleLog)
        handleA <- openOrFail(fs, cfg)
        handleB <- openOrFail(fs, cfg)
        _ <- Abort.run[EventStoreError](
          handleB.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e1", 1)))
        )
        // Handle A sees handle B's append and enforces OCC.
        verA <- Abort.run[EventStoreError](handleA.eventStore.streamVersion(sid("s1")))
        staleConflict <- Abort.run[EventStoreError](
          handleA.eventStore
            .append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e-stale", 9)))
        )
        // Equal-size atomic replacement (bumps generation) triggers full rebuild on handle A.
        logPath = FsPath.fromRootDir(dir).join("events.jsonl").toOption.get
        origLine = JsonlCodec.encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e1", 1))).toOption.get
        replSameSize = JsonlCodec
          .encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e9", 9)))
          .toOption
          .get
        _ <- fs.injectRawFile(logPath, replSameSize)
        afterSameSize <- Abort.run[EventStoreError](
          handleA.eventStore.readAll(ReadAllOptions.default)
        )
        // Larger replacement with different prefix triggers full rebuild.
        replLarger = JsonlCodec
          .encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e7", 7), makeStored("s1", 2, 2, "e8", 8)))
          .toOption
          .get
        _ <- fs.injectRawFile(logPath, replLarger)
        afterLarger <- Abort.run[EventStoreError](
          handleA.eventStore.readAll(ReadAllOptions.default)
        )
        // Equal-size in-place overwrite keeping SAME generation is caught by decoded record identity check!
        evilSameId = JsonlCodec
          .encodeEventBatch(Chunk(makeStored("s1", 1, 1, "x7", 7), makeStored("s1", 2, 2, "x8", 8)))
          .toOption
          .get
        _ <- fs.injectRawFileKeepingIdentity(logPath, evilSameId)
        tamperRead <- Abort.run[EventStoreError](handleA.eventStore.readAll(ReadAllOptions.default))
        // File shrink (truncating to smaller valid prefix) triggers full rebuild.
        shrunkToOne = JsonlCodec
          .encodeEventBatch(Chunk(makeStored("s1", 1, 1, "e7", 7)))
          .toOption
          .get
        _ <- fs.injectRawFile(logPath, shrunkToOne)
        afterShrink <- Abort.run[EventStoreError](
          handleA.eventStore.readAll(ReadAllOptions.default)
        )
        // Disappearance triggers full rebuild to empty.
        _ <- fs.removeRawFile(logPath)
        afterDelete <- Abort.run[EventStoreError](
          handleA.eventStore.readAll(ReadAllOptions.default)
        )
        _ <- Abort.run[EventStoreError](handleA.close)
        _ <- Abort.run[EventStoreError](handleB.close)
      yield
        assert(origLine.size == replSameSize.size)
        assert(verA == Result.Success(Maybe.Present(sv(1))))
        assert(staleConflict match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, Maybe.Present(v))) =>
            v == sv(1)
          case _ => false)
        assert(afterSameSize.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e9"))))
        assert(afterLarger.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e7"), eid("e8"))))
        assert(tamperRead match
          case Result.Failure(EventStoreError.StorageError(msg)) =>
            msg.contains("identity mismatch")
          case _ => false)
        assert(afterShrink.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e7"))))
        assert(afterDelete == Result.Success(Chunk.empty))
    }

    "upgrades Shared -> Exclusive for torn-tail repair on read, rejects torn tail under Strict, and makes zero clock reads on conflict/retry/empty/overflow" in {
      for
        fs <- InMemoryFileSystem.init
        clockAndCount <- countingClock(ts(1_700_000_000_000L))
        (clk, clockCalls) = clockAndCount
        dir = root("/store/upgrade-and-clock")
        cfg = JsonlConfig.directory(dir, clk, JsonlLayout.SingleLog)
        store <- openOrFail(fs, cfg)
        _ <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e1", 1)))
        )
        callsAfterInitial <- clockCalls.get
        logPath = FsPath.fromRootDir(dir).join("events.jsonl").toOption.get
        // Inject torn tail: Strict open rejects with CorruptLog and zero repairs.
        tornBytes = utf8("""{"v":1,"cut""")
        _ <- fs.injectRawAppend(logPath, tornBytes)
        repairsBeforeStrict <- fs.repairCalls
        strictTornOpen <- Abort.run[JsonlOpenError](
          JsonlStore.open(fs, cfg.withRecoveryPolicy(RecoveryPolicy.Strict))
        )
        repairsAfterStrict <- fs.repairCalls
        // Open RepairTornTail handle upgrades Shared -> Exclusive and repairs on readStream.
        readAfterTorn <- Abort.run[EventStoreError](
          store.eventStore.readStream(sid("s1"), ReadStreamOptions.default)
        )
        repairsAfterRead <- fs.repairCalls
        // Inject another torn tail and issue stale conflict, idempotent retry, empty append, and lone-surrogate metadata:
        // counting clock proves ZERO clock reads on all four paths!
        _ <- fs.injectRawAppend(logPath, utf8("""{"v":1,"cut2"""))
        staleRes <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e-new", 2)))
        )
        retryRes <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e1", 1)))
        )
        emptyRes <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.Exact(sv(1)), Chunk.empty)
        )
        badMetaRes <- Abort.run[EventStoreError](
          store.eventStore.append(
            sid("s1"),
            ExpectedVersion.Exact(sv(1)),
            Chunk(
              proposed("e-bad-meta", 9).copy(
                metadata = EventMetadata.empty.withCustom("k", "bad\uD800val")
              )
            )
          )
        )
        callsAfterNonWrites <- clockCalls.get
        _ <- Abort.run[EventStoreError](store.close)
      yield
        assert(callsAfterInitial == 1)
        assert(strictTornOpen match
          case Result.Failure(JsonlOpenError.CorruptLog(_, _)) => true
          case _                                               => false)
        assert(repairsAfterStrict == repairsBeforeStrict)
        assert(readAfterTorn.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"))))
        assert(repairsAfterRead == 1)
        assert(staleRes.isFailure)
        assert(retryRes.map(_.recordedEvents.map(_.eventId)) == Result.Success(Chunk(eid("e1"))))
        assert(emptyRes.map(_.recordedEvents.isEmpty) == Result.Success(true))
        assert(badMetaRes match
          case Result.Failure(EventStoreError.CodecError(_)) => true
          case _                                             => false)
        assert(callsAfterNonWrites == callsAfterInitial)
    }

    "rejects non-persistable Payload.Json (Bytes) before write while allowing string 'AQI=' and handles append I/O faults" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/payload-and-faults")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.SingleLog)
        store <- openOrFail(fs, cfg)
        // Nested Structure.Value.Bytes rejected with CodecError BEFORE writing anything (P1-4).
        badEvt = ProposedEvent(
          eventId = eid("e-bad-bytes"),
          eventType = et("test.v1"),
          payload = Payload.Json(
            Structure.Value.Record(
              Chunk("b" -> Structure.Value.Bytes(Span.from(Array(1.toByte, 2.toByte))))
            )
          )
        )
        badAppend <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(badEvt))
        )
        badSnap <- Abort.run[EventStoreError](
          store.snapshotStore.save(
            Snapshot(
              streamId = sid("s1"),
              streamVersion = sv(1),
              schemaVersion = SchemaVersion.first,
              payload = badEvt.payload,
              recordedAt = ts(1L)
            )
          )
        )
        logPath = FsPath.fromRootDir(dir).join("events.jsonl").toOption.get
        snapStem = SafeFileStem.forStream(sid("s1")).toOption.get.value
        snapPath = FsPath
          .fromRootDir(dir)
          .join("snapshots")
          .toOption
          .get
          .join(s"$snapStem.json")
          .toOption
          .get
        rawLogAfterBad <- fs.rawFile(logPath)
        rawSnapAfterBad <- fs.rawFile(snapPath)
        // Legitimate string "AQI=" round-trips faithfully.
        goodStrEvt = ProposedEvent(
          eventId = eid("e-good-str"),
          eventType = et("test.v1"),
          payload = Payload.Json(Structure.Value.Record(Chunk("b" -> Structure.Value.Str("AQI="))))
        )
        goodAppend <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(goodStrEvt))
        )
        readBackGood <- Abort.run[EventStoreError](
          store.eventStore.readStream(sid("s1"), ReadStreamOptions.default)
        )
        // Pre-write append failure (writeBytesBeforeFailure = false) writes zero bytes.
        bytesBeforePreWriteFail <- fs.rawFile(logPath)
        _ <- fs.injectNextAppendFailure("pre-write I/O failure", writeBytesBeforeFailure = false)
        preWriteFail <- Abort.run[EventStoreError](
          store.eventStore
            .append(sid("s1"), ExpectedVersion.Exact(sv(1)), Chunk(proposed("e-pre", 1)))
        )
        bytesAfterPreWriteFail <- fs.rawFile(logPath)
        // Injected post-write flush failure leaves bytes on disk (indeterminate), does NOT publish index,
        // and subsequent positional idempotent retry resolves cleanly!
        _ <- fs.injectNextAppendFailure(
          "simulated post-write flush failure",
          writeBytesBeforeFailure = true
        )
        flushFail <- Abort.run[EventStoreError](
          store.eventStore.append(
            sid("s1"),
            ExpectedVersion.Exact(sv(1)),
            Chunk(proposed("e2", 2), proposed("e3", 3))
          )
        )
        retryAfterFlush <- Abort.run[EventStoreError](
          store.eventStore.append(
            sid("s1"),
            ExpectedVersion.Exact(sv(1)),
            Chunk(proposed("e2", 2), proposed("e3", 3))
          )
        )
        // Injected partial-write failure leaves torn tail that RepairTornTail cleans up on next op.
        _ <- fs.injectNextAppendFailure(
          "simulated partial write",
          writeBytesBeforeFailure = true,
          bytesToWrite = Maybe.Present(utf8("""{"v":1,"partial"""))
        )
        partialFail <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.Exact(sv(3)), Chunk(proposed("e4", 4)))
        )
        afterPartial <- Abort.run[EventStoreError](
          store.eventStore.readStream(sid("s1"), ReadStreamOptions.default)
        )
        // Byte-offset overflow during append writes zero bytes and leaves index untouched.
        _ <- fs.injectSyntheticLargeFile(
          logPath,
          ByteOffset.parse(Long.MaxValue - 10L).toOption.get
        )
        synthStat <- Abort
          .run[JsonlFsError](fs.fileStat(logPath))
          .map {
            case Result.Success(Maybe.Present(s)) => s
            case _ => FileStat(ByteOffset.parse(Long.MaxValue - 10L).toOption.get)
          }
        idxBeforeOverflow <- store.indexRef.get
        _ <- store.indexRef.set(idxBeforeOverflow.withWatermark(logPath, synthStat))
        overflowRes <- Abort.run[EventStoreError](
          store.eventStore.append(
            sid("s1"),
            ExpectedVersion.Exact(sv(3)),
            Chunk(proposed("e-ovf", 9))
          )
        )
        idxAfterOverflow <- store.indexRef.get
        _ <- Abort.run[EventStoreError](store.close)
      yield
        assert(badAppend match
          case Result.Failure(EventStoreError.CodecError(_)) => true
          case _                                             => false)
        assert(badSnap match
          case Result.Failure(EventStoreError.CodecError(_)) => true
          case _                                             => false)
        assert(rawLogAfterBad == Maybe.Absent)
        assert(rawSnapAfterBad == Maybe.Absent)
        assert(goodAppend.isSuccess)
        assert(readBackGood.map(_.map(_.data)) == Result.Success(Chunk(goodStrEvt.payload)))
        assert(preWriteFail.isFailure)
        assert(bytesBeforePreWriteFail == bytesAfterPreWriteFail)
        assert(flushFail match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(
          retryAfterFlush.map(_.recordedEvents.map(_.eventId)) ==
            Result.Success(Chunk(eid("e2"), eid("e3")))
        )
        assert(partialFail.isFailure)
        assert(
          afterPartial.map(_.map(_.eventId)) ==
            Result.Success(Chunk(eid("e-good-str"), eid("e2"), eid("e3")))
        )
        assert(overflowRes match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("overflow")
          case _                                                 => false)
        assert(idxAfterOverflow.streams == idxBeforeOverflow.streams)
    }

    "preserves body EventStoreError and Panic over lock-release failures and checks checkpoints/snapshots/close" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/lock-cp-close")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.PerStream)
        store <- openOrFail(fs, cfg)
        _ <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e1", 1)))
        )
        // Body failure (ConcurrencyConflict) + lock release failure -> ConcurrencyConflict wins (P2-1).
        _ <- fs.injectNextLockReleaseFailure("release failed")
        conflictWins <- Abort.run[EventStoreError](
          store.eventStore
            .append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e-other", 2)))
        )
        // Body panic + lock release failure -> exact body Panic cause wins (P2-1).
        sentinelPanic = new IllegalStateException("body-panic-sentinel")
        _ <- fs.injectNextLockReleaseFailure("release failed after panic")
        panicWins <- Abort.run[EventStoreError](
          store.withStoreLock(LockMode.Exclusive)(Abort.panic(sentinelPanic))
        )
        // Body success + lock release failure -> StorageError surfaced.
        _ <- fs.injectNextLockReleaseFailure("release failed on ok")
        releaseSurf <- Abort.run[EventStoreError](store.eventStore.streamVersion(sid("s1")))
        // Forced lock timeout maps to LockTimeoutExceeded on open and StorageError post-open.
        _ <- fs.setForceLockTimeout(true)
        openTimeout <- Abort.run[JsonlOpenError](JsonlStore.open(fs, cfg))
        opTimeout <- Abort.run[EventStoreError](store.eventStore.streamVersion(sid("s1")))
        _ <- fs.setForceLockTimeout(false)
        // Checkpoint and snapshot persistence + overwrite across reopen + key-mismatch / stem-collision refusal.
        _ <- Abort.run[EventStoreError](store.checkpointStore.save(proj("proj-a"), gp(5)))
        _ <- Abort.run[EventStoreError](store.checkpointStore.save(proj("proj-a"), gp(12)))
        cpLoaded <- Abort.run[EventStoreError](store.checkpointStore.load(proj("proj-a")))
        cpAbsent <- Abort.run[EventStoreError](store.checkpointStore.load(proj("unknown")))
        snapJson = Snapshot(
          streamId = sid("snap-s1"),
          streamVersion = sv(5),
          schemaVersion = SchemaVersion.first,
          payload = Payload.Json(Structure.Value.Record(Chunk("ok" -> Structure.Value.Bool(true)))),
          recordedAt = ts(1_700_000_000_001L)
        )
        snapBin = Snapshot(
          streamId = sid("snap-s1"),
          streamVersion = sv(9),
          schemaVersion = SchemaVersion.parse(2).toOption.get,
          payload = Payload.Binary(
            Chunk(1.toByte, 2.toByte, 3.toByte),
            ContentType.parse("application/octet-stream").toOption.get
          ),
          recordedAt = ts(1_700_000_000_002L)
        )
        _ <- Abort.run[EventStoreError](store.snapshotStore.save(snapJson))
        _ <- Abort.run[EventStoreError](store.snapshotStore.save(snapBin))
        reopenedSnapStore <- openOrFail(fs, cfg)
        snapLoaded <- Abort.run[EventStoreError](
          reopenedSnapStore.snapshotStore.load(sid("snap-s1"))
        )
        snapAbsent <- Abort.run[EventStoreError](
          reopenedSnapStore.snapshotStore.load(sid("no-snap"))
        )
        _ <- Abort.run[EventStoreError](reopenedSnapStore.close)
        // Tamper snapshot file with different stream_id -> key mismatch rejected on load AND save.
        snapStem = SafeFileStem.forStream(sid("snap-s1")).toOption.get.value
        snapPath = FsPath
          .fromRootDir(dir)
          .join("snapshots")
          .toOption
          .get
          .join(s"$snapStem.json")
          .toOption
          .get
        _ <- fs.injectRawFile(
          snapPath,
          utf8(
            """{"v":1,"stream_id":"other-stream","stream_version":1,"schema_version":1,"recorded_at":1,"payload":{"json":1}}"""
          )
        )
        snapMismatchLoad <- Abort.run[EventStoreError](store.snapshotStore.load(sid("snap-s1")))
        snapMismatchSave <- Abort.run[EventStoreError](store.snapshotStore.save(snapBin))
        // Tamper checkpoint file with different projection_name -> key mismatch rejected on load AND save.
        cpStem = SafeFileStem.forProjection(proj("proj-a")).toOption.get.value
        cpPath = FsPath
          .fromRootDir(dir)
          .join("checkpoints")
          .toOption
          .get
          .join(s"$cpStem.json")
          .toOption
          .get
        _ <- fs.injectRawFile(
          cpPath,
          utf8("""{"v":1,"projection_name":"other-proj","global_position":1,"updated_at":1}""")
        )
        cpMismatchLoad <- Abort.run[EventStoreError](store.checkpointStore.load(proj("proj-a")))
        cpMismatchSave <- Abort.run[EventStoreError](
          store.checkpointStore.save(proj("proj-a"), gp(20))
        )
        // Gate failure on close does NOT falsely report closed (P2-2).
        _ <- fs.injectNextInProcessGateFailure("gate failure")
        closeFail <- Abort.run[EventStoreError](store.close)
        closedAfterFail <- store.isClosed
        // Normal close succeeds idempotently and rejects subsequent operations.
        _ <- Abort.run[EventStoreError](store.close)
        _ <- Abort.run[EventStoreError](store.close)
        closedAfterOk <- store.isClosed
        postCloseRead <- Abort.run[EventStoreError](store.eventStore.streamVersion(sid("s1")))
        postCloseCp <- Abort.run[EventStoreError](store.checkpointStore.load(proj("proj-a")))
        postCloseSnap <- Abort.run[EventStoreError](store.snapshotStore.load(sid("s1")))
      yield
        assert(conflictWins match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(panicWins match
          case Result.Panic(cause) => cause eq sentinelPanic
          case _                   => false)
        assert(releaseSurf match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(openTimeout match
          case Result.Failure(JsonlOpenError.LockTimeoutExceeded(_, _)) => true
          case _                                                        => false)
        assert(opTimeout match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(cpLoaded == Result.Success(Maybe.Present(gp(12))))
        assert(cpAbsent == Result.Success(Maybe.Absent))
        assert(snapLoaded == Result.Success(Maybe.Present(snapBin)))
        assert(snapAbsent == Result.Success(Maybe.Absent))
        assert(snapMismatchLoad.isFailure)
        assert(snapMismatchSave.isFailure)
        assert(cpMismatchLoad.isFailure)
        assert(cpMismatchSave.isFailure)
        assert(closeFail.isFailure)
        assert(!closedAfterFail)
        assert(closedAfterOk)
        assert(postCloseRead.isFailure)
        assert(postCloseCp.isFailure)
        assert(postCloseSnap.isFailure)
    }

    "drains active holder on close, rejects queued callers, survives closer interruption, and handles 64-bit bounds" in {
      for
        fs <- InMemoryFileSystem.init
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/close-concurrency")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.SingleLog)
        store <- openOrFail(fs, cfg)
        _ <- Abort.run[EventStoreError](
          store.eventStore.append(sid("s1"), ExpectedVersion.NoStream, Chunk(proposed("e1", 1)))
        )
        // 64-bit boundary reads & retries (1L << 32 narrows to 0 as Int; Long.MaxValue).
        bigVer = sv(1L << 32)
        maxVer = sv(Long.MaxValue)
        fwdBig <- Abort.run[EventStoreError](
          store.eventStore.readStream(
            sid("s1"),
            ReadStreamOptions.default.withFromVersion(Maybe.Present(bigVer))
          )
        )
        bwdBig <- Abort.run[EventStoreError](
          store.eventStore.readStream(
            sid("s1"),
            ReadStreamOptions.default
              .withDirection(ReadDirection.Backward)
              .withFromVersion(Maybe.Present(bigVer))
          )
        )
        fwdMax <- Abort.run[EventStoreError](
          store.eventStore.readStream(
            sid("s1"),
            ReadStreamOptions.default.withFromVersion(Maybe.Present(maxVer))
          )
        )
        allBigAfter <- Abort.run[EventStoreError](
          store.eventStore.readAll(
            ReadAllOptions.default.withAfterPosition(Maybe.Present(gp(1L << 32)))
          )
        )
        retryBig <- Abort.run[EventStoreError](
          store.eventStore
            .append(sid("s1"), ExpectedVersion.Exact(bigVer), Chunk(proposed("e1", 1)))
        )
        // Concurrency latches: hold the gate in an active fiber, start close, interrupt closer,
        // verify store stays open while holder is active, then release holder -> close completes.
        holderEntered <- Latch.init(1)
        releaseHolder <- Latch.init(1)
        holderFiber <- Fiber.initUnscoped {
          Abort.run[EventStoreError](
            store.withStoreLock(LockMode.Exclusive) {
              holderEntered.release.map(_ => releaseHolder.await)
            }
          )
        }
        _ <- holderEntered.await
        closerFiber <- Fiber.initUnscoped(Abort.run[EventStoreError](store.close))
        _ <- Async.sleep(10.millis)
        closedWhileHeld <- store.isClosed
        queuedFiber <- Fiber.initUnscoped(
          Abort.run[EventStoreError](store.eventStore.streamVersion(sid("s1")))
        )
        _ <- Async.sleep(10.millis)
        _ <- closerFiber.interrupt
        _ <- releaseHolder.release
        _ <- holderFiber.get
        _ <- closerFiber.getResult
        queuedOutcome <- queuedFiber.get
        closedAfterDrain <- store.isClosed
      yield
        assert(fwdBig == Result.Success(Chunk.empty))
        assert(bwdBig.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"))))
        assert(fwdMax == Result.Success(Chunk.empty))
        assert(allBigAfter == Result.Success(Chunk.empty))
        assert(retryBig match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(!closedWhileHeld)
        assert(closedAfterDrain)
        assert(queuedOutcome.isSuccess || (queuedOutcome match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("closed")
          case _                                                 => false))
    }

    "rebuilds and tails log files strictly via bounded readRange chunks (never unbounded reads)" in {
      for
        inner <- InMemoryFileSystem.init
        // Wrapper that FAILS if any log-scanning readRange passes Maybe.Absent AND caps each
        // chunk to 48 bytes to exercise multi-chunk incremental scanning across line & batch boundaries!
        boundedFs = new JsonlFileSystem:
          override def mkdirAll(dir: FsPath) = inner.mkdirAll(dir)
          override def fileStat(path: FsPath) = inner.fileStat(path)
          override def readRange(
              path: FsPath,
              offset: ByteOffset,
              length: Maybe[ByteLength]
          ): Chunk[Byte] < (Async & Abort[JsonlFsError]) =
            if path.value.endsWith(".jsonl") then
              length match
                case Maybe.Absent =>
                  Abort.fail(
                    JsonlFsError.IoFailure(
                      "readRange",
                      path,
                      "unexpected unbounded readRange on .jsonl log file"
                    )
                  )
                case Maybe.Present(req) =>
                  val capped =
                    if req == ByteLength.defaultScanChunkSize then ByteLength.parse(48).toOption.get
                    else req
                  inner.readRange(path, offset, Maybe.Present(capped))
            else inner.readRange(path, offset, length)
          override def appendBytes(path: FsPath, data: Chunk[Byte], sync: SyncPolicy) =
            inner.appendBytes(path, data, sync)
          override def repairPrefix(path: FsPath, validLength: ByteOffset, sync: SyncPolicy) =
            inner.repairPrefix(path, validLength, sync)
          override def writeAtomic(path: FsPath, data: Chunk[Byte], sync: SyncPolicy) =
            inner.writeAtomic(path, data, sync)
          override def listFiles(dir: FsPath) = inner.listFiles(dir)
          override def withLock[A](
              lockPath: FsPath,
              mode: LockMode,
              timeout: LockTimeout,
              staleTtl: StaleLockTtl
          )(body: => A < (Async & Abort[JsonlFsError])) =
            inner.withLock(lockPath, mode, timeout, staleTtl)(body)
          override def withInProcessGate[A](body: => A < (Async & Abort[JsonlFsError])) =
            inner.withInProcessGate(body)
        clock <- FakeClock.init(ts(1_700_000_000_000L))
        dir = root("/store/bounded-chunk-scan")
        cfg = JsonlConfig.directory(dir, clock.clock, JsonlLayout.SingleLog)
        s1 <- openOrFail(boundedFs, cfg)
        _ <- Abort.run[EventStoreError](
          s1.eventStore.append(
            sid("stream-a"),
            ExpectedVersion.NoStream,
            Chunk(proposed("e1", 1), proposed("e2", 2))
          )
        )
        // Reopen on boundedFs: full index rebuild streams in 48-byte chunks without unbounded readRange!
        s2 <- openOrFail(boundedFs, cfg)
        reopenedAll <- Abort.run[EventStoreError](s2.eventStore.readAll(ReadAllOptions.default))
        // Append another batch via s1 + torn tail; s2 repairs & tails strictly via bounded chunks!
        _ <- Abort.run[EventStoreError](
          s1.eventStore.append(
            sid("stream-a"),
            ExpectedVersion.Exact(sv(2)),
            Chunk(proposed("e3", 3))
          )
        )
        logPath = FsPath.fromRootDir(dir).join("events.jsonl").toOption.get
        _ <- Abort.run[JsonlFsError](
          inner.appendBytes(logPath, utf8("{\"v\":1,torn"), SyncPolicy.NoSync)
        )
        tailedAll <- Abort.run[EventStoreError](s2.eventStore.readAll(ReadAllOptions.default))
        _ <- Abort.run[EventStoreError](s1.close)
        _ <- Abort.run[EventStoreError](s2.close)
      yield
        assert(reopenedAll.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"), eid("e2"))))
        assert(
          tailedAll.map(_.map(_.eventId)) == Result.Success(Chunk(eid("e1"), eid("e2"), eid("e3")))
        )
    }
  }
end JsonlStoreTest
