package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Span
import kyo.SqlException
import kyo.SqlServerConstraintViolationException
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.CodecError
import moonrockz.eventing.ContentType
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.ReadAllOptions
import moonrockz.eventing.ReadDirection
import moonrockz.eventing.ReadStreamOptions
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

class SqliteEventStoreTest extends Test:
  private val startTs: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustPath(raw: String): SqliteFilePath =
    SqliteFilePath
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamType(raw: String): StreamType =
    StreamType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustProjectionName(raw: String): ProjectionName =
    ProjectionName
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustContentType(raw: String): ContentType =
    ContentType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustVersion(v: Long): StreamVersion =
    StreamVersion
      .parse(v)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustPos(v: Long): GlobalPosition =
    GlobalPosition
      .parse(v)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustBatchSize(n: Int): BatchSize =
    BatchSize
      .parse(n)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def ev(id: String, n: Long = 1L): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("TestEvent"),
      payload = Payload.Json(Structure.Value.Record(Chunk("n" -> Structure.Value.Integer(n))))
    )

  private def withTempDir[A, S](prefix: String)(body: String => A < (Async & S)): A < (Async & S) =
    Scope.run {
      for
        dir <- Sync.defer(SqliteTestFs.createTempDir(prefix))
        _ <- Scope.ensure(Async.uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir))))
        out <- body(dir)
      yield out
    }

  "SqliteEventStore append precedence, rollback, and normalization" - {
    "enforces normative check ordering and preserves :memory: session across all domain failures" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          store = db.eventStore
          s1 = mustStreamId("account-1")
          s2 = mustStreamId("account-2")
          stAccount = mustStreamType("account")
          stLedger = mustStreamType("ledger")
          badJson = ProposedEvent(
            mustEventId("bad-codec"),
            mustEventType("BadEv"),
            payload = Payload.Json(Structure.Value.Bytes(Span.from(Array[Byte](1))))
          )
          // Commit initial event on s1 with StreamType "account"
          r1 <- store.append(
            s1,
            ExpectedVersion.NoStream,
            Chunk(ev("e1", 10)),
            Maybe.Present(stAccount)
          )
          // 1. Intra-batch duplicate beats stale ExpectedVersion
          intraRes <- Abort.run[EventStoreError] {
            store.append(s1, ExpectedVersion.NoStream, Chunk(ev("dup-in"), ev("dup-in")))
          }
          // 2. Stale ExpectedVersion beats StreamType & CodecError
          staleRes <- Abort.run[EventStoreError] {
            store.append(s1, ExpectedVersion.NoStream, Chunk(badJson), Maybe.Present(stLedger))
          }
          // 3. StreamType mismatch beats CodecError & empty no-op
          typeRes <- Abort.run[EventStoreError] {
            store.append(
              s1,
              ExpectedVersion.Exact(mustVersion(1)),
              Chunk.empty,
              Maybe.Present(stLedger)
            )
          }
          // 4. Existing EventId beats CodecError later or earlier in the batch
          dupBeforeCodec <- Abort.run[EventStoreError] {
            store.append(s2, ExpectedVersion.NoStream, Chunk(badJson, ev("e1")))
          }
          // 5. CodecError mid-batch rolls back cleanly (valid event 1 + bad event 2 -> zero rows)
          codecRes <- Abort.run[EventStoreError] {
            store.append(s2, ExpectedVersion.NoStream, Chunk(ev("s2-ok"), badJson))
          }
          // 6. Verify :memory: session survived every failure and committed positions stay strictly monotonic
          s2AfterFail <- store.streamVersion(s2)
          r2 <- store.append(s2, ExpectedVersion.NoStream, Chunk(ev("s2-committed", 20)))
          s1Read <- store.readStream(s1)
        yield
          assert(
            intraRes == Result.fail(EventStoreError.DuplicateEventId(s1, mustEventId("dup-in")))
          )
          assert(
            staleRes == Result.fail(
              EventStoreError.ConcurrencyConflict(
                s1,
                ExpectedVersion.NoStream,
                Maybe.Present(mustVersion(1))
              )
            )
          )
          assert(typeRes match
            case Result.Failure(EventStoreError.InvalidStream(id, _)) => id == s1
            case _                                                    => false)
          assert(
            dupBeforeCodec == Result.fail(EventStoreError.DuplicateEventId(s2, mustEventId("e1")))
          )
          assert(codecRes match
            case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
            case _                                                                      => false)
          assert(s2AfterFail == Maybe.empty)
          assert(
            r2.lastGlobalPosition.exists(
              _.toLong > r1.lastGlobalPosition.getOrElse(mustPos(1)).toLong
            )
          )
          assert(s1Read.length == 1)
          assert(s1Read(0).eventId == mustEventId("e1"))
      }
    }

    "classifies sqlState 23505 violations without message parsing for DuplicateEventId and ConcurrencyConflict" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          store = db.eventStore
          s1 = mustStreamId("norm-1")
          _ <- store.append(s1, ExpectedVersion.NoStream, Chunk(ev("existing-id")))
          // Synthetic 23505 exception with completely unrelated serverMessage proving zero text parsing
          fake23505 = SqlServerConstraintViolationException(
            sqlState = "23505",
            severity = "ERROR",
            serverMessage = "opaque-message-without-column-names",
            detail = kyo.Absent,
            hint = kyo.Absent,
            position = kyo.Absent,
            extra = Map.empty,
            sqlText = kyo.Absent,
            paramCount = 0,
            connectionId = kyo.Absent
          )
          classified <- db.withConnection { conn =>
            for
              dupErr <- SqliteEventStore.normalizeInsertError(
                conn = conn,
                err = fake23505,
                streamId = s1,
                expectedVersion = ExpectedVersion.Exact(mustVersion(1)),
                attemptedVersion = mustVersion(2),
                eventId = mustEventId("existing-id")
              )
              conflictErr <- SqliteEventStore.normalizeInsertError(
                conn = conn,
                err = fake23505,
                streamId = s1,
                expectedVersion = ExpectedVersion.NoStream,
                attemptedVersion = mustVersion(1),
                eventId = mustEventId("brand-new-id")
              )
              unverified23505 <- SqliteEventStore.normalizeInsertError(
                conn = conn,
                err = fake23505,
                streamId = s1,
                expectedVersion = ExpectedVersion.Exact(mustVersion(1)),
                attemptedVersion = mustVersion(2),
                eventId = mustEventId("brand-new-id")
              )
              non23505 <- SqliteEventStore.normalizeInsertError(
                conn = conn,
                err = SqlServerConstraintViolationException(
                  sqlState = "23514",
                  severity = "ERROR",
                  serverMessage = "check constraint failed",
                  detail = kyo.Absent,
                  hint = kyo.Absent,
                  position = kyo.Absent,
                  extra = Map.empty,
                  sqlText = kyo.Absent,
                  paramCount = 0,
                  connectionId = kyo.Absent
                ),
                streamId = s1,
                expectedVersion = ExpectedVersion.Exact(mustVersion(1)),
                attemptedVersion = mustVersion(2),
                eventId = mustEventId("existing-id")
              )
            yield (dupErr, conflictErr, unverified23505, non23505)
          }
        yield
          assert(classified._1 == EventStoreError.DuplicateEventId(s1, mustEventId("existing-id")))
          assert(
            classified._2 == EventStoreError.ConcurrencyConflict(
              s1,
              ExpectedVersion.NoStream,
              Maybe.Present(mustVersion(1))
            )
          )
          assert(classified._3 match
            case EventStoreError.StorageError(_) => true
            case _                               => false)
          assert(classified._4 match
            case EventStoreError.StorageError(_) => true
            case _                               => false)
      }
    }

    "prevents lone UTF-16 surrogates from aliasing U+FFFD identifiers on reads, retries, appends, checkpoints, and snapshots" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          es = db.eventStore
          cs = db.checkpointStore
          ss = db.snapshotStore
          sReplacement = mustStreamId("s-\uFFFD")
          sSurrogate = mustStreamId("s-\uD800")
          catReplacement = mustStreamType("cat-\uFFFD")
          catSurrogate = mustStreamType("cat-\uD800")
          evReplacement = mustEventId("ev-\uFFFD")
          evSurrogate = mustEventId("ev-\uD800")
          projReplacement = mustProjectionName("proj-\uFFFD")
          projSurrogate = mustProjectionName("proj-\uD800")
          _ <- es.append(
            sReplacement,
            ExpectedVersion.NoStream,
            Chunk(ev(evReplacement.value, 1L)),
            Maybe.Present(catReplacement)
          )
          _ <- cs.save(projReplacement, mustPos(1))
          _ <- ss.save(
            Snapshot(
              sReplacement,
              mustVersion(1),
              SchemaVersion.first,
              Payload.Json(Structure.Value.Null),
              startTs
            )
          )
          readSurrogate <- es.readStream(sSurrogate)
          verSurrogate <- es.streamVersion(sSurrogate)
          allSurrogate <- es.readAll(ReadAllOptions(streamType = Maybe.Present(catSurrogate)))
          cpSurrogate <- cs.load(projSurrogate)
          snSurrogate <- ss.load(sSurrogate)
          // Appending with lone-surrogate StreamId + existing EventId must NOT falsely match sReplacement's retry
          appendBadStreamRetry <- Abort.run[EventStoreError] {
            es.append(sSurrogate, ExpectedVersion.NoStream, Chunk(ev(evReplacement.value, 1L)))
          }
          // Appending with lone-surrogate StreamId + new EventId must NOT alias sReplacement as ConcurrencyConflict
          appendBadStreamNew <- Abort.run[EventStoreError] {
            es.append(sSurrogate, ExpectedVersion.NoStream, Chunk(ev("brand-new-ev", 1L)))
          }
          // Appending with lone-surrogate EventId must NOT alias evReplacement as DuplicateEventId
          appendBadEventId <- Abort.run[EventStoreError] {
            es.append(
              mustStreamId("clean-stream"),
              ExpectedVersion.NoStream,
              Chunk(ev(evSurrogate.value, 2L))
            )
          }
          // Saving checkpoint with lone-surrogate ProjectionName aborts with CodecError
          saveBadProj <- Abort.run[EventStoreError](cs.save(projSurrogate, mustPos(2)))
        yield
          assert(readSurrogate.isEmpty)
          assert(verSurrogate == Maybe.empty)
          assert(allSurrogate.isEmpty)
          assert(cpSurrogate == Maybe.empty)
          assert(snSurrogate == Maybe.empty)
          assert(
            appendBadStreamRetry == Result.fail(
              EventStoreError.DuplicateEventId(sSurrogate, evReplacement)
            )
          )
          assert(appendBadStreamNew match
            case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
            case _                                                                      => false)
          assert(appendBadEventId match
            case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
            case _                                                                      => false)
          assert(saveBadProj match
            case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
            case _                                                                      => false)
      }
    }

    "handles StreamVersion Long.MaxValue boundaries and overflow safely" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          store = db.eventStore
          s1 = mustStreamId("max-ver-stream")
          maxVer = mustVersion(Long.MaxValue)
          // Seed stream at Long.MaxValue directly via SQL to test overflow edges
          _ <- db.execute(
            "INSERT INTO eventing_events (event_id, stream_id, stream_type, stream_version, event_type, schema_version, recorded_at, correlation_id, causation_id, metadata_json, payload_kind, content_type, payload_json, payload_blob) VALUES (?, ?, NULL, ?, 'Seed', 1, 1700000000000, NULL, NULL, '{}', 'json', NULL, 'null', NULL)",
            Chunk(
              SqliteValue.Text("seed-max"),
              SqliteValue.Text(s1.value),
              SqliteValue.Integer(Long.MaxValue)
            )
          )
          // 1. Matching Exact(Long.MaxValue) with empty batch succeeds
          emptyOk <- store.append(s1, ExpectedVersion.Exact(maxVer), Chunk.empty)
          // 2. Matching Exact(Long.MaxValue) with non-empty batch aborts with StorageError overflow
          overflowRes <- Abort.run[EventStoreError] {
            store.append(s1, ExpectedVersion.Exact(maxVer), Chunk(ev("after-max")))
          }
          // 3. Stale Exact(Long.MaxValue) on a stream at version 1 aborts with ConcurrencyConflict
          s2 = mustStreamId("other-stream")
          _ <- store.append(s2, ExpectedVersion.NoStream, Chunk(ev("s2-1")))
          staleMaxRes <- Abort.run[EventStoreError] {
            store.append(s2, ExpectedVersion.Exact(maxVer), Chunk(ev("s2-2")))
          }
          // 4. Mid-batch overflow: stream at Long.MaxValue - 1 receiving 2 events rolls back fully
          s3 = mustStreamId("near-max-stream")
          _ <- db.execute(
            "INSERT INTO eventing_events (event_id, stream_id, stream_type, stream_version, event_type, schema_version, recorded_at, correlation_id, causation_id, metadata_json, payload_kind, content_type, payload_json, payload_blob) VALUES (?, ?, NULL, ?, 'Seed', 1, 1700000000000, NULL, NULL, '{}', 'json', NULL, 'null', NULL)",
            Chunk(
              SqliteValue.Text("seed-near"),
              SqliteValue.Text(s3.value),
              SqliteValue.Integer(Long.MaxValue - 1L)
            )
          )
          midBatchOverflow <- Abort.run[EventStoreError] {
            store.append(
              s3,
              ExpectedVersion.Exact(mustVersion(Long.MaxValue - 1L)),
              Chunk(ev("near-1"), ev("near-2"))
            )
          }
          s3Ver <- store.streamVersion(s3)
        yield
          assert(emptyOk.nextExpectedVersion == Maybe.Present(maxVer))
          assert(emptyOk.recordedEvents.isEmpty)
          assert(overflowRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(
            staleMaxRes == Result.fail(
              EventStoreError.ConcurrencyConflict(
                s2,
                ExpectedVersion.Exact(maxVer),
                Maybe.Present(mustVersion(1))
              )
            )
          )
          assert(midBatchOverflow match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(s3Ver == Maybe.Present(mustVersion(Long.MaxValue - 1L)))
      }
    }

    "supports idempotent retry returning stored data even with replacement payload, and enforces Backward & StreamType reads" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          store = db.eventStore
          sA = mustStreamId("account-42")
          sB = mustStreamId("ledger-1")
          tAcc = mustStreamType("account")
          tLed = mustStreamType("ledger")
          r1 <- store.append(
            sA,
            ExpectedVersion.NoStream,
            Chunk(ev("a1", 1), ev("a2", 2)),
            Maybe.Present(tAcc)
          )
          _ <- store.append(sB, ExpectedVersion.NoStream, Chunk(ev("b1", 10)), Maybe.Present(tLed))
          _ <- store.append(
            sA,
            ExpectedVersion.Exact(mustVersion(2)),
            Chunk(ev("a3", 3), ev("a4", 4), ev("a5", 5)),
            Maybe.Present(tAcc)
          )
          // Retry with matching EventIds even with a non-persistable replacement payload returns stored slice
          badRetryReplacement = ProposedEvent(
            mustEventId("a1"),
            mustEventType("Other"),
            payload = Payload.Json(Structure.Value.Bytes(Span.from(Array[Byte](9))))
          )
          retryRes <- store.append(
            sA,
            ExpectedVersion.NoStream,
            Chunk(badRetryReplacement, ev("a2", 999)),
            Maybe.Present(tAcc)
          )
          // Backward stream read from version 4 with batchSize 2 -> [4, 3]
          back <- store.readStream(
            sA,
            ReadStreamOptions(
              fromVersion = Maybe.Present(mustVersion(4)),
              direction = ReadDirection.Backward,
              batchSize = Maybe.Present(mustBatchSize(2))
            )
          )
          // Filtered readAll by StreamType "account" paginated by 2
          page1 <- store.readAll(
            ReadAllOptions(
              streamType = Maybe.Present(tAcc),
              batchSize = Maybe.Present(mustBatchSize(2))
            )
          )
          page2 <- store.readAll(
            ReadAllOptions(
              afterPosition = Maybe.Present(page1(1).globalPosition),
              streamType = Maybe.Present(tAcc),
              batchSize = Maybe.Present(mustBatchSize(2))
            )
          )
        yield
          assert(retryRes == r1)
          assert(back.map(_.streamVersion) == Chunk(mustVersion(4), mustVersion(3)))
          assert(page1.map(_.eventId) == Chunk(mustEventId("a1"), mustEventId("a2")))
          assert(page2.map(_.eventId) == Chunk(mustEventId("a3"), mustEventId("a4")))
      }
    }
  }

  "SqliteCheckpointStore, SqliteSnapshotStore, WAL reopen, and close lifecycle" - {
    "persists events, checkpoints (with clock updated_at), and JSON/binary snapshots across WAL file reopen" in {
      withTempDir("eventing-sqlite-store-wal-") { dir =>
        val dbPath = mustPath(SqliteTestFs.join(dir, "store.sqlite"))
        val stream = mustStreamId("account-wal")
        val proj = mustProjectionName("balances-proj")
        val unknownProj = mustProjectionName("unknown-proj")
        val snapTs1 = Timestamp
          .parse(1_700_000_001_000L)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val snapTs2 = Timestamp
          .parse(1_700_000_009_000L)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        val snap1 = Snapshot(
          streamId = stream,
          streamVersion = mustVersion(10),
          schemaVersion = SchemaVersion.first,
          payload =
            Payload.Json(Structure.Value.Record(Chunk("bal" -> Structure.Value.Integer(100L)))),
          recordedAt = snapTs1
        )
        val snap2 = Snapshot(
          streamId = stream,
          streamVersion = mustVersion(20),
          schemaVersion = SchemaVersion
            .parse(2)
            .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause),
          payload = Payload.Binary(
            Chunk(7.toByte, 8.toByte, 9.toByte),
            mustContentType("application/octet-stream")
          ),
          recordedAt = snapTs2
        )
        val invalidSnap = Snapshot(
          streamId = stream,
          streamVersion = mustVersion(30),
          schemaVersion = SchemaVersion.first,
          payload = Payload.Json(Structure.Value.Bytes(Span.from(Array[Byte](1)))),
          recordedAt = snapTs2
        )
        for
          clock <- FakeClock.init(startTs)
          updatedAtPair <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
              )
              es = db.eventStore
              cs = db.checkpointStore
              ss = db.snapshotStore
              _ <- es.append(stream, ExpectedVersion.NoStream, Chunk(ev("w1", 100), ev("w2", 200)))
              _ <- cs.save(proj, mustPos(5))
              row1 <- db.queryOne(
                "SELECT updated_at FROM eventing_checkpoints WHERE projection_name = ?",
                Chunk(SqliteValue.Text(proj.value))
              )
              ts1 <- (row1 match
                case Maybe.Present(r) =>
                  Abort.run[SqlException](r.decode[Long](0)).map {
                    case Result.Success(v) => v
                    case _                 => -1L
                  }
                case Maybe.Absent => -1L: Long < Any
              )
              _ <- clock.advance(5_000L)
              _ <- cs.save(proj, mustPos(12))
              row2 <- db.queryOne(
                "SELECT updated_at FROM eventing_checkpoints WHERE projection_name = ?",
                Chunk(SqliteValue.Text(proj.value))
              )
              ts2 <- (row2 match
                case Maybe.Present(r) =>
                  Abort.run[SqlException](r.decode[Long](0)).map {
                    case Result.Success(v) => v
                    case _                 => -1L
                  }
                case Maybe.Absent => -1L: Long < Any
              )
              _ <- ss.save(snap1)
              _ <- ss.save(snap2)
              badSnapRes <- Abort.run[EventStoreError](ss.save(invalidSnap))
            yield (ts1, ts2, badSnapRes)
          }
          reopened <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
              )
              events <- db.eventStore.readStream(stream)
              cp <- db.checkpointStore.load(proj)
              missingCp <- db.checkpointStore.load(unknownProj)
              snap <- db.snapshotStore.load(stream)
              missingSnap <- db.snapshotStore.load(mustStreamId("absent-stream"))
            yield (events, cp, missingCp, snap, missingSnap)
          }
        yield
          assert(updatedAtPair._1 == startTs.epochMillis)
          assert(updatedAtPair._2 == startTs.epochMillis + 5_000L)
          assert(updatedAtPair._3 match
            case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
            case _                                                                      => false)
          assert(reopened._1.map(_.eventId) == Chunk(mustEventId("w1"), mustEventId("w2")))
          assert(reopened._2 == Maybe.Present(mustPos(12)))
          assert(reopened._3 == Maybe.empty)
          assert(reopened._4 == Maybe.Present(snap2))
          assert(reopened._5 == Maybe.empty)
      }
    }

    "rejects all EventStore, CheckpointStore, and SnapshotStore calls after close with StorageError" in {
      for
        clock <- FakeClock.init(startTs)
        db <- SqliteDatabase.open(SqliteConfig.inMemory(clock.clock))
        es = db.eventStore
        cs = db.checkpointStore
        ss = db.snapshotStore
        _ <- db.close
        stream = mustStreamId("closed-stream")
        proj = mustProjectionName("closed-proj")
        snap = Snapshot(
          stream,
          mustVersion(1),
          SchemaVersion.first,
          Payload.Json(Structure.Value.Null),
          startTs
        )
        rAppend <- Abort.run[EventStoreError](
          es.append(stream, ExpectedVersion.NoStream, Chunk(ev("c1")))
        )
        rRead <- Abort.run[EventStoreError](es.readStream(stream))
        rAll <- Abort.run[EventStoreError](es.readAll())
        rVer <- Abort.run[EventStoreError](es.streamVersion(stream))
        rCpLoad <- Abort.run[EventStoreError](cs.load(proj))
        rCpSave <- Abort.run[EventStoreError](cs.save(proj, mustPos(1)))
        rSnLoad <- Abort.run[EventStoreError](ss.load(stream))
        rSnSave <- Abort.run[EventStoreError](ss.save(snap))
      yield
        val all = List(rAppend, rRead, rAll, rVer, rCpLoad, rCpSave, rSnLoad, rSnSave)
        all.foreach { res =>
          assert(res match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
        }
        assert(all.length == 8)
    }
  }
end SqliteEventStoreTest
