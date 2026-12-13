package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlConfig
import kyo.SqlException
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.internal.sqlite.SqliteBackendFactory
import kyo.seconds
import kyo.test.*
import moonrockz.eventing.CausationId
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

class SqliteFileDurabilityAcceptanceTest extends Test:
  private val startTs: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustPath(raw: String): SqliteFilePath =
    SqliteFilePath
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimeout(ms: Int): BusyTimeout =
    BusyTimeout
      .parse(ms)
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

  private def mustCorrelationId(raw: String): CorrelationId =
    CorrelationId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustCausationId(raw: String): CausationId =
    CausationId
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

  private def withTempDir[A, S](prefix: String)(body: String => A < (Async & S)): A < (Async & S) =
    Scope.run {
      for
        dir <- Sync.defer(SqliteTestFs.createTempDir(prefix))
        _ <- Scope.ensure(Async.uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir))))
        out <- body(dir)
      yield out
    }

  private def queryInt(db: SqliteDatabase, sql: String): Int < (Async & Abort[EventStoreError]) =
    db.queryOne(sql).map {
      case Maybe.Present(row) =>
        Abort.run[SqlException](row.decode[Int](0)).map {
          case Result.Success(n)   => n
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
          case Result.Panic(err)   => Abort.panic(err)
        }
      case Maybe.Absent => Abort.fail(EventStoreError.StorageError(s"Expected row for '$sql'"))
    }

  private def queryText(
      db: SqliteDatabase,
      sql: String
  ): String < (Async & Abort[EventStoreError]) =
    db.queryOne(sql).map {
      case Maybe.Present(row) =>
        Abort.run[SqlException](row.decode[String](0)).map {
          case Result.Success(s)   => s
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
          case Result.Panic(err)   => Abort.panic(err)
        }
      case Maybe.Absent => Abort.fail(EventStoreError.StorageError(s"Expected row for '$sql'"))
    }

  "Feature: File-backed SQLite WAL durability, pragmas, and schema version guard (all targets)" - {
    "Scenario: File-backed databases activate WAL and DELETE journal modes with configured pragmas" in {
      withTempDir("eventing-sqlite-accept-modes-") { dir =>
        val walPath = mustPath(SqliteTestFs.join(dir, "wal.sqlite"))
        val delPath = mustPath(SqliteTestFs.join(dir, "del.sqlite"))
        for
          clock <- FakeClock.init(startTs)
          walRes <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig
                  .file(walPath, clock.clock, FileJournalMode.Wal)
                  .withBusyTimeout(mustTimeout(5_000))
              )
              fk <- queryInt(db, "PRAGMA foreign_keys")
              bt <- queryInt(db, "PRAGMA busy_timeout")
              jm <- queryText(db, "PRAGMA journal_mode")
              sync <- queryInt(db, "PRAGMA synchronous")
              uv <- queryInt(db, "PRAGMA user_version")
            yield (fk, bt, jm.toLowerCase, sync, uv)
          }
          delRes <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig
                  .file(delPath, clock.clock, FileJournalMode.Delete)
                  .withBusyTimeout(mustTimeout(1_200))
              )
              fk <- queryInt(db, "PRAGMA foreign_keys")
              bt <- queryInt(db, "PRAGMA busy_timeout")
              jm <- queryText(db, "PRAGMA journal_mode")
              uv <- queryInt(db, "PRAGMA user_version")
            yield (fk, bt, jm.toLowerCase, uv)
          }
        yield
          assert(walRes == (1, 5_000, "wal", 1, 1))
          assert(delRes == (1, 1_200, "delete", 1))
      }
    }

    "Scenario: File-backed WAL database persists events, checkpoints, snapshots, and inline projections across close and reopen" in {
      withTempDir("eventing-sqlite-accept-wal-") { dir =>
        val walPath = mustPath(SqliteTestFs.join(dir, "durable.sqlite"))
        val stream = mustStreamId("account-42")
        val stAccount = mustStreamType("account")
        val proj = mustProjectionName("balances")
        val meta = EventMetadata(
          correlationId = Maybe.Present(mustCorrelationId("corr-1")),
          causationId = Maybe.Present(mustCausationId("caus-1")),
          custom = Map("tenant" -> "acme")
        )
        val ev1 = ProposedEvent(
          eventId = mustEventId("d-1"),
          eventType = mustEventType("Opened"),
          payload =
            Payload.Json(Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(500L)))),
          metadata = meta
        )
        val ev2 = ProposedEvent(
          eventId = mustEventId("d-2"),
          eventType = mustEventType("BinaryNote"),
          payload = Payload.Binary(
            Chunk(10.toByte, 20.toByte, 30.toByte),
            mustContentType("application/octet-stream")
          ),
          metadata = meta
        )
        val jsonSnap = Snapshot(
          stream,
          mustVersion(10),
          SchemaVersion.first,
          Payload.Json(Structure.Value.Record(Chunk("balance" -> Structure.Value.Integer(500L)))),
          startTs
        )
        val binSnap = Snapshot(
          stream,
          mustVersion(20),
          SchemaVersion
            .parse(2)
            .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause),
          Payload
            .Binary(Chunk(1.toByte, 2.toByte, 3.toByte), mustContentType("application/x-snap")),
          startTs
        )
        val balanceHook = SqliteInlineProjection { (tx, _) =>
          tx.execute(
            "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?) ON CONFLICT(stream_id) DO UPDATE SET balance = excluded.balance",
            Chunk(SqliteValue.Text(stream.value), SqliteValue.Integer(500L))
          ).unit
        }
        for
          clock <- FakeClock.init(startTs)
          initialAppend <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(walPath, clock.clock, FileJournalMode.Wal)
              )
              _ <- db.execute(
                "CREATE TABLE IF NOT EXISTS account_balances (stream_id TEXT PRIMARY KEY, balance INTEGER NOT NULL) STRICT"
              )
              es = db.eventStore(Chunk(balanceHook))
              res <- es.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(ev1, ev2),
                Maybe.Present(stAccount)
              )
              _ <- db.checkpointStore.save(proj, mustPos(12))
              _ <- db.snapshotStore.save(jsonSnap)
              _ <- db.snapshotStore.save(binSnap)
            yield res
          }
          reopened <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(walPath, clock.clock, FileJournalMode.Wal)
              )
              es = db.eventStore
              events <- es.readStream(stream)
              retry <- es.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(ev1, ev2),
                Maybe.Present(stAccount)
              )
              nextAppend <- es.append(
                stream,
                ExpectedVersion.Exact(mustVersion(2)),
                Chunk(
                  ProposedEvent(
                    mustEventId("d-3"),
                    mustEventType("Ping"),
                    payload = Payload.Json(Structure.Value.Null)
                  )
                ),
                Maybe.Present(stAccount)
              )
              bal <- queryInt(
                db,
                "SELECT balance FROM account_balances WHERE stream_id = 'account-42'"
              )
              cp <- db.checkpointStore.load(proj)
              snap <- db.snapshotStore.load(stream)
            yield (events, retry, nextAppend, bal, cp, snap)
          }
        yield
          assert(reopened._1 == initialAppend.recordedEvents)
          assert(reopened._2 == initialAppend)
          assert(initialAppend.lastGlobalPosition == Maybe.Present(mustPos(2)))
          assert(reopened._3.lastGlobalPosition == Maybe.Present(mustPos(3)))
          assert(reopened._4 == 500)
          assert(reopened._5 == Maybe.Present(mustPos(12)))
          assert(reopened._6 == Maybe.Present(binSnap))
      }
    }

    "Scenario: Opening a database with an unsupported newer schema version fails without modifying the file" in {
      withTempDir("eventing-sqlite-accept-legacy-") { dir =>
        val legacyPath = SqliteTestFs.join(dir, "legacy.sqlite")
        val url = SqlConfig.Url(
          SqlConfig.Address.Local("sqlite", legacyPath),
          Absent,
          SqlConfig.Url.Options.default
        )
        val rawCfg =
          SqlConfig.default.maxConnections(1).minConnections(1).acquireTimeout(10.seconds)
        for
          clock <- FakeClock.init(startTs)
          _ <- Scope.run {
            for
              client <- new SqliteBackendFactory().open(url, rawCfg)
              _ <- client.useIndependentConnection { conn =>
                for
                  _ <- conn.simpleExecute("PRAGMA journal_mode = DELETE")
                  _ <- conn.simpleExecute(
                    "CREATE TABLE legacy_marker (id INTEGER PRIMARY KEY, note TEXT)"
                  )
                  _ <- conn.simpleExecute("INSERT INTO legacy_marker (id, note) VALUES (1, 'keep')")
                  _ <- conn.simpleExecute("PRAGMA user_version = 2")
                yield ()
              }
            yield ()
          }
          bytesBefore <- Sync.defer(SqliteTestFs.readBytes(legacyPath))
          openRes <- Abort.run[SqliteOpenError] {
            SqliteDatabase.open(
              SqliteConfig.file(mustPath(legacyPath), clock.clock, FileJournalMode.Wal)
            )
          }
          bytesAfter <- Sync.defer(SqliteTestFs.readBytes(legacyPath))
          walExistsAfter <- Sync.defer(SqliteTestFs.exists(legacyPath + "-wal"))
          shmExistsAfter <- Sync.defer(SqliteTestFs.exists(legacyPath + "-shm"))
          inspected <- Scope.run {
            for
              client <- new SqliteBackendFactory().open(url, rawCfg)
              res <- client.useIndependentConnection { conn =>
                for
                  // Read user_version, eventing table count, and legacy row directly
                  uvRows <- conn.simpleQuery("PRAGMA user_version")
                  tblRows <- conn.simpleQuery(
                    "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'eventing_%'"
                  )
                  markerRows <- conn.simpleQuery("SELECT note FROM legacy_marker WHERE id = 1")
                  uv <- uvRows.headOption match
                    case Some(r) => r.decode[Int](0)
                    case None    => Abort.panic(new AssertionError("missing user_version row"))
                  tblCount <- tblRows.headOption match
                    case Some(r) => r.decode[Int](0)
                    case None    => Abort.panic(new AssertionError("missing sqlite_master row"))
                  note <- markerRows.headOption match
                    case Some(r) => r.decode[String](0)
                    case None    => Abort.panic(new AssertionError("missing legacy_marker row"))
                yield (uv, tblCount, note)
              }
            yield res
          }
        yield
          assert(openRes == Result.fail(SqliteOpenError.UnsupportedSchemaVersion(2, 1)))
          assert(bytesBefore == bytesAfter)
          assert(!walExistsAfter)
          assert(!shmExistsAfter)
          assert(bytesAfter.length >= 20 && bytesAfter(18) == 1 && bytesAfter(19) == 1)
          assert(inspected == (2, 0, "keep"))
      }
    }
  }
end SqliteFileDurabilityAcceptanceTest
