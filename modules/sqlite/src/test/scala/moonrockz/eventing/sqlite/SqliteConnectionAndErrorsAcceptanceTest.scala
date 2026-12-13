package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.Structure
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.EventId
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
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

class SqliteConnectionAndErrorsAcceptanceTest extends Test:
  private val startTs: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimeout(ms: Int): BusyTimeout =
    BusyTimeout
      .parse(ms)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamId(raw: String): StreamId =
    StreamId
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

  private def mustVersion(v: Long): StreamVersion =
    StreamVersion
      .parse(v)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustPos(v: Long): GlobalPosition =
    GlobalPosition
      .parse(v)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def ev(id: String): ProposedEvent =
    ProposedEvent(
      mustEventId(id),
      mustEventType("Ev"),
      payload = Payload.Json(Structure.Value.Null)
    )

  private def queryInt(
      db: SqliteDatabase,
      sql: String
  ): Int < (Async & Abort[EventStoreError]) =
    db.queryOne(sql).map {
      case Maybe.Absent =>
        Abort.fail(EventStoreError.StorageError(s"expected row for $sql"))
      case Maybe.Present(row) =>
        Abort.run[SqlException](row.decode[Int](0)).map {
          case Result.Success(v)   => v
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
          case Result.Panic(err)   => Abort.panic(err)
        }
    }

  "Feature: SQLite connection pragmas, unique-constraint normalization, and close lifecycle" - {
    "Scenario: In-memory SQLite database applies foreign keys, custom busy timeout, and schema version pragmas" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(
            SqliteConfig.inMemory(clock.clock).withBusyTimeout(mustTimeout(2_000))
          )
          fk <- queryInt(db, "PRAGMA foreign_keys")
          bt <- queryInt(db, "PRAGMA busy_timeout")
          uv <- queryInt(db, "PRAGMA user_version")
        yield
          assert(fk == 1)
          assert(bt == 2_000)
          assert(uv == 1)
      }
    }

    "Scenario: Unique-constraint violations normalize to DuplicateEventId or ConcurrencyConflict" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          store = db.eventStore
          acc1 = mustStreamId("account-1")
          acc2 = mustStreamId("account-2")
          sharedId = mustEventId("evt-shared")
          intraId = mustEventId("evt-intra")
          _ <- store.append(acc1, ExpectedVersion.NoStream, Chunk(ev("evt-shared")))
          intraRes <- Abort.run[EventStoreError] {
            store.append(acc2, ExpectedVersion.NoStream, Chunk(ev("evt-intra"), ev("evt-intra")))
          }
          crossRes <- Abort.run[EventStoreError] {
            store.append(acc2, ExpectedVersion.NoStream, Chunk(ev("evt-shared")))
          }
          sameStreamRes <- Abort.run[EventStoreError] {
            store.append(acc1, ExpectedVersion.Exact(mustVersion(1)), Chunk(ev("evt-shared")))
          }
          staleRes <- Abort.run[EventStoreError] {
            store.append(acc1, ExpectedVersion.NoStream, Chunk(ev("evt-different")))
          }
          acc2Events <- store.readStream(acc2)
        yield
          assert(intraRes == Result.fail(EventStoreError.DuplicateEventId(acc2, intraId)))
          assert(crossRes == Result.fail(EventStoreError.DuplicateEventId(acc2, sharedId)))
          assert(sameStreamRes == Result.fail(EventStoreError.DuplicateEventId(acc1, sharedId)))
          assert(
            staleRes == Result.fail(
              EventStoreError.ConcurrencyConflict(
                acc1,
                ExpectedVersion.NoStream,
                Maybe.Present(mustVersion(1))
              )
            )
          )
          assert(acc2Events.isEmpty)
      }
    }

    "Scenario: Closing a SQLite database is idempotent and subsequent store operations fail with StorageError" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          es = db.eventStore
          cs = db.checkpointStore
          ss = db.snapshotStore
          _ <- db.close
          _ <- db.close
          closed <- db.isClosed
          s = mustStreamId("acc-closed")
          p = mustProjectionName("proj-closed")
          snap = Snapshot(
            s,
            mustVersion(1),
            SchemaVersion.first,
            Payload.Json(Structure.Value.Null),
            startTs
          )
          eRes <- Abort.run[EventStoreError](
            es.append(s, ExpectedVersion.NoStream, Chunk(ev("e1")))
          )
          cRes <- Abort.run[EventStoreError](cs.save(p, mustPos(1)))
          sRes <- Abort.run[EventStoreError](ss.save(snap))
        yield
          assert(closed)
          assert(eRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(cRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(sRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
      }
    }
  }
end SqliteConnectionAndErrorsAcceptanceTest
