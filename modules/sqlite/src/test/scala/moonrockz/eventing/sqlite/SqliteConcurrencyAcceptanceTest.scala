package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Fiber
import kyo.Latch
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.Structure
import kyo.`<`
import kyo.millis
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

class SqliteConcurrencyAcceptanceTest extends Test:
  private val startTs: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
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

  private def amountEvent(id: String, amount: Long): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("Deposited"),
      payload = Payload.Json(
        Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amount)))
      )
    )

  private def awaitWaiterCount(
      db: SqliteDatabase,
      expected: Int,
      attemptsLeft: Int = 500
  ): Unit < (Async & Abort[EventStoreError]) =
    db.gateWaiterCount.map { count =>
      if count >= expected then (): Unit < (Async & Abort[EventStoreError])
      else if attemptsLeft <= 0 then
        Abort.fail(
          EventStoreError.StorageError(
            s"timed out waiting for gateWaiterCount >= $expected (observed $count)"
          )
        )
      else Async.sleep(2.millis).andThen(awaitWaiterCount(db, expected, attemptsLeft - 1))
    }

  private def queryCounts(
      db: SqliteDatabase
  ): (Long, Long, Long) < (Async & Abort[EventStoreError]) =
    db.queryOne(
      """SELECT
        |  (SELECT COUNT(*) FROM eventing_events),
        |  (SELECT COUNT(*) FROM eventing_checkpoints),
        |  (SELECT COUNT(*) FROM eventing_snapshots)""".stripMargin
    ).map {
      case Maybe.Absent =>
        Abort.fail(EventStoreError.StorageError("missing counts row"))
      case Maybe.Present(row) =>
        Abort
          .run[SqlException] {
            for
              evCount <- row.decode[Long](0)
              cpCount <- row.decode[Long](1)
              snCount <- row.decode[Long](2)
            yield (evCount, cpCount, snCount)
          }
          .map {
            case Result.Success(v)   => v
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
    }

  "Feature: SQLite exclusive connection serialization across concurrent async calls" - {
    "Scenario: Yielding inline projection hook serializes concurrent reads, appends, checkpoints, and snapshots in FIFO order" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- db.execute(
            "CREATE TABLE account_balances (stream_id TEXT PRIMARY KEY, balance INTEGER NOT NULL) STRICT"
          )
          timeline <- AtomicRef.init(Chunk.empty[String])
          hookEntered <- Latch.init(1)
          releaseHook <- Latch.init(1)
          record = (label: String) => timeline.updateAndGet(_.append(label)).unit
          streamA = mustStreamId("account-conc-a")
          streamB = mustStreamId("account-conc-b")
          projName = mustProjectionName("conc-proj")
          yieldingHook = SqliteInlineProjection { (tx, events) =>
            for
              _ <- tx.execute(
                "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                Chunk(SqliteValue.Text(events(0).streamId.value), SqliteValue.Integer(500L))
              )
              _ <- record("append-A-in-hook")
              _ <- hookEntered.release
              _ <- releaseHook.await
              _ <- record("append-A-finishing")
            yield ()
          }
          storeWithHook = db.eventStore(Chunk(yieldingHook))
          plainStore = db.eventStore
          cpStore = db.checkpointStore
          snStore = db.snapshotStore
          // Start append A which yields inside its inline hook
          fiberA <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              storeWithHook
                .append(streamA, ExpectedVersion.NoStream, Chunk(amountEvent("ca-1", 500)))
            }
          }
          _ <- hookEntered.await
          // Queue operations deterministically in FIFO order and verify strict FIFO SQLite state progression
          fiberRead <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                evs <- plainStore.readAll()
                _ <- record("read-all")
              yield evs
            }
          }
          _ <- awaitWaiterCount(db, 1)
          fiberQuery <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                rowOpt <- db.queryOne(
                  """SELECT
                    |  (SELECT balance FROM account_balances WHERE stream_id = ?),
                    |  (SELECT COUNT(*) FROM eventing_events),
                    |  (SELECT COUNT(*) FROM eventing_checkpoints),
                    |  (SELECT COUNT(*) FROM eventing_snapshots)""".stripMargin,
                  Chunk(SqliteValue.Text(streamA.value))
                )
                observed <- rowOpt match
                  case Maybe.Present(r) =>
                    Abort
                      .run[SqlException] {
                        for
                          bal <- r.decode[Long](0)
                          evC <- r.decode[Long](1)
                          cpC <- r.decode[Long](2)
                          snC <- r.decode[Long](3)
                        yield (bal, evC, cpC, snC)
                      }
                      .map {
                        case Result.Success(v)   => v
                        case Result.Failure(err) =>
                          Abort.fail(EventStoreError.StorageError(err.message))
                        case Result.Panic(err) => Abort.panic(err)
                      }
                  case Maybe.Absent =>
                    Abort.fail(EventStoreError.StorageError("missing balance/count row"))
                _ <- record("query-balance")
              yield observed
            }
          }
          _ <- awaitWaiterCount(db, 2)
          fiberB <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                res <- plainStore.append(
                  streamB,
                  ExpectedVersion.NoStream,
                  Chunk(amountEvent("cb-1", 100))
                )
                _ <- record("append-B")
              yield res
            }
          }
          _ <- awaitWaiterCount(db, 3)
          fiberAfterB <- Fiber.initUnscoped {
            Abort.run[EventStoreError](queryCounts(db))
          }
          _ <- awaitWaiterCount(db, 4)
          fiberCp <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                _ <- cpStore.save(projName, mustPos(2))
                _ <- record("checkpoint-save")
              yield ()
            }
          }
          _ <- awaitWaiterCount(db, 5)
          fiberAfterCp <- Fiber.initUnscoped {
            Abort.run[EventStoreError](queryCounts(db))
          }
          _ <- awaitWaiterCount(db, 6)
          snap = Snapshot(
            streamA,
            mustVersion(1),
            SchemaVersion.first,
            Payload.Json(Structure.Value.Integer(500L)),
            startTs
          )
          fiberSn <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                _ <- snStore.save(snap)
                _ <- record("snapshot-save")
              yield ()
            }
          }
          _ <- awaitWaiterCount(db, 7)
          fiberFinal <- Fiber.initUnscoped {
            Abort.run[EventStoreError](queryCounts(db))
          }
          _ <- awaitWaiterCount(db, 8)
          // Release append A so all queued operations execute strictly in FIFO order
          _ <- releaseHook.release
          resA <- fiberA.get
          resRead <- fiberRead.get
          resQuery <- fiberQuery.get
          resB <- fiberB.get
          resAfterB <- fiberAfterB.get
          resCp <- fiberCp.get
          resAfterCp <- fiberAfterCp.get
          resSn <- fiberSn.get
          resFinal <- fiberFinal.get
          cpLoaded <- cpStore.load(projName)
          snLoaded <- snStore.load(streamA)
          events <- timeline.get
        yield
          assert(resA.isSuccess)
          assert(resB.isSuccess)
          assert(resCp.isSuccess)
          assert(resSn.isSuccess)
          assert(resRead.map(_.map(_.eventId)) == Result.succeed(Chunk(mustEventId("ca-1"))))
          assert(resQuery == Result.succeed((500L, 1L, 0L, 0L)))
          assert(resAfterB == Result.succeed((2L, 0L, 0L)))
          assert(resAfterCp == Result.succeed((2L, 1L, 0L)))
          assert(resFinal == Result.succeed((2L, 1L, 1L)))
          assert(cpLoaded == Maybe.Present(mustPos(2)))
          assert(snLoaded == Maybe.Present(snap))
          // Append A finished inside transaction before any queued operation ran
          assert(events.take(2) == Chunk("append-A-in-hook", "append-A-finishing"))
          assert(events.length == 7)
      }
    }

    "Scenario: Failing yielding inline projection hook rolls back without exposing uncommitted rows to concurrent readers" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- db.execute(
            "CREATE TABLE account_balances (stream_id TEXT PRIMARY KEY, balance INTEGER NOT NULL) STRICT"
          )
          hookEntered <- Latch.init(1)
          releaseHook <- Latch.init(1)
          streamC = mustStreamId("account-conc-c")
          failingYieldHook = SqliteInlineProjection { (tx, events) =>
            for
              _ <- tx.execute(
                "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                Chunk(SqliteValue.Text(events(0).streamId.value), SqliteValue.Integer(999L))
              )
              _ <- hookEntered.release
              _ <- releaseHook.await
              _ <- Abort.fail(EventStoreError.StorageError("failing yielding hook"))
            yield ()
          }
          storeWithHook = db.eventStore(Chunk(failingYieldHook))
          plainStore = db.eventStore
          fiberC <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              storeWithHook
                .append(streamC, ExpectedVersion.NoStream, Chunk(amountEvent("cc-1", 999)))
            }
          }
          _ <- hookEntered.await
          fiberRead <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              for
                evs <- plainStore.readStream(streamC)
                balRow <- db.queryOne(
                  "SELECT balance FROM account_balances WHERE stream_id = ?",
                  Chunk(SqliteValue.Text(streamC.value))
                )
              yield (evs, balRow)
            }
          }
          _ <- awaitWaiterCount(db, 1)
          _ <- releaseHook.release
          resC <- fiberC.get
          resRead <- fiberRead.get
        yield
          assert(resC == Result.fail(EventStoreError.StorageError("failing yielding hook")))
          assert(resRead == Result.succeed((Chunk.empty, Maybe.empty)))
      }
    }
  }
end SqliteConcurrencyAcceptanceTest
