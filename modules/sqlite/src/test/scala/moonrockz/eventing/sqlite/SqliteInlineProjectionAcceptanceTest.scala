package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Fiber
import kyo.Latch
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Span
import kyo.SqlException
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.millis
import kyo.test.*
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.Payload
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

class SqliteInlineProjectionAcceptanceTest extends Test:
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

  private def mustVersion(v: Long): StreamVersion =
    StreamVersion
      .parse(v)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustBusyTimeout(ms: Int): BusyTimeout =
    BusyTimeout
      .parse(ms)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def queryPragmaInt(
      db: SqliteDatabase,
      pragma: String
  ): Int < (Async & Abort[EventStoreError]) =
    db.queryOne(s"PRAGMA $pragma").map {
      case Maybe.Absent =>
        Abort.fail(EventStoreError.StorageError(s"missing PRAGMA $pragma row"))
      case Maybe.Present(row) =>
        Abort.run[SqlException](row.decode[Int](0)).map {
          case Result.Success(v)   => v
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
          case Result.Panic(err)   => Abort.panic(err)
        }
    }

  private def amountEvent(id: String, amount: Long): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("Deposited"),
      payload = Payload.Json(
        Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(amount)))
      )
    )

  private def extractAmount(payload: Payload): Long =
    payload match
      case Payload.Json(Structure.Value.Record(fields)) =>
        fields
          .collectFirst { case ("amount", Structure.Value.Integer(v)) => v }
          .getOrElse(0L)
      case _ => 0L

  private def createBalanceTables(db: SqliteDatabase): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- db.execute(
        "CREATE TABLE IF NOT EXISTS account_balances (stream_id TEXT PRIMARY KEY, balance INTEGER NOT NULL) STRICT"
      )
      _ <- db.execute(
        "CREATE TABLE IF NOT EXISTS audit_observations (id INTEGER PRIMARY KEY AUTOINCREMENT, stream_id TEXT NOT NULL, seen_balance INTEGER NOT NULL) STRICT"
      )
    yield ()

  private def balanceProjection(counter: Option[AtomicInt] = None): SqliteInlineProjection =
    SqliteInlineProjection { (tx, events) =>
      def applyAll(idx: Int): Unit < (Async & Abort[EventStoreError]) =
        if idx >= events.length then ()
        else
          val ev = events(idx)
          val delta = extractAmount(ev.data)
          tx.execute(
            "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?) ON CONFLICT(stream_id) DO UPDATE SET balance = balance + excluded.balance",
            Chunk(SqliteValue.Text(ev.streamId.value), SqliteValue.Integer(delta))
          ).andThen(applyAll(idx + 1))
      for
        _ <- counter.fold((): Unit < Sync)(_.incrementAndGet.unit)
        _ <- applyAll(0)
      yield ()
    }

  private def queryBalance(
      db: SqliteDatabase,
      streamId: StreamId
  ): Maybe[Long] < (Async & Abort[EventStoreError]) =
    db.queryOne(
      "SELECT balance FROM account_balances WHERE stream_id = ?",
      Chunk(SqliteValue.Text(streamId.value))
    ).map {
      case Maybe.Absent       => Maybe.empty
      case Maybe.Present(row) =>
        Abort
          .run[SqlException](row.decode[Long](0))
          .map {
            case Result.Success(v)   => Maybe.Present(v)
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
    }

  private def withTempDir[A, S](prefix: String)(body: String => A < (Async & S)): A < (Async & S) =
    Scope.run {
      for
        dir <- Sync.defer(SqliteTestFs.createTempDir(prefix))
        _ <- Scope.ensure(Async.uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir))))
        out <- body(dir)
      yield out
    }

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

  "Feature: SQLite transactional inline projection hooks" - {
    "Scenario: Multiple inline projection hooks execute in order and commit atomically" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- createBalanceTables(db)
          capturedEventsRef <- AtomicRef.init[Chunk[StoredEvent[Payload]]](Chunk.empty)
          hookA = balanceProjection()
          hookB = SqliteInlineProjection { (tx, events) =>
            val stream = events(0).streamId
            for
              _ <- capturedEventsRef.set(events)
              rowOpt <- tx.queryOne(
                "SELECT balance FROM account_balances WHERE stream_id = ?",
                Chunk(SqliteValue.Text(stream.value))
              )
              seen <- rowOpt match
                case Maybe.Present(r) =>
                  Abort.run[SqlException](r.decode[Long](0)).map {
                    case Result.Success(v)   => v
                    case Result.Failure(err) =>
                      Abort.fail(EventStoreError.StorageError(err.message))
                    case Result.Panic(err) => Abort.panic(err)
                  }
                case Maybe.Absent =>
                  Abort.fail(EventStoreError.StorageError("missing balance in hookB"))
              _ <- tx.execute(
                "INSERT INTO audit_observations (stream_id, seen_balance) VALUES (?, ?)",
                Chunk(SqliteValue.Text(stream.value), SqliteValue.Integer(seen))
              )
            yield ()
          }
          // Verify all three factory forms compile and withInlineProjection is immutable
          bareStore = db.eventStore
          emptyParensStore = db.eventStore()
          storeWithHooks = db.eventStore(Chunk(hookA)).withInlineProjection(hookB)
          stream = mustStreamId("account-42")
          appendRes <- storeWithHooks.append(
            stream,
            ExpectedVersion.NoStream,
            Chunk(amountEvent("e-open-1", 500), amountEvent("e-open-2", 250))
          )
          capturedEvents <- capturedEventsRef.get
          ver <- bareStore.streamVersion(stream)
          bal <- queryBalance(db, stream)
          auditRow <- db.queryOne(
            "SELECT seen_balance FROM audit_observations WHERE stream_id = ?",
            Chunk(SqliteValue.Text(stream.value))
          )
          seenInAudit <- auditRow match
            case Maybe.Present(r) =>
              Abort.run[SqlException](r.decode[Long](0)).map {
                case Result.Success(v) => v
                case _                 => -1L
              }
            case Maybe.Absent => -1L: Long < Any
          // Appending via bareStore / emptyParensStore does NOT run storeWithHooks's hooks
          _ <- emptyParensStore.append(
            stream,
            ExpectedVersion.Exact(mustVersion(2)),
            Chunk(amountEvent("e-bare", 999))
          )
          balAfterBare <- queryBalance(db, stream)
        yield
          assert(capturedEvents == appendRes.recordedEvents)
          assert(capturedEvents.length == 2)
          assert(ver == Maybe.Present(mustVersion(2)))
          assert(bal == Maybe.Present(750L))
          assert(seenInAudit == 750L)
          assert(balAfterBare == Maybe.Present(750L))
      }
    }

    "Scenario: Failing second inline hook rolls back events and first hook writes atomically" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- createBalanceTables(db)
          escapedRef <- AtomicRef.init[Option[SqliteTransaction]](None)
          failingHook = SqliteInlineProjection { (tx, _) =>
            escapedRef
              .set(Some(tx))
              .andThen(Abort.fail(EventStoreError.StorageError("hook B failed intentionally")))
          }
          store = db.eventStore
            .withInlineProjection(balanceProjection())
            .withInlineProjection(failingHook)
          stream = mustStreamId("account-rollback")
          res <- Abort.run[EventStoreError] {
            store.append(stream, ExpectedVersion.NoStream, Chunk(amountEvent("e-rb", 750)))
          }
          escapedAfterAbort <- escapedRef.get.map {
            case Some(tx) => Abort.run[EventStoreError](tx.execute("SELECT 1"))
            case None     => Abort.fail(EventStoreError.StorageError("missing escaped tx"))
          }
          ver <- store.streamVersion(stream)
          bal <- queryBalance(db, stream)
        yield
          assert(res == Result.fail(EventStoreError.StorageError("hook B failed intentionally")))
          assert(escapedAfterAbort match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(ver == Maybe.empty)
          assert(bal == Maybe.empty)
      }
    }

    "Scenario: Panicking second inline hook rolls back events and first hook writes while preserving :memory: session and original panic" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(
            SqliteConfig.inMemory(clock.clock).withBusyTimeout(mustBusyTimeout(1234))
          )
          _ <- createBalanceTables(db)
          baseStore = db.eventStore.withInlineProjection(balanceProjection())
          preStream = mustStreamId("pre-existing")
          _ <- baseStore.append(
            preStream,
            ExpectedVersion.NoStream,
            Chunk(amountEvent("pre-1", 100))
          )
          escapedRef <- AtomicRef.init[Option[SqliteTransaction]](None)
          panickingHook = SqliteInlineProjection { (tx, _) =>
            escapedRef
              .set(Some(tx))
              .andThen(Abort.panic(new IllegalStateException("hook-b-panic")))
          }
          store = baseStore.withInlineProjection(panickingHook)
          stream = mustStreamId("account-panic")
          panicRes <- Abort.run[EventStoreError] {
            store.append(stream, ExpectedVersion.NoStream, Chunk(amountEvent("e-panic", 750)))
          }
          escapedAfterPanic <- escapedRef.get.map {
            case Some(tx) => Abort.run[EventStoreError](tx.query("SELECT 1"))
            case None     => Abort.fail(EventStoreError.StorageError("missing escaped tx"))
          }
          fk <- queryPragmaInt(db, "foreign_keys")
          bt <- queryPragmaInt(db, "busy_timeout")
          ver <- baseStore.streamVersion(stream)
          bal <- queryBalance(db, stream)
          preVer <- baseStore.streamVersion(preStream)
          preBal <- queryBalance(db, preStream)
        yield
          assert(panicRes match
            case Result.Panic(ex: IllegalStateException) => ex.getMessage == "hook-b-panic"
            case _                                       => false)
          assert(escapedAfterPanic match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(fk == 1)
          assert(bt == 1234)
          assert(ver == Maybe.empty)
          assert(bal == Maybe.empty)
          assert(preVer == Maybe.Present(mustVersion(1)))
          assert(preBal == Maybe.Present(100L))
      }
    }

    "Scenario: Concurrency conflict, empty batch, duplicates, InvalidStream, CodecError, and idempotent retries skip inline projection hooks" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- createBalanceTables(db)
          invocations <- AtomicInt.init(0)
          store = db.eventStore.withInlineProjection(balanceProjection(Some(invocations)))
          stream = mustStreamId("account-skip")
          otherStream = mustStreamId("account-other")
          accType = mustStreamType("account")
          ledType = mustStreamType("ledger")
          // 1. Valid initial append -> invocations = 1
          r1 <- store.append(
            stream,
            ExpectedVersion.NoStream,
            Chunk(amountEvent("skip-1", 200)),
            Maybe.Present(accType)
          )
          // 2. Conflicting NoStream
          conflictRes <- Abort.run[EventStoreError] {
            store.append(stream, ExpectedVersion.NoStream, Chunk(amountEvent("skip-conflict", 999)))
          }
          // 3. Matching empty batch & stale empty batch
          emptyOk <- store.append(stream, ExpectedVersion.Exact(mustVersion(1)), Chunk.empty)
          staleEmptyRes <- Abort.run[EventStoreError](
            store.append(stream, ExpectedVersion.NoStream, Chunk.empty)
          )
          // 4. Intra-batch duplicate
          intraDupRes <- Abort.run[EventStoreError] {
            store.append(
              otherStream,
              ExpectedVersion.NoStream,
              Chunk(amountEvent("dup", 1), amountEvent("dup", 2))
            )
          }
          // 5. Cross-stream duplicate (valid event before duplicate -> rolls back)
          crossDupRes <- Abort.run[EventStoreError] {
            store.append(
              otherStream,
              ExpectedVersion.NoStream,
              Chunk(amountEvent("ok-before-dup", 10), amountEvent("skip-1", 20))
            )
          }
          // 6. Same-stream duplicate at Exact(1)
          sameDupRes <- Abort.run[EventStoreError] {
            store.append(
              stream,
              ExpectedVersion.Exact(mustVersion(1)),
              Chunk(amountEvent("skip-1", 20))
            )
          }
          // 7. InvalidStream (StreamType mismatch)
          invalidStreamRes <- Abort.run[EventStoreError] {
            store.append(
              stream,
              ExpectedVersion.Exact(mustVersion(1)),
              Chunk(amountEvent("bad-type", 30)),
              Maybe.Present(ledType)
            )
          }
          // 8. CodecError (valid event before bad payload -> rolls back)
          badCodecEv = ProposedEvent(
            mustEventId("bad-codec"),
            mustEventType("Bad"),
            payload = Payload.Json(Structure.Value.Bytes(Span.from(Array[Byte](1))))
          )
          codecErrRes <- Abort.run[EventStoreError] {
            store.append(
              otherStream,
              ExpectedVersion.NoStream,
              Chunk(amountEvent("ok-before-codec", 10), badCodecEv)
            )
          }
          // 9. Idempotent retry on NoStream after advancing clock
          _ <- clock.advance(10_000L)
          retryNoStream <- store.append(
            stream,
            ExpectedVersion.NoStream,
            Chunk(amountEvent("skip-1", 200)),
            Maybe.Present(accType)
          )
          // 10. Second valid batch + Exact(1) retry after advancing clock -> invocations = 2
          r2 <- store.append(
            stream,
            ExpectedVersion.Exact(mustVersion(1)),
            Chunk(amountEvent("skip-2", 300)),
            Maybe.Present(accType)
          )
          _ <- clock.advance(10_000L)
          retryExact <- store.append(
            stream,
            ExpectedVersion.Exact(mustVersion(1)),
            Chunk(amountEvent("skip-2", 300)),
            Maybe.Present(accType)
          )
          count <- invocations.get
          bal <- queryBalance(db, stream)
          otherVer <- store.streamVersion(otherStream)
        yield
          assert(conflictRes match
            case Result.Failure(EventStoreError.ConcurrencyConflict(s, _, _)) => s == stream
            case _                                                            => false)
          assert(emptyOk.recordedEvents.isEmpty)
          assert(staleEmptyRes match
            case Result.Failure(EventStoreError.ConcurrencyConflict(s, _, _)) => s == stream
            case _                                                            => false)
          assert(intraDupRes match
            case Result.Failure(EventStoreError.DuplicateEventId(s, eid)) =>
              s == otherStream && eid == mustEventId("dup")
            case _ => false)
          assert(crossDupRes match
            case Result.Failure(EventStoreError.DuplicateEventId(s, eid)) =>
              s == otherStream && eid == mustEventId("skip-1")
            case _ => false)
          assert(sameDupRes match
            case Result.Failure(EventStoreError.DuplicateEventId(s, eid)) =>
              s == stream && eid == mustEventId("skip-1")
            case _ => false)
          assert(invalidStreamRes match
            case Result.Failure(EventStoreError.InvalidStream(s, _)) => s == stream
            case _                                                   => false)
          assert(codecErrRes match
            case Result.Failure(EventStoreError.CodecError(_)) => true
            case _                                             => false)
          assert(retryNoStream == r1)
          assert(retryExact == r2)
          assert(count == 2)
          assert(bal == Maybe.Present(500L))
          assert(otherVer == Maybe.empty)
      }
    }

    "Scenario: Escaped SqliteTransaction handle and background child fiber calls fail deterministically and drain cleanly" in {
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- createBalanceTables(db)
          escapedRef <- AtomicRef.init[Option[SqliteTransaction]](None)
          slotEntered <- Latch.init(1)
          allowSlotRelease <- Latch.init(1)
          hookBStarted <- AtomicRef.init(false)
          hookBSawChildRow <- AtomicRef.init(false)
          childFiberRef <- AtomicRef.init[Option[Fiber[Result[EventStoreError, Unit], Any]]](None)
          hookA = SqliteInlineProjection { (tx, _) =>
            for
              _ <- escapedRef.set(Some(tx))
              child <- Fiber.initUnscoped {
                Abort.run[EventStoreError] {
                  tx.withAdmittedSlot {
                    for
                      _ <- slotEntered.release
                      _ <- allowSlotRelease.await
                    yield ()
                  }
                }
              }
              _ <- childFiberRef.set(Some(child))
              // Wait until child has entered the admitted slot, then exit hookA immediately so
              // SqliteEventStore's Scope.ensure deterministically enters TxState.Draining(1, p).
              _ <- slotEntered.await
            yield ()
          }
          hookB = SqliteInlineProjection { (tx, _) =>
            for
              _ <- hookBStarted.set(true)
              _ <- tx.execute(
                "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                Chunk(SqliteValue.Text("after-drain"), SqliteValue.Integer(88L))
              )
              _ <- hookBSawChildRow.set(true)
            yield ()
          }
          store = db.eventStore(Chunk(hookA, hookB))
          appendFiber <- Fiber.initUnscoped {
            Abort.run[EventStoreError] {
              store.append(
                mustStreamId("account-escape"),
                ExpectedVersion.NoStream,
                Chunk(amountEvent("esc-1", 100))
              )
            }
          }
          _ <- slotEntered.await
          // Poll until revokeAndDrain transitions tx from Open(1) -> Draining(1, p), which rejects
          // any new tx.execute immediately with StorageError while hookB is still blocked.
          txDuringDrain <- escapedRef.get.map {
            case Some(tx) => tx
            case None     => Abort.fail(EventStoreError.StorageError("expected escaped tx"))
          }
          _ <-
            def waitUntilDraining(
                attemptsLeft: Int = 500
            ): Unit < (Async & Abort[EventStoreError]) =
              txDuringDrain.isDraining.map { draining =>
                if draining then (): Unit < (Async & Abort[EventStoreError])
                else if attemptsLeft <= 0 then
                  Abort.fail(EventStoreError.StorageError("timed out waiting for TxState.Draining"))
                else Async.sleep(2.millis).andThen(waitUntilDraining(attemptsLeft - 1))
              }
            waitUntilDraining()
          rejectedWhileDraining <- Abort.run[EventStoreError](txDuringDrain.execute("SELECT 1"))
          hookBStartedWhileDraining <- hookBStarted.get
          _ <- allowSlotRelease.release
          appendRes <- appendFiber.get
          childOpt <- childFiberRef.get
          childRes <- childOpt match
            case Some(cf) => cf.get
            case None     => Abort.fail(EventStoreError.StorageError("missing child fiber"))
          sawInB <- hookBSawChildRow.get
          afterDrainBal <- queryBalance(db, mustStreamId("after-drain"))
          escapedEx <- Abort.run[EventStoreError](txDuringDrain.execute("SELECT 1"))
          escapedQ <- Abort.run[EventStoreError](txDuringDrain.query("SELECT 1"))
          escapedQ1 <- Abort.run[EventStoreError](txDuringDrain.queryOne("SELECT 1"))
        yield
          assert(rejectedWhileDraining match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(!hookBStartedWhileDraining)
          assert(appendRes.isSuccess)
          assert(childRes == Result.succeed(()))
          assert(sawInB)
          assert(afterDrainBal == Maybe.Present(88L))
          assert(escapedEx match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(escapedQ match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(escapedQ1 match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
      }
    }

    "Scenario: Forbidden transaction-control SQL is rejected before reaching SQLite" in {
      val forbiddenStatements = List(
        "COMMIT",
        "\uFEFFCOMMIT",
        "END TRANSACTION",
        "ROLLBACK",
        "BEGIN IMMEDIATE",
        "SAVEPOINT sp1",
        "RELEASE sp1",
        "/* comment */ COMMIT",
        "-- line\nROLLBACK",
        "PRAGMA journal_mode = DELETE",
        "ATTACH DATABASE ':memory:' AS aux",
        "DETACH DATABASE aux",
        "VACUUM",
        "INSERT OR ROLLBACK INTO account_balances (stream_id, balance) VALUES ('a', 1)",
        "CREATE TABLE bad (id INTEGER PRIMARY KEY ON CONFLICT ROLLBACK)",
        "INSERT INTO account_balances (stream_id, balance) VALUES ('a', 1); COMMIT"
      )
      Scope.run {
        for
          clock <- FakeClock.init(startTs)
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(clock.clock))
          _ <- createBalanceTables(db)
          // 1. Propagated forbidden SQL rolls back both events and prior hook writes with StorageError
          results <-
            def testAll(
                idx: Int,
                rest: List[String],
                acc: List[Boolean]
            ): List[Boolean] < (Async & Abort[EventStoreError]) =
              rest match
                case Nil            => acc.reverse
                case badSql :: tail =>
                  val badHook = SqliteInlineProjection { (tx, _) =>
                    tx.execute(badSql).unit
                  }
                  val store = db.eventStore(Chunk(balanceProjection(), badHook))
                  val s = mustStreamId(s"forbid-$idx")
                  for
                    res <- Abort.run[EventStoreError] {
                      store.append(s, ExpectedVersion.NoStream, Chunk(amountEvent(s"fe-$idx", 50)))
                    }
                    ver <- store.streamVersion(s)
                    bal <- queryBalance(db, s)
                    isStorageErr = res match
                      case Result.Failure(EventStoreError.StorageError(_)) => true
                      case _                                               => false
                    ok = isStorageErr && ver == Maybe.empty && bal == Maybe.empty
                    next <- testAll(idx + 1, tail, ok :: acc)
                  yield next
            testAll(0, forbiddenStatements, Nil)
          // 2. tx.query and tx.queryOne also reject forbidden SQL with StorageError
          queryBadRes <- Abort.run[EventStoreError] {
            db.eventStore(Chunk(SqliteInlineProjection((tx, _) => tx.query("COMMIT").unit)))
              .append(
                mustStreamId("forbid-query"),
                ExpectedVersion.NoStream,
                Chunk(amountEvent("fq-1", 10))
              )
          }
          queryOneBadRes <- Abort.run[EventStoreError] {
            db.eventStore(Chunk(SqliteInlineProjection((tx, _) => tx.queryOne("ROLLBACK").unit)))
              .append(
                mustStreamId("forbid-query-one"),
                ExpectedVersion.NoStream,
                Chunk(amountEvent("fqo-1", 10))
              )
          }
          // 3. Caught forbidden COMMIT (and BOM-prefixed COMMIT) followed by INSERT + abort rolls
          //    back the INSERT, proving the rejected COMMIT never reached SQLite and left the
          //    enclosing transaction open.
          caughtRollbackHook = SqliteInlineProjection { (tx, _) =>
            for
              badRes <- Abort.run[EventStoreError](tx.execute("COMMIT"))
              bomBadRes <- Abort.run[EventStoreError](tx.execute("\uFEFFCOMMIT"))
              _ <- (badRes, bomBadRes) match
                case (
                      Result.Failure(EventStoreError.StorageError(_)),
                      Result.Failure(EventStoreError.StorageError(_))
                    ) =>
                  tx.execute(
                    "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                    Chunk(SqliteValue.Text("caught-rollback-proof"), SqliteValue.Integer(77L))
                  ).andThen(Abort.fail(EventStoreError.StorageError("prove-still-in-tx")))
                case _ =>
                  Abort.fail(EventStoreError.StorageError("COMMIT should have failed"))
            yield ()
          }
          caughtRollbackRes <- Abort.run[EventStoreError] {
            db.eventStore(Chunk(caughtRollbackHook))
              .append(
                mustStreamId("caught-rollback-proof"),
                ExpectedVersion.NoStream,
                Chunk(amountEvent("crp-1", 77))
              )
          }
          caughtRollbackBal <- queryBalance(db, mustStreamId("caught-rollback-proof"))
          // 4. Caught forbidden SQL followed by normal completion commits cleanly
          caughtCommitHook = SqliteInlineProjection { (tx, _) =>
            for
              badRes <- Abort.run[EventStoreError](tx.execute("COMMIT"))
              _ <- badRes match
                case Result.Failure(EventStoreError.StorageError(_)) =>
                  tx.execute(
                    "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                    Chunk(SqliteValue.Text("caught-ok"), SqliteValue.Integer(77L))
                  ).unit
                case _ =>
                  Abort.fail(EventStoreError.StorageError("COMMIT should have been rejected"))
            yield ()
          }
          _ <- db
            .eventStore(Chunk(caughtCommitHook))
            .append(
              mustStreamId("caught-ok"),
              ExpectedVersion.NoStream,
              Chunk(amountEvent("ce-1", 77))
            )
          caughtBal <- queryBalance(db, mustStreamId("caught-ok"))
        yield
          assert(results.forall(identity))
          assert(results.length == forbiddenStatements.length)
          assert(queryBadRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(queryOneBadRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(
            caughtRollbackRes == Result.fail(EventStoreError.StorageError("prove-still-in-tx"))
          )
          assert(caughtRollbackBal == Maybe.empty)
          assert(caughtBal == Maybe.Present(77L))
      }
    }

    "Scenario: Interrupted yielding hook revokes handle and rolls back before queued reader or close acquires the gate" in {
      for
        // Part 1: In-memory queued reader sees rolled-back state and preserved :memory: session + pragmas
        _ <- Scope.run {
          for
            clock <- FakeClock.init(startTs)
            db <- SqliteDatabase.scoped(
              SqliteConfig.inMemory(clock.clock).withBusyTimeout(mustBusyTimeout(1234))
            )
            _ <- createBalanceTables(db)
            preStream = mustStreamId("pre-interrupt")
            _ <- db
              .eventStore(Chunk(balanceProjection()))
              .append(
                preStream,
                ExpectedVersion.NoStream,
                Chunk(amountEvent("pre-i1", 250))
              )
            hookEntered <- Latch.init(1)
            neverRelease <- Latch.init(1)
            capturedTx <- AtomicRef.init[Option[SqliteTransaction]](None)
            slowHook = SqliteInlineProjection { (tx, _) =>
              for
                _ <- capturedTx.set(Some(tx))
                _ <- tx.execute(
                  "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                  Chunk(SqliteValue.Text("interrupted-stream"), SqliteValue.Integer(999L))
                )
                _ <- hookEntered.release
                _ <- neverRelease.await
              yield ()
            }
            store = db.eventStore(Chunk(slowHook))
            victimStream = mustStreamId("interrupted-stream")
            victimFiber <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                store.append(
                  victimStream,
                  ExpectedVersion.NoStream,
                  Chunk(amountEvent("vic-1", 999))
                )
              }
            }
            _ <- hookEntered.await
            readerFiber <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                for
                  evs <- db.eventStore.readStream(victimStream)
                  bal <- queryBalance(db, victimStream)
                yield (evs, bal)
              }
            }
            _ <- awaitWaiterCount(db, 1)
            _ <- victimFiber.interrupt
            _ <- victimFiber.getResult
            readerRes <- readerFiber.get
            fk <- queryPragmaInt(db, "foreign_keys")
            bt <- queryPragmaInt(db, "busy_timeout")
            preBal <- queryBalance(db, preStream)
            txOpt <- capturedTx.get
            escapedAfterInterrupt <- txOpt match
              case Some(tx) => Abort.run[EventStoreError](tx.execute("SELECT 1"))
              case None     => Abort.fail(EventStoreError.StorageError("missing tx"))
            nextOk <- db
              .eventStore(Chunk(balanceProjection()))
              .append(
                victimStream,
                ExpectedVersion.NoStream,
                Chunk(amountEvent("after-int-1", 123))
              )
            nextBal <- queryBalance(db, victimStream)
          yield
            assert(readerRes == Result.succeed((Chunk.empty, Maybe.empty)))
            assert(fk == 1)
            assert(bt == 1234)
            assert(preBal == Maybe.Present(250L))
            assert(escapedAfterInterrupt match
              case Result.Failure(EventStoreError.StorageError(_)) => true
              case _                                               => false)
            assert(nextOk.nextExpectedVersion == Maybe.Present(mustVersion(1)))
            assert(nextBal == Maybe.Present(123L))
        }
        // Part 2: Queued db.close during an interrupted yielding hook waits for rollback before closing
        _ <- withTempDir("eventing-sqlite-int-close-") { dir =>
          val dbPath = mustPath(SqliteTestFs.join(dir, "int-close.sqlite"))
          val preStream = mustStreamId("pre-close-int")
          val victimStream = mustStreamId("victim-close-int")
          for
            clock <- FakeClock.init(startTs)
            _ <- Scope.run {
              for
                db <- SqliteDatabase.scoped(
                  SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
                )
                _ <- createBalanceTables(db)
                _ <- db
                  .eventStore(Chunk(balanceProjection()))
                  .append(preStream, ExpectedVersion.NoStream, Chunk(amountEvent("pc-1", 300)))
                hookEntered <- Latch.init(1)
                neverRelease <- Latch.init(1)
                slowHook = SqliteInlineProjection { (tx, _) =>
                  for
                    _ <- tx.execute(
                      "INSERT INTO account_balances (stream_id, balance) VALUES (?, ?)",
                      Chunk(SqliteValue.Text(victimStream.value), SqliteValue.Integer(888L))
                    )
                    _ <- hookEntered.release
                    _ <- neverRelease.await
                  yield ()
                }
                victimFiber <- Fiber.initUnscoped {
                  Abort.run[EventStoreError] {
                    db.eventStore(Chunk(slowHook))
                      .append(
                        victimStream,
                        ExpectedVersion.NoStream,
                        Chunk(amountEvent("vc-1", 888))
                      )
                  }
                }
                _ <- hookEntered.await
                closeFiber <- Fiber.initUnscoped(db.close)
                _ <- awaitWaiterCount(db, 1)
                _ <- victimFiber.interrupt
                _ <- victimFiber.getResult
                _ <- closeFiber.get
              yield ()
            }
            reopened <- Scope.run {
              for
                db <- SqliteDatabase.scoped(
                  SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
                )
                preBal <- queryBalance(db, preStream)
                victimVer <- db.eventStore.streamVersion(victimStream)
                victimBal <- queryBalance(db, victimStream)
              yield (preBal, victimVer, victimBal)
            }
          yield
            assert(reopened._1 == Maybe.Present(300L))
            assert(reopened._2 == Maybe.empty)
            assert(reopened._3 == Maybe.empty)
        }
      yield ()
    }

    "Scenario: Inline projection updates commit atomically with events across file-backed WAL reopen" in {
      withTempDir("eventing-sqlite-inline-wal-") { dir =>
        val dbPath = mustPath(SqliteTestFs.join(dir, "inline-wal.sqlite"))
        val stream = mustStreamId("account-wal-42")
        for
          clock <- FakeClock.init(startTs)
          _ <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
              )
              _ <- createBalanceTables(db)
              store = db.eventStore(Chunk(balanceProjection()))
              _ <- store.append(stream, ExpectedVersion.NoStream, Chunk(amountEvent("iw-1", 500)))
            yield ()
          }
          reopened <- Scope.run {
            for
              db <- SqliteDatabase.scoped(
                SqliteConfig.file(dbPath, clock.clock, FileJournalMode.Wal)
              )
              ver <- db.eventStore.streamVersion(stream)
              bal <- queryBalance(db, stream)
            yield (ver, bal)
          }
        yield
          assert(reopened._1 == Maybe.Present(mustVersion(1)))
          assert(reopened._2 == Maybe.Present(500L))
      }
    }
  }
end SqliteInlineProjectionAcceptanceTest
