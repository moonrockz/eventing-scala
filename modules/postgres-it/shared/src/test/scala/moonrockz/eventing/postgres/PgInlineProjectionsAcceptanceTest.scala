package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Fiber
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.`<`
import kyo.millis
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamVersion

/** Port of all 8 Gherkin scenarios from `postgres_inline_projections.feature` against real
  * PostgreSQL.
  */
class PgInlineProjectionsAcceptanceTest extends Test:
  override def config: RunConfig = super.config.sequential

  private def createBalancesTable(
      env: PgTestSupport.IsolatedPg
  ): String < (Async & Abort[EventStoreError]) =
    val tbl = s"${env.schema.quoted}.account_balances"
    env.pool
      .executeSql(
        RawSql(
          s"""CREATE TABLE $tbl (
             |  account_id TEXT PRIMARY KEY,
             |  balance BIGINT NOT NULL,
             |  metadata JSONB NOT NULL DEFAULT '{}'::jsonb
             |)""".stripMargin
        )
      )
      .andThen(tbl)

  private def upsertBalance(
      tx: PgTx,
      table: String,
      accountId: String,
      delta: Long
  ): Unit < (Async & Abort[EventStoreError]) =
    val q = PgQuery
      .sql(s"INSERT INTO $table (account_id, balance) VALUES (")
      .param(PgParam.Text(accountId))
      .sql(", ")
      .param(PgParam.Int64(delta))
      .sql(") ON CONFLICT (account_id) DO UPDATE SET balance = ")
      .sql(s"$table.balance + EXCLUDED.balance")
    tx.execute(q).unit

  private def queryBalance(
      pool: PgPool,
      table: String,
      accountId: String
  ): Maybe[Long] < (Async & Abort[EventStoreError]) =
    val q = PgQuery
      .sql(s"SELECT balance FROM $table WHERE account_id = ")
      .param(PgParam.Text(accountId))
    pool.queryOne(q).flatMap {
      case Maybe.Absent       => (Maybe.empty: Maybe[Long] < (Async & Abort[EventStoreError]))
      case Maybe.Present(row) =>
        PgCodec.readRequiredLong(row, 0).flatMap(Abort.get).map(Maybe.Present(_))
    }

  private def queryBalanceInTx(
      tx: PgTx,
      table: String,
      accountId: String
  ): Maybe[Long] < (Async & Abort[EventStoreError]) =
    val q = PgQuery
      .sql(s"SELECT balance FROM $table WHERE account_id = ")
      .param(PgParam.Text(accountId))
    tx.queryOne(q).flatMap {
      case Maybe.Absent       => (Maybe.empty: Maybe[Long] < (Async & Abort[EventStoreError]))
      case Maybe.Present(row) =>
        PgCodec.readRequiredLong(row, 0).flatMap(Abort.get).map(Maybe.Present(_))
    }

  private def applyBatchDelta(
      tx: PgTx,
      table: String,
      events: Chunk[StoredEvent[Payload]]
  ): Unit < (Async & Abort[EventStoreError]) =
    def loop(idx: Int): Unit < (Async & Abort[EventStoreError]) =
      if idx >= events.length then ()
      else
        val ev = events(idx)
        upsertBalance(tx, table, ev.streamId.value, PgTestSupport.extractAmount(ev.data))
          .andThen(loop(idx + 1))
    loop(0)

  "PostgreSQL transactional inline projection hooks and typed PgTx handle" - {
    "Scenario: Single-transaction commit visibility for inline balance projection and deferred notification" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl1", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val stream = PgTestSupport.streamId("account-42")
          val timeout = PgTestSupport.must(DurationMillis.parse(5_000L))
          Scope.run {
            for
              tbl <- createBalancesTable(env)
              listener <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other             => throw new AssertionError(s"listener failed: $other")
                }
              _ <- Scope.ensure(listener.close)
              proj = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("balance-proj"))) {
                (tx, events) => applyBatchDelta(tx, tbl, events)
              }
              store = env.eventStore.withInlineProjection(proj)
              res <- store.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(
                  PgTestSupport.proposedJson("i1-1", "Deposited", 500L),
                  PgTestSupport.proposedJson("i1-2", "Deposited", 250L)
                )
              )
              ver <- store.streamVersion(stream)
              bal <- queryBalance(env.pool, tbl, "account-42")
              notif <- Abort.run[PgListenerError](listener.nextNotification(Maybe.Present(timeout)))
            yield
              assert(res.recordedEvents.length == 2)
              assert(ver == Maybe.Present(PgTestSupport.must(StreamVersion.parse(2L))))
              assert(bal == Maybe.Present(750L))
              notif match
                case Result.Success(NotificationPollResult.Received(n)) =>
                  assert(n.streamId == stream)
                  assert(n.eventCount == PgTestSupport.must(BatchSize.parse(2)))
                case other =>
                  assert(false, s"Expected deferred notification, got $other")
          }
        }
      }
    }

    "Scenario: Multiple inline projections execute in deterministic registration order inside one transaction" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl2") { env =>
          val stream = PgTestSupport.streamId("account-order")
          for
            tbl <- createBalancesTable(env)
            orderRef <- AtomicRef.init(Chunk.empty[String])
            seenCoordsA <- AtomicRef.init(Chunk.empty[(Long, Long)])
            observedBalInB <- AtomicRef.init[Maybe[Long]](Maybe.empty)
            projA = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("proj-a"))) {
              (tx, events) =>
                for
                  _ <- orderRef.updateAndGet(_.append("A"))
                  _ <- seenCoordsA.set(
                    events.map(e => (e.streamVersion.toLong, e.globalPosition.toLong))
                  )
                  _ <- applyBatchDelta(tx, tbl, events)
                yield ()
            }
            projB = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("proj-b"))) {
              (tx, _) =>
                for
                  _ <- orderRef.updateAndGet(_.append("B"))
                  seen <- queryBalanceInTx(tx, tbl, "account-order")
                  _ <- observedBalInB.set(seen)
                yield ()
            }
            store = env.eventStore.withInlineProjection(projA).withInlineProjection(projB)
            res <- store.append(
              stream,
              ExpectedVersion.NoStream,
              Chunk(
                PgTestSupport.proposedJson("i2-1", "Opened", 400L),
                PgTestSupport.proposedJson("i2-2", "Deposited", 200L)
              )
            )
            order <- orderRef.get
            coords <- seenCoordsA.get
            balInB <- observedBalInB.get
          yield
            assert(store.inlineProjectionNames.map(_.value) == Chunk("proj-a", "proj-b"))
            assert(order == Chunk("A", "B"))
            assert(
              coords == res.recordedEvents.map(e =>
                (e.streamVersion.toLong, e.globalPosition.toLong)
              )
            )
            assert(balInB == Maybe.Present(600L))
        }
      }
    }

    "Scenario: Failed second inline projection rolls back events, earlier writes, and deferred notification atomically" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl3", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val stream = PgTestSupport.streamId("account-rollback")
          val shortTimeout = PgTestSupport.must(DurationMillis.parse(200L))
          Scope.run {
            for
              tbl <- createBalancesTable(env)
              listener <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other             => throw new AssertionError(s"listener failed: $other")
                }
              _ <- Scope.ensure(listener.close)
              projA = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("proj-a"))) {
                (tx, events) => applyBatchDelta(tx, tbl, events)
              }
              projB = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("proj-b"))) {
                (_, _) => Abort.fail(EventStoreError.StorageError("second hook boom"))
              }
              store = env.eventStore.withInlineProjection(projA).withInlineProjection(projB)
              appendRes <- Abort.run[EventStoreError](
                store.append(
                  stream,
                  ExpectedVersion.NoStream,
                  Chunk(PgTestSupport.proposedJson("i3-1", "Opened", 900L))
                )
              )
              eventsAfter <- store.readStream(stream)
              balAfter <- queryBalance(env.pool, tbl, "account-rollback")
              notifAfter <- Abort.run[PgListenerError](
                listener.nextNotification(Maybe.Present(shortTimeout))
              )
            yield
              assert(appendRes match
                case Result.Failure(_: EventStoreError.StorageError) => true
                case _                                               => false)
              assert(eventsAfter.isEmpty)
              assert(balAfter.isEmpty)
              assert(notifAfter == Result.Success(NotificationPollResult.TimedOut))
          }
        }
      }
    }

    "Scenario: Concurrent first-append races with inline projections and with_transaction avoid SQLSTATE 25P02 errors" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl4") { env =>
          for
            tbl <- createBalancesTable(env)
            proj = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("race-bal"))) {
              (tx, events) => applyBatchDelta(tx, tbl, events)
            }
            store = env.eventStore.withInlineProjection(proj)
            // 1. NoStream race with inline projections: 1 wins, 1 gets ConcurrencyConflict (0 25P02).
            sNo = PgTestSupport.streamId("race-nostream")
            f1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.append(
                  sNo,
                  ExpectedVersion.NoStream,
                  Chunk(PgTestSupport.proposedJson("rn-1", "Dep", 100L))
                )
              )
            )
            f2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.append(
                  sNo,
                  ExpectedVersion.NoStream,
                  Chunk(PgTestSupport.proposedJson("rn-2", "Dep", 200L))
                )
              )
            )
            r1 <- f1.get
            r2 <- f2.get
            noWinners = List(r1, r2).count(_.isSuccess)
            noConflicts = List(r1, r2).count {
              case Result.Failure(_: EventStoreError.ConcurrencyConflict) => true
              case _                                                      => false
            }
            // 2. ExpectedVersion.Any race with inline projections: both commit consecutively, balance = 350.
            sAny = PgTestSupport.streamId("race-any")
            fa1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.append(
                  sAny,
                  ExpectedVersion.Any,
                  Chunk(PgTestSupport.proposedJson("ra-1", "Dep", 150L))
                )
              )
            )
            fa2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.append(
                  sAny,
                  ExpectedVersion.Any,
                  Chunk(PgTestSupport.proposedJson("ra-2", "Dep", 200L))
                )
              )
            )
            ra1 <- fa1.get
            ra2 <- fa2.get
            anyBal <- queryBalance(env.pool, tbl, "race-any")
            // 3. withTransaction NoStream race (loser catches ConcurrencyConflict and commits an
            //    unrelated outer write proving zero 25P02), plus withTransaction ExpectedVersion.Any race!
            sTxNo = PgTestSupport.streamId("race-tx-no")
            ft1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.withTransaction { tx =>
                  Abort
                    .run[EventStoreError](
                      tx.appendInTx(
                        sTxNo,
                        ExpectedVersion.NoStream,
                        Chunk(PgTestSupport.proposedJson("rtn-1", "Dep", 50L))
                      )
                    )
                    .flatMap {
                      case Result.Success(_) =>
                        ("won": String < (Async & Abort[EventStoreError]))
                      case Result.Failure(_: EventStoreError.ConcurrencyConflict) =>
                        upsertBalance(tx, tbl, "tx-nostream-loser-survived", 111L)
                          .andThen("conflict")
                      case Result.Failure(other) => Abort.fail(other)
                      case Result.Panic(err)     => Abort.panic(err)
                    }
                }
              )
            )
            ft2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.withTransaction { tx =>
                  Abort
                    .run[EventStoreError](
                      tx.appendInTx(
                        sTxNo,
                        ExpectedVersion.NoStream,
                        Chunk(PgTestSupport.proposedJson("rtn-2", "Dep", 60L))
                      )
                    )
                    .flatMap {
                      case Result.Success(_) =>
                        ("won": String < (Async & Abort[EventStoreError]))
                      case Result.Failure(_: EventStoreError.ConcurrencyConflict) =>
                        upsertBalance(tx, tbl, "tx-nostream-loser-survived", 111L)
                          .andThen("conflict")
                      case Result.Failure(other) => Abort.fail(other)
                      case Result.Panic(err)     => Abort.panic(err)
                    }
                }
              )
            )
            rt1 <- ft1.get
            rt2 <- ft2.get
            txNoOutcomes = List(rt1, rt2).collect { case Result.Success(s) => s }
            loserSurvivedBal <- queryBalance(env.pool, tbl, "tx-nostream-loser-survived")
            sTxAny = PgTestSupport.streamId("race-tx-any")
            fta1 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.withTransaction(tx =>
                  tx.appendInTx(
                    sTxAny,
                    ExpectedVersion.Any,
                    Chunk(PgTestSupport.proposedJson("rta-1", "Dep", 75L))
                  )
                )
              )
            )
            fta2 <- Fiber.initUnscoped(
              Abort.run[EventStoreError](
                store.withTransaction(tx =>
                  tx.appendInTx(
                    sTxAny,
                    ExpectedVersion.Any,
                    Chunk(PgTestSupport.proposedJson("rta-2", "Dep", 100L))
                  )
                )
              )
            )
            rta1 <- fta1.get
            rta2 <- fta2.get
            txAnyBal <- queryBalance(env.pool, tbl, "race-tx-any")
            // Caught DuplicateEventId inside withTransaction followed by unrelated outer write commits cleanly!
            _ <- store.withTransaction { tx =>
              for
                dupRes <- Abort.run[EventStoreError](
                  tx.appendInTx(
                    PgTestSupport.streamId("other-stream"),
                    ExpectedVersion.NoStream,
                    Chunk(PgTestSupport.proposedJson("ra-1", "Dep", 1L))
                  )
                )
                _ <- dupRes match
                  case Result.Failure(_: EventStoreError.DuplicateEventId) =>
                    upsertBalance(tx, tbl, "outer-survived", 777L)
                  case other =>
                    Abort.fail(
                      EventStoreError.StorageError(s"Expected DuplicateEventId, got $other")
                    )
              yield ()
            }
            survivedBal <- queryBalance(env.pool, tbl, "outer-survived")
          yield
            assert(noWinners == 1 && noConflicts == 1)
            assert(ra1.isSuccess && ra2.isSuccess)
            assert(anyBal == Maybe.Present(350L))
            assert(txNoOutcomes.sorted == List("conflict", "won"))
            assert(loserSurvivedBal == Maybe.Present(111L))
            assert(rta1.isSuccess && rta2.isSuccess)
            assert(txAnyBal == Maybe.Present(175L))
            assert(survivedBal == Maybe.Present(777L))
        }
      }
    }

    "Scenario: Idempotent append retry, empty batch, and conflict skip inline projections and notifications" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl5", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val stream = PgTestSupport.streamId("idem-skip")
          val waitTimeout = PgTestSupport.must(DurationMillis.parse(5_000L))
          val shortTimeout = PgTestSupport.must(DurationMillis.parse(200L))
          Scope.run {
            for
              tbl <- createBalancesTable(env)
              listener <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other             => throw new AssertionError(s"listener failed: $other")
                }
              _ <- Scope.ensure(listener.close)
              invocations <- AtomicInt.init(0)
              proj = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("counted-bal"))) {
                (tx, events) =>
                  invocations.incrementAndGet.andThen(applyBatchDelta(tx, tbl, events))
              }
              store = env.eventStore.withInlineProjection(proj)
              batch = Chunk(PgTestSupport.proposedJson("is-1", "Deposited", 500L))
              first <- store.append(stream, ExpectedVersion.NoStream, batch)
              retry <- store.append(stream, ExpectedVersion.NoStream, batch)
              empty <- store.append(stream, ExpectedVersion.Exact(StreamVersion.first), Chunk.empty)
              conflict <- Abort.run[EventStoreError](
                store.append(
                  stream,
                  ExpectedVersion.NoStream,
                  Chunk(PgTestSupport.proposedJson("is-conflict", "Deposited", 999L))
                )
              )
              count <- invocations.get
              bal <- queryBalance(env.pool, tbl, "idem-skip")
              n1 <- Abort.run[PgListenerError](
                listener.nextNotification(Maybe.Present(waitTimeout))
              )
              n2 <- Abort.run[PgListenerError](
                listener.nextNotification(Maybe.Present(shortTimeout))
              )
            yield
              assert(retry == first)
              assert(empty.recordedEvents.isEmpty)
              assert(conflict match
                case Result.Failure(_: EventStoreError.ConcurrencyConflict) => true
                case _                                                      => false)
              assert(count == 1)
              assert(bal == Maybe.Present(500L))
              assert(n1 match
                case Result.Success(NotificationPollResult.Received(n)) => n.streamId == stream
                case _                                                  => false)
              assert(n2 == Result.Success(NotificationPollResult.TimedOut))
          }
        }
      }
    }

    "Scenario: PgTx executes mixed positional bind parameters with JSONB existence operators safely" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl6") { env =>
          val stream = PgTestSupport.streamId("jsonb-ops")
          for
            tbl <- createBalancesTable(env)
            _ <- env.pool.executeSql(
              RawSql(
                s"""INSERT INTO $tbl (account_id, balance, metadata)
                   |VALUES ('jsonb-ops', 100, '{"tier":"gold","region":"us"}'::jsonb)""".stripMargin
              )
            )
            matchedCount <- AtomicInt.init(0)
            proj = PgInlineProjection(PgTestSupport.must(ProjectionName.parse("jsonb-proj"))) {
              (tx, events) =>
                val delta = PgTestSupport.extractAmount(events(0).data)
                for
                  updated <- tx.execute(
                    PgQuery
                      .sql(s"UPDATE $tbl SET balance = balance + ")
                      .param(PgParam.Int64(delta))
                      .sql(" WHERE account_id = ")
                      .param(PgParam.Text("jsonb-ops"))
                      .sql(" AND metadata ? ")
                      .param(PgParam.Text("tier"))
                  )
                  rows <- tx.queryPrepared(
                    RawSql(
                      s"SELECT balance FROM $tbl WHERE account_id = $$1 AND metadata ?| ARRAY[$$2, 'missing'] AND metadata ?& ARRAY[$$2, $$3]"
                    ).prepare,
                    Chunk(PgParam.Text("jsonb-ops"), PgParam.Text("tier"), PgParam.Text("region"))
                  )
                  _ <- matchedCount.set(updated.toInt + rows.length)
                yield ()
            }
            store = env.eventStore.withInlineProjection(proj)
            _ <- store.append(
              stream,
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("jb-1", "Deposited", 250L))
            )
            bal <- queryBalance(env.pool, tbl, "jsonb-ops")
            cnt <- matchedCount.get
          yield
            assert(bal == Maybe.Present(350L))
            assert(cnt == 2)
        }
      }
    }

    "Scenario: Durable catch-up handler commits and rolls back read model and checkpoint atomically via PgTx" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "inl7") { env =>
          val projName = PgTestSupport.must(ProjectionName.parse("durable-catchup"))
          val pos10 = PgTestSupport.must(GlobalPosition.parse(10L))
          val pos20 = PgTestSupport.must(GlobalPosition.parse(20L))
          for
            tbl <- createBalancesTable(env)
            // Batch 1 commits read model + checkpoint atomically.
            _ <- env.eventStore.withTransaction { tx =>
              for
                _ <- upsertBalance(tx, tbl, "acct-1", 400L)
                _ <- tx.saveCheckpoint(projName, pos10)
              yield ()
            }
            // Batch 2 updates both then aborts -> both roll back together!
            batch2Res <- Abort.run[EventStoreError] {
              env.eventStore.withTransaction { tx =>
                for
                  _ <- upsertBalance(tx, tbl, "acct-1", 999L)
                  _ <- tx.saveCheckpoint(projName, pos20)
                  _ <- Abort.fail(EventStoreError.StorageError("batch 2 aborted"))
                yield ()
              }
            }
            bal <- queryBalance(env.pool, tbl, "acct-1")
            cp <- env.checkpointStore.load(projName)
          yield
            assert(batch2Res.isFailure)
            assert(bal == Maybe.Present(400L))
            assert(cp == Maybe.Present(pos10))
        }
      }
    }

    "Scenario: Escaped PgTx handles are invalidated after apply, with_transaction, and mid-query cancellation" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(
          tag = "inl8",
          poolConfig = PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
        ) { env =>
          for
            tbl <- createBalancesTable(env)
            escapedFromHookRef <- AtomicRef.init[Option[PgTx]](None)
            captureProj = PgInlineProjection(
              PgTestSupport.must(ProjectionName.parse("capture-tx"))
            ) { (tx, _) =>
              escapedFromHookRef.set(Some(tx))
            }
            storeWithCapture = env.eventStore.withInlineProjection(captureProj)
            _ <- storeWithCapture.append(
              PgTestSupport.streamId("esc-1"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("e8-1", "Ev", 10L))
            )
            escapedHookTx <- escapedFromHookRef.get.map(
              _.getOrElse(throw new AssertionError("missing captured hook PgTx"))
            )
            hookAfterExit <- Abort.run[EventStoreError](
              escapedHookTx.query(PgQuery.sql("SELECT 1"))
            )
            // Escaped PgTx from withTransaction
            escapedOuterRef <- AtomicRef.init[Option[PgTx]](None)
            _ <- env.eventStore.withTransaction { tx =>
              escapedOuterRef.set(Some(tx)).andThen(upsertBalance(tx, tbl, "esc-outer", 1L))
            }
            escapedOuterTx <- escapedOuterRef.get.map(
              _.getOrElse(throw new AssertionError("missing captured outer PgTx"))
            )
            outerAfterExit <- Abort.run[EventStoreError](
              escapedOuterTx.query(PgQuery.sql("SELECT 1"))
            )
            // Recursive appendInTx inside an inline projection hook fails and rolls back atomically.
            recursiveProj = PgInlineProjection(
              PgTestSupport.must(ProjectionName.parse("rec-proj"))
            ) { (tx, _) =>
              tx.appendInTx(
                PgTestSupport.streamId("esc-recursive-child"),
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("e8-rec", "Ev", 1L))
              ).unit
            }
            recStore = env.eventStore.withInlineProjection(recursiveProj)
            recRes <- Abort.run[EventStoreError](
              recStore.append(
                PgTestSupport.streamId("esc-recursive-parent"),
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("e8-parent", "Ev", 50L))
              )
            )
            recParentEvents <- env.eventStore.readStream(
              PgTestSupport.streamId("esc-recursive-parent")
            )
            // Cancelling a slow withTransaction rolls back writes, invalidates PgTx, and leaks 0 pooled connections.
            enteredSlow <- Promise.init[Unit, Any]
            escapedCancelledRef <- AtomicRef.init[Option[PgTx]](None)
            slowFiber <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- escapedCancelledRef.set(Some(tx))
                    _ <- upsertBalance(tx, tbl, "cancelled-row", 888L)
                    _ <- enteredSlow.completeUnitDiscard
                    _ <- tx.query(PgQuery.sql("SELECT pg_sleep(5)"))
                  yield ()
                }
              }
            }
            _ <- enteredSlow.get
            _ <- Async.sleep(50.millis)
            _ <- slowFiber.interrupt
            _ <- slowFiber.getResult
            escapedCancelledTx <- escapedCancelledRef.get.map(
              _.getOrElse(throw new AssertionError("missing cancelled PgTx"))
            )
            cancelledTxRes <- Abort.run[EventStoreError](
              escapedCancelledTx.query(PgQuery.sql("SELECT 1"))
            )
            // Size-1 pool must still serve queries cleanly with zero leaked connection and rolled-back write!
            cancelledBal <- queryBalance(env.pool, tbl, "cancelled-row")
          yield
            assert(hookAfterExit match
              case Result.Failure(_: EventStoreError.StorageError) => true
              case _                                               => false)
            assert(outerAfterExit match
              case Result.Failure(_: EventStoreError.StorageError) => true
              case _                                               => false)
            assert(recRes match
              case Result.Failure(_: EventStoreError.StorageError) => true
              case _                                               => false)
            assert(recParentEvents.isEmpty)
            assert(cancelledTxRes match
              case Result.Failure(_: EventStoreError.StorageError) => true
              case _                                               => false)
            assert(cancelledBal.isEmpty)
        }
      }
    }
  }
end PgInlineProjectionsAcceptanceTest
