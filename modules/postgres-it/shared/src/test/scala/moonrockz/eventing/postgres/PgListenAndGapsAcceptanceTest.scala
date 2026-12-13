package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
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
import moonrockz.eventing.EncodedEvent
import moonrockz.eventing.EventCodec
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionHandler
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StreamVersion

/** Port of all 5 Gherkin scenarios from `postgres_listen_and_gaps.feature` against real PostgreSQL.
  */
class PgListenAndGapsAcceptanceTest extends Test:
  override def config: RunConfig = super.config.sequential

  private val rawPayloadCodec: EventCodec[Payload] =
    EventCodec.instance(
      encode = p =>
        Result.succeed(
          EncodedEvent(eventType = PgTestSupport.must(EventType.parse("Raw")), payload = p)
        ),
      decode = (_, p) => Result.succeed(p)
    )

  private def collectNotifications(
      listener: PgNotificationListener,
      count: Int,
      timeout: DurationMillis
  ): Chunk[EventNotification] < (Async & Abort[EventStoreError]) =
    def loop(
        remaining: Int,
        acc: List[EventNotification]
    ): Chunk[EventNotification] < (Async & Abort[EventStoreError]) =
      if remaining <= 0 then Chunk.from(acc.reverse)
      else
        Abort.run[PgListenerError](listener.nextNotification(Maybe.Present(timeout))).flatMap {
          case Result.Success(NotificationPollResult.Received(n)) =>
            loop(remaining - 1, n :: acc)
          case other =>
            Abort.fail(
              EventStoreError
                .StorageError(s"Expected notification (remaining=$remaining), got $other")
            )
        }
    loop(count, Nil)

  "PostgreSQL dedicated LISTEN/NOTIFY listener and sequence-gap-aware catch-up watermark" - {
    "Scenario: Dedicated notification listener delivers every committed notification under concurrent query-pool traffic" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "listen1", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val timeout = PgTestSupport.must(DurationMillis.parse(5_000L))
          Scope.run {
            for
              listener <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other => throw new AssertionError(s"listener connect failed: $other")
                }
              _ <- Scope.ensure(listener.close)
              poolPidRow <- env.pool.queryOne(PgQuery.sql("SELECT pg_backend_pid()"))
              poolPid <- poolPidRow match
                case Maybe.Present(r) => PgCodec.readRequiredInt(r, 0).flatMap(Abort.get)
                case Maybe.Absent     => Abort.fail(EventStoreError.StorageError("missing pid"))
              // Run 12 committed appends alongside concurrent query-pool traffic.
              trafficFiber <- Fiber.initUnscoped {
                def queryLoop(n: Int): Unit < (Async & Abort[EventStoreError]) =
                  if n <= 0 then ()
                  else env.pool.query(PgQuery.sql("SELECT 1")).andThen(queryLoop(n - 1))
                Abort.run[EventStoreError](queryLoop(12))
              }
              _ <-
                def appendLoop(idx: Int): Unit < (Async & Abort[EventStoreError]) =
                  if idx > 12 then ()
                  else
                    env.eventStore
                      .append(
                        streamId = PgTestSupport.streamId(s"listen-stream-$idx"),
                        expectedVersion = ExpectedVersion.NoStream,
                        events = Chunk(PgTestSupport.proposedJson(s"ln-$idx", "Tick", idx.toLong)),
                        streamType = Maybe.Present(PgTestSupport.streamType("ticker"))
                      )
                      .andThen(appendLoop(idx + 1))
                appendLoop(1)
              trafficRes <- trafficFiber.get
              received <- collectNotifications(listener, 12, timeout)
            yield
              assert(trafficRes.isSuccess)
              assert(listener.backendPid != poolPid)
              assert(received.length == 12)
              assert(
                received.map(_.streamId.value) == Chunk.from(
                  (1 to 12).map(i => s"listen-stream-$i")
                )
              )
              assert(received.map(_.lastGlobalPosition.toLong) == Chunk.from(1L to 12L))
              assert(received.forall(_.eventCount == BatchSize.first))
              assert(
                received.forall(_.streamType == Maybe.Present(PgTestSupport.streamType("ticker")))
              )
          }
        }
      }
    }

    "Scenario: Rolled-back appends emit no PostgreSQL notification" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "listen2", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val shortTimeout = PgTestSupport.must(DurationMillis.parse(200L))
          val waitTimeout = PgTestSupport.must(DurationMillis.parse(5_000L))
          val failingProj =
            PgInlineProjection(PgTestSupport.must(ProjectionName.parse("boom-proj"))) { (_, _) =>
              Abort.fail(EventStoreError.StorageError("intentional inline boom"))
            }
          val failingStore = env.eventStore.withInlineProjection(failingProj)
          val s1 = PgTestSupport.streamId("rb-notify-1")

          Scope.run {
            for
              listener <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other => throw new AssertionError(s"listener connect failed: $other")
                }
              _ <- Scope.ensure(listener.close)
              // 1. Conflict (Exact(1) on absent stream)
              r1 <- Abort.run[EventStoreError](
                env.eventStore.append(
                  s1,
                  ExpectedVersion.Exact(StreamVersion.first),
                  Chunk(PgTestSupport.proposedJson("rb-1", "Ev", 1L))
                )
              )
              // 2. Failed inline projection
              r2 <- Abort.run[EventStoreError](
                failingStore.append(
                  s1,
                  ExpectedVersion.NoStream,
                  Chunk(PgTestSupport.proposedJson("rb-2", "Ev", 2L))
                )
              )
              // 3. Rolled-back withTransaction
              r3 <- Abort.run[EventStoreError](
                env.eventStore.withTransaction { tx =>
                  tx.appendInTx(
                    s1,
                    ExpectedVersion.NoStream,
                    Chunk(PgTestSupport.proposedJson("rb-3", "Ev", 3L))
                  ).andThen(Abort.fail(EventStoreError.StorageError("abort outer tx")))
                }
              )
              // Confirm zero notifications arrived.
              idle <- Abort.run[PgListenerError](
                listener.nextNotification(Maybe.Present(shortTimeout))
              )
              // Subsequent committed append wakes the same listener cleanly.
              committed <- env.eventStore.append(
                s1,
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("rb-4", "Ev", 4L))
              )
              afterCommit <- Abort.run[PgListenerError](
                listener.nextNotification(Maybe.Present(waitTimeout))
              )
            yield
              assert(r1.isFailure)
              assert(r2.isFailure)
              assert(r3.isFailure)
              assert(idle == Result.Success(NotificationPollResult.TimedOut))
              afterCommit match
                case Result.Success(NotificationPollResult.Received(n)) =>
                  assert(n.streamId == s1)
                  assert(
                    n.lastGlobalPosition == committed.lastGlobalPosition.getOrElse(
                      GlobalPosition.first
                    )
                  )
                case other =>
                  assert(false, s"Expected Received notification after commit, got $other")
          }
        }
      }
    }

    "Scenario: Notification listener supports clean TimedOut, concurrent Closed, and external cancellation shutdown" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "listen3", withNotifyChannel = true) { env =>
          val channel = env.channel.getOrElse(throw new AssertionError("channel missing"))
          val idleTimeout = PgTestSupport.must(DurationMillis.parse(120L))
          val waitTimeout = PgTestSupport.must(DurationMillis.parse(5_000L))
          val stream = PgTestSupport.streamId("ctrl-1")

          Scope.run {
            for
              l1 <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other             => throw new AssertionError(s"connect failed: $other")
                }
              _ <- Scope.ensure(l1.close)
              // 1. Idle timeout leaves dedicated connection usable for later notifications.
              timedOut <- Abort.run[PgListenerError](
                l1.nextNotification(Maybe.Present(idleTimeout))
              )
              _ <- env.eventStore.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("c-1", "Ev", 10L))
              )
              afterTimeout <- Abort.run[PgListenerError](
                l1.nextNotification(Maybe.Present(waitTimeout))
              )
              // 2. Concurrent close unblocks active wait promptly with Closed.
              waiterFiber <- Fiber.initUnscoped(
                Abort.run[PgListenerError](l1.nextNotification(Maybe.empty))
              )
              _ <- Async.sleep(50.millis)
              _ <- l1.close
              closedRes <- waiterFiber.get
              // 3. External cancellation of active wait frees waitingFlag (no stuck ConcurrentWait)
              //    and close releases the dedicated backend session immediately in pg_stat_activity.
              l2 <- Abort
                .run[PgListenerError](PgNotificationListener.connect(env.connConfig, channel))
                .map {
                  case Result.Success(l) => l
                  case other             => throw new AssertionError(s"connect l2 failed: $other")
                }
              _ <- Scope.ensure(l2.close)
              l2Pid = l2.backendPid
              cancelFiber <- Fiber.initUnscoped(
                Abort.run[PgListenerError](l2.nextNotification(Maybe.empty))
              )
              _ <- Async.sleep(50.millis)
              _ <- cancelFiber.interrupt
              _ <- cancelFiber.getResult
              // Verify waitingFlag was released on cancellation (no ConcurrentWait error).
              afterCancelPoll <- Abort.run[PgListenerError](
                l2.nextNotification(Maybe.Present(PgTestSupport.must(DurationMillis.parse(50L))))
              )
              _ <- l2.close
              l2Closed <- l2.isClosed
              backendGone <- PgTestSupport.waitUntil() {
                env.pool
                  .queryOne(
                    PgQuery
                      .sql("SELECT 1 FROM pg_stat_activity WHERE pid = ")
                      .param(PgParam.Int32(l2Pid))
                  )
                  .map(_.isEmpty)
              }
            yield
              assert(timedOut == Result.Success(NotificationPollResult.TimedOut))
              assert(afterTimeout match
                case Result.Success(NotificationPollResult.Received(n)) => n.streamId == stream
                case _                                                  => false)
              assert(closedRes == Result.Success(NotificationPollResult.Closed))
              assert(afterCancelPoll == Result.Success(NotificationPollResult.TimedOut))
              assert(l2Closed)
              assert(backendGone)
          }
        }
      }
    }

    "Scenario: Delayed concurrent BIGSERIAL commit exceeding stall warning threshold is delivered in strict order" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "gapcommit") { env =>
          val proj = PgTestSupport.must(ProjectionName.parse("gap-commit-proj"))
          val policy = GapPolicy(
            stallWarningThreshold = PgTestSupport.must(DurationMillis.parse(1_000L))
          )
          for
            // Commit seq_id 1 first.
            _ <- env.eventStore.append(
              PgTestSupport.streamId("g-1"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("gc-1", "Ev", 1L))
            )
            delivered <- AtomicRef.init(Chunk.empty[Long])
            catchUp <- GapAwareCatchUp.init(
              store = env.eventStore,
              checkpoints = env.checkpointStore,
              projectionName = proj,
              batchSize = PgTestSupport.must(BatchSize.parse(16)),
              codec = rawPayloadCodec,
              handler = ProjectionHandler[Payload](batch =>
                delivered.updateAndGet(_ ++ batch.map(_.globalPosition.toLong)).unit
              ),
              policy = policy
            )
            s1 <- catchUp.catchUpOnce
            // Writer A starts tx and allocates seq_id 2, then waits for commitGate.
            aInserted <- Promise.init[Unit, Any]
            commitGate <- Promise.init[Unit, Any]
            writerA <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- tx.appendInTx(
                      PgTestSupport.streamId("g-2"),
                      ExpectedVersion.NoStream,
                      Chunk(PgTestSupport.proposedJson("gc-2", "Ev", 2L))
                    )
                    _ <- aInserted.completeUnitDiscard
                    _ <- commitGate.get
                  yield ()
                }
              }
            }
            _ <- aInserted.get
            // Writer B commits seq_id 3 while Writer A is still open.
            _ <- env.eventStore.append(
              PgTestSupport.streamId("g-3"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("gc-3", "Ev", 3L))
            )
            // Poll 1: observes seq_id 3 with gap at 2 -> HoldingGap, checkpoint stays 1.
            s2 <- catchUp.catchUpOnce
            // Advance fake clock past stallWarningThreshold -> WaitingForActiveWriters, still holds 1!
            _ <- PgTestSupport.advanceClock(env.clock, 5_000L)
            s3 <- catchUp.catchUpOnce
            // Let Writer A commit seq_id 2 -> next poll delivers [2, 3] in strict order!
            _ <- commitGate.completeUnitDiscard
            writerARes <- writerA.get
            s4 <- catchUp.catchUpAll
            allPos <- delivered.get
            savedCp <- env.checkpointStore.load(proj)
          yield
            assert(writerARes.isSuccess)
            assert(s1.status == CatchUpStatus.CaughtUp)
            assert(s1.lastCheckpoint == Maybe.Present(GlobalPosition.first))
            s2.status match
              case CatchUpStatus.HoldingGap(_) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.WaitingForActiveWriters(_, _) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected HoldingGap, got $other")
            assert(s2.lastCheckpoint == Maybe.Present(GlobalPosition.first))
            s3.status match
              case CatchUpStatus.WaitingForActiveWriters(_, _) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.HoldingGap(_) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected WaitingForActiveWriters, got $other")
            assert(s3.lastCheckpoint == Maybe.Present(GlobalPosition.first))
            assert(s4.status == CatchUpStatus.CaughtUp)
            assert(allPos == Chunk(1L, 2L, 3L))
            assert(savedCp == Maybe.Present(PgTestSupport.must(GlobalPosition.parse(3L))))
        }
      }
    }

    "Scenario: Permanent rolled-back BIGSERIAL gap advances only after pg_snapshot_xmin proves transaction completion" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "gaprb") { env =>
          val proj = PgTestSupport.must(ProjectionName.parse("gap-rb-proj"))
          val policy = GapPolicy(
            stallWarningThreshold = PgTestSupport.must(DurationMillis.parse(1_000L))
          )
          for
            _ <- env.eventStore.append(
              PgTestSupport.streamId("gr-1"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("gr-1", "Ev", 1L))
            )
            delivered <- AtomicRef.init(Chunk.empty[Long])
            catchUp <- GapAwareCatchUp.init(
              store = env.eventStore,
              checkpoints = env.checkpointStore,
              projectionName = proj,
              batchSize = PgTestSupport.must(BatchSize.parse(16)),
              codec = rawPayloadCodec,
              handler = ProjectionHandler[Payload](batch =>
                delivered.updateAndGet(_ ++ batch.map(_.globalPosition.toLong)).unit
              ),
              policy = policy
            )
            _ <- catchUp.catchUpOnce
            // Writer A allocates seq_id 2 and later rolls back.
            aInserted <- Promise.init[Unit, Any]
            rollbackGate <- Promise.init[Unit, Any]
            writerA <- Fiber.initUnscoped {
              Abort.run[EventStoreError] {
                env.eventStore.withTransaction { tx =>
                  for
                    _ <- tx.appendInTx(
                      PgTestSupport.streamId("gr-2"),
                      ExpectedVersion.NoStream,
                      Chunk(PgTestSupport.proposedJson("gr-2", "Ev", 2L))
                    )
                    _ <- aInserted.completeUnitDiscard
                    _ <- rollbackGate.get
                    _ <- Abort.fail(EventStoreError.StorageError("intentional rollback of seq 2"))
                  yield ()
                }
              }
            }
            _ <- aInserted.get
            _ <- env.eventStore.append(
              PgTestSupport.streamId("gr-3"),
              ExpectedVersion.NoStream,
              Chunk(PgTestSupport.proposedJson("gr-3", "Ev", 3L))
            )
            // While Writer A is active, catch-up holds checkpoint 1 even past stallWarningThreshold.
            sHold <- catchUp.catchUpOnce
            _ <- PgTestSupport.advanceClock(env.clock, 5_000L)
            sWait <- catchUp.catchUpOnce
            // Roll back Writer A and let pg_snapshot_xmin advance past fenceXid.
            _ <- rollbackGate.completeUnitDiscard
            writerARes <- writerA.get
            sSkip <- catchUp.catchUpOnce
            allPos <- delivered.get
            savedCp <- env.checkpointStore.load(proj)
          yield
            assert(writerARes.isFailure)
            sHold.status match
              case CatchUpStatus.HoldingGap(_) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.WaitingForActiveWriters(_, _) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected HoldingGap, got $other")
            sWait.status match
              case CatchUpStatus.WaitingForActiveWriters(_, _) => ()
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.HoldingGap(_) |
                  CatchUpStatus.AdvancedPastPermanentGap(_)) =>
                assert(false, s"Expected WaitingForActiveWriters, got $other")
            sSkip.status match
              case CatchUpStatus.AdvancedPastPermanentGap(skipped) =>
                assert(skipped.fromPosition == PgTestSupport.must(GlobalPosition.parse(2L)))
                assert(skipped.toPosition == PgTestSupport.must(GlobalPosition.parse(2L)))
                assert(skipped.skippedCount == 1L)
              case other @ (CatchUpStatus.CaughtUp | CatchUpStatus.HoldingGap(_) |
                  CatchUpStatus.WaitingForActiveWriters(_, _)) =>
                assert(false, s"Expected AdvancedPastPermanentGap, got $other")
            assert(allPos == Chunk(1L, 3L))
            assert(savedCp == Maybe.Present(PgTestSupport.must(GlobalPosition.parse(3L))))
        }
      }
    }
  }
end PgListenAndGapsAcceptanceTest
