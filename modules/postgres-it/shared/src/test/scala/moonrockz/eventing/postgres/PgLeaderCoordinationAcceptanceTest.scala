package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Fiber
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.BatchSize
import moonrockz.eventing.EncodedEvent
import moonrockz.eventing.EventCodec
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionHandler
import moonrockz.eventing.ProjectionName

/** Port of all 4 Gherkin scenarios from `postgres_leader_coordination.feature` plus `Long.MinValue`
  * advisory lock key verification against real PostgreSQL.
  */
class PgLeaderCoordinationAcceptanceTest extends Test:
  override def config: RunConfig = super.config.sequential

  private val rawPayloadCodec: EventCodec[Payload] =
    EventCodec.instance(
      encode = p =>
        Result.succeed(
          EncodedEvent(
            eventType = PgTestSupport.must(moonrockz.eventing.EventType.parse("Raw")),
            payload = p
          )
        ),
      decode = (_, p) => Result.succeed(p)
    )

  "PostgreSQL dedicated-session advisory lock leader coordination" - {
    "Scenario: Single-leader exclusivity grants leadership to exactly one contender on a dedicated session" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "lead1") { env =>
          val coordA = new PgLeaderCoordinator(env.connConfig)
          val coordB = new PgLeaderCoordinator(env.connConfig)
          val key1 = AdvisoryLockKey.forProjection(
            env.schema,
            PgTestSupport.must(ProjectionName.parse("proj-alpha"))
          )
          val key2 = AdvisoryLockKey.forProjection(
            env.schema,
            PgTestSupport.must(ProjectionName.parse("proj-beta"))
          )
          val minKey = AdvisoryLockKey(Long.MinValue)

          Scope.run {
            for
              poolPidRow <- env.pool.queryOne(PgQuery.sql("SELECT pg_backend_pid()"))
              poolPid <- poolPidRow match
                case Maybe.Present(r) => PgCodec.readRequiredInt(r, 0).flatMap(Abort.get)
                case Maybe.Absent     => Abort.fail(EventStoreError.StorageError("missing pid"))
              fa <- Fiber.initUnscoped(Abort.run[PgCoordinatorError](coordA.tryAcquire(key1)))
              fb <- Fiber.initUnscoped(Abort.run[PgCoordinatorError](coordB.tryAcquire(key1)))
              // Concurrent query-pool traffic while leadership contention runs.
              _ <- env.pool.query(PgQuery.sql("SELECT 1"))
              ra <- fa.get
              rb <- fb.get
              (winner, loser) = (ra, rb) match
                case (
                      Result.Success(LeaseAcquisition.Acquired(l)),
                      Result.Success(LeaseAcquisition.AlreadyHeld)
                    ) =>
                  (l, LeaseAcquisition.AlreadyHeld)
                case (
                      Result.Success(LeaseAcquisition.AlreadyHeld),
                      Result.Success(LeaseAcquisition.Acquired(l))
                    ) =>
                  (l, LeaseAcquisition.AlreadyHeld)
                case other =>
                  throw new AssertionError(s"Expected one Acquired and one AlreadyHeld, got $other")
              _ <- Scope.ensure(winner.close)
              otherAcq <- Abort.run[PgCoordinatorError](coordB.tryAcquire(key2)).map {
                case Result.Success(LeaseAcquisition.Acquired(l)) => l
                case other => throw new AssertionError(s"Expected second key Acquired, got $other")
              }
              _ <- Scope.ensure(otherAcq.close)
              // Verify Long.MinValue advisory lock key works cleanly end to end.
              minAcq <- Abort.run[PgCoordinatorError](coordA.tryAcquire(minKey)).map {
                case Result.Success(LeaseAcquisition.Acquired(l)) => l
                case other                                        =>
                  throw new AssertionError(s"Expected Long.MinValue key Acquired, got $other")
              }
              _ <- Scope.ensure(minAcq.close)
              minHeld <- Abort.run[PgCoordinatorError](minAcq.verifyHeld).map {
                case Result.Success(h) => h
                case other             => throw new AssertionError(s"verifyHeld failed: $other")
              }
            yield
              assert(loser == LeaseAcquisition.AlreadyHeld)
              assert(winner.backendPid != poolPid)
              assert(winner.backendPid != otherAcq.backendPid)
              assert(minHeld)
              assert(minAcq.lockKey == minKey)
          }
        }
      }
    }

    "Scenario: verify_held reports live leadership and post-release invalidation prevents lease reuse" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "lead2") { env =>
          val coord = new PgLeaderCoordinator(env.connConfig)
          val proj = PgTestSupport.must(ProjectionName.parse("proj-verify"))
          Scope.run {
            for
              lease <- Abort
                .run[PgCoordinatorError](
                  coord.tryAcquireForProjection(env.schema, proj)
                )
                .map {
                  case Result.Success(LeaseAcquisition.Acquired(l)) => l
                  case other => throw new AssertionError(s"Expected Acquired, got $other")
                }
              _ <- Scope.ensure(lease.close)
              heldBefore <- Abort.run[PgCoordinatorError](lease.verifyHeld).map {
                case Result.Success(v) => v
                case other             => throw new AssertionError(s"verifyHeld failed: $other")
              }
              releasedBefore <- lease.isReleased
              _ <- Abort.run[PgCoordinatorError](lease.release).map {
                case Result.Success(()) => ()
                case other              => throw new AssertionError(s"release failed: $other")
              }
              releasedAfter <- lease.isReleased
              heldAfter <- Abort.run[PgCoordinatorError](lease.verifyHeld).map {
                case Result.Success(v) => v
                case other             => throw new AssertionError(s"verifyHeld failed: $other")
              }
              secondRelease <- Abort.run[PgCoordinatorError](lease.release)
            yield
              assert(heldBefore)
              assert(!releasedBefore)
              assert(releasedAfter)
              assert(!heldAfter)
              assert(secondRelease == Result.Failure(PgCoordinatorError.LeaseAlreadyReleased))
          }
        }
      }
    }

    "Scenario: Clean release hands off leadership immediately to a standby coordinator" in {
      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "lead3") { env =>
          val leaderCoord = new PgLeaderCoordinator(env.connConfig)
          val standbyCoord = new PgLeaderCoordinator(env.connConfig)
          val proj = PgTestSupport.must(ProjectionName.parse("proj-handoff"))
          val stream = PgTestSupport.streamId("handoff-1")

          Scope.run {
            for
              leaderLease <- Abort
                .run[PgCoordinatorError](
                  leaderCoord.tryAcquireForProjection(env.schema, proj)
                )
                .map {
                  case Result.Success(LeaseAcquisition.Acquired(l)) => l
                  case other => throw new AssertionError(s"Expected leader Acquired, got $other")
                }
              _ <- Scope.ensure(leaderLease.close)
              standbyFirst <- Abort.run[PgCoordinatorError](
                standbyCoord.tryAcquireForProjection(env.schema, proj)
              )
              _ <- env.eventStore.append(
                stream,
                ExpectedVersion.NoStream,
                Chunk(PgTestSupport.proposedJson("h-1", "Deposited", 10L))
              )
              seenLeader <- kyo.AtomicRef.init(Chunk.empty[Long])
              leaderCatchUp <- GapAwareCatchUp.init(
                store = env.eventStore,
                checkpoints = env.checkpointStore,
                projectionName = proj,
                batchSize = PgTestSupport.must(BatchSize.parse(16)),
                codec = rawPayloadCodec,
                handler = ProjectionHandler[Payload](batch =>
                  seenLeader.updateAndGet(_ ++ batch.map(_.globalPosition.toLong)).unit
                )
              )
              s1 <- leaderCatchUp.catchUpAll
              _ <- Abort.run[PgCoordinatorError](leaderLease.release).map {
                case Result.Success(()) => ()
                case other              => throw new AssertionError(s"release failed: $other")
              }
              standbyLease <- Abort
                .run[PgCoordinatorError](
                  standbyCoord.tryAcquireForProjection(env.schema, proj)
                )
                .map {
                  case Result.Success(LeaseAcquisition.Acquired(l)) => l
                  case other => throw new AssertionError(s"Expected standby Acquired, got $other")
                }
              _ <- Scope.ensure(standbyLease.close)
              _ <- env.eventStore.append(
                stream,
                ExpectedVersion.Exact(moonrockz.eventing.StreamVersion.first),
                Chunk(PgTestSupport.proposedJson("h-2", "Deposited", 20L))
              )
              seenStandby <- kyo.AtomicRef.init(Chunk.empty[Long])
              standbyCatchUp <- GapAwareCatchUp.init(
                store = env.eventStore,
                checkpoints = env.checkpointStore,
                projectionName = proj,
                batchSize = PgTestSupport.must(BatchSize.parse(16)),
                codec = rawPayloadCodec,
                handler = ProjectionHandler[Payload](batch =>
                  seenStandby.updateAndGet(_ ++ batch.map(_.globalPosition.toLong)).unit
                )
              )
              s2 <- standbyCatchUp.catchUpAll
              lPos <- seenLeader.get
              stPos <- seenStandby.get
              savedCp <- env.checkpointStore.load(proj)
            yield
              assert(standbyFirst == Result.Success(LeaseAcquisition.AlreadyHeld))
              assert(s1.eventsProcessed == 1)
              assert(lPos == Chunk(1L))
              assert(s2.eventsProcessed == 1)
              assert(stPos == Chunk(2L))
              assert(savedCp == Maybe.Present(PgTestSupport.must(GlobalPosition.parse(2L))))
          }
        }
      }
    }

    "Scenario: Automatic failover releases the advisory lock after leader session disconnect or termination" in {
      def pollAcquire(
          coord: PgLeaderCoordinator,
          schema: PgSchemaName,
          proj: ProjectionName,
          attempts: Int = 120
      ): PgLeaderLease < (Async & Abort[EventStoreError]) =
        Abort.run[PgCoordinatorError](coord.tryAcquireForProjection(schema, proj)).flatMap {
          case Result.Success(LeaseAcquisition.Acquired(lease))             => lease
          case Result.Success(LeaseAcquisition.AlreadyHeld) if attempts > 1 =>
            Async.sleep(kyo.millis(25)).andThen(pollAcquire(coord, schema, proj, attempts - 1))
          case other =>
            Abort.fail(EventStoreError.StorageError(s"Failed to acquire failover lease: $other"))
        }

      PgTestSupport.expectOk {
        PgTestSupport.withIsolatedPg(tag = "lead4") { env =>
          val coord1 = new PgLeaderCoordinator(env.connConfig)
          val coord2 = new PgLeaderCoordinator(env.connConfig)
          val standby = new PgLeaderCoordinator(env.connConfig)
          val proj = PgTestSupport.must(ProjectionName.parse("proj-failover"))

          Scope.run {
            for
              leader1 <- Abort
                .run[PgCoordinatorError](
                  coord1.tryAcquireForProjection(env.schema, proj)
                )
                .map {
                  case Result.Success(LeaseAcquisition.Acquired(l)) => l
                  case other => throw new AssertionError(s"Expected leader1 Acquired, got $other")
                }
              _ <- Scope.ensure(leader1.close)
              // Client-side drop via close releases advisory lock without pg_advisory_unlock.
              _ <- leader1.close
              leader2 <- pollAcquire(coord2, env.schema, proj)
              _ <- Scope.ensure(leader2.close)
              // Terminate leader 2 server-side via pg_terminate_backend.
              _ <- env.pool.query(
                PgQuery
                  .sql("SELECT pg_terminate_backend(")
                  .param(PgParam.Int32(leader2.backendPid))
                  .sql(")")
              )
              standbyLease <- pollAcquire(standby, env.schema, proj)
              _ <- Scope.ensure(standbyLease.close)
              // Wait until leader2 observes its terminated session as lost, then verify LeaseAlreadyReleased.
              held2 <- leader2.verifyHeld
              rel2 <- Abort.run[PgCoordinatorError](leader2.release)
              standbyHeld <- standbyLease.verifyHeld
            yield
              assert(!held2)
              assert(rel2 == Result.Failure(PgCoordinatorError.LeaseAlreadyReleased))
              assert(standbyHeld)
          }
        }
      }
    }
  }
end PgLeaderCoordinationAcceptanceTest
