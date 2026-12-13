package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Result
import kyo.Scope
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.conformance.ConformanceAssert
import moonrockz.eventing.conformance.ConformanceChecks
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

/** Executes all 7 shared Wave B EventStore conformance checks and aggregate schema isolation
  * against a real PostgreSQL instance.
  */
class PgConformanceTest extends EventStoreConformanceSuite:
  override def config: kyo.test.RunConfig = super.config.sequential

  private def makeHarness(
      createdSchemas: Option[AtomicRef[Chunk[PgSchemaName]]] = None,
      createdCounter: Option[AtomicInt] = None,
      cleanedCounter: Option[AtomicInt] = None
  ): ConformanceHarness[PgEventStore, PgCheckpointStore, PgSnapshotStore] =
    ConformanceHarness(
      createFixture =
        val connCfg = PgTestSupport.connectionConfig()
        val poolCfg = PgTestSupport.must(PoolConfig.parse(minConnections = 1, maxConnections = 6))
        for
          _ <- createdCounter.fold((): Unit < Sync)(_.incrementAndGet.unit)
          schema <- PgTestSupport.nextSchemaName("conf")
          _ <- createdSchemas.fold((): Unit < Sync)(_.updateAndGet(_.append(schema)).unit)
          clock <- FakeClock.init(PgTestSupport.defaultStartTimestamp)
          storeCfg = PgStoreConfig(schema = schema, clock = clock.clock)
          handedOff <- AtomicBoolean.init(false)
          _ <- Scope.ensure {
            Async.uninterruptible {
              handedOff.get.flatMap { ok =>
                if ok then ((): Unit < Async)
                else PgTestSupport.dropSchemaIfExists(connCfg, schema).unit
              }
            }
          }
          pool <- Scope.acquireRelease(PgPool.open(connCfg, poolCfg))(p =>
            Async.uninterruptible {
              handedOff.get.flatMap { ok =>
                if ok then ((): Unit < Async) else p.close
              }
            }
          )
          store <- PgEventStore.open(pool, storeCfg)
          _ <- Async.uninterruptible(handedOff.set(true))
          checkpoints = PgCheckpointStore(pool, storeCfg)
          snapshots = PgSnapshotStore(pool, storeCfg)
        yield ConformanceFixture(
          eventStore = store,
          checkpointStore = checkpoints,
          snapshotStore = snapshots,
          clock = clock,
          cleanup = Async.uninterruptible {
            for
              _ <- pool.close
              dropRes <- PgTestSupport.dropSchemaIfExists(connCfg, schema)
              _ <- cleanedCounter.fold((): Unit < Sync)(_.incrementAndGet.unit)
              _ <- dropRes match
                case Result.Success(())  => ((): Unit < (Async & Abort[EventStoreError]))
                case Result.Failure(err) => Abort.fail(err)
                case Result.Panic(cause) => Abort.panic(cause)
            yield ()
          }
        )
    )

  registerConformanceChecks("PgEventStore (PostgreSQL) conformance", makeHarness())

  "PgEventStore aggregate conformance isolation" - {
    "runs all 7 checks with 7 fresh isolated schemas and leaves zero residual schemas" in {
      val connCfg = PgTestSupport.connectionConfig()
      PgTestSupport.expectOk {
        for
          created <- AtomicInt.init(0)
          cleaned <- AtomicInt.init(0)
          schemasRef <- AtomicRef.init(Chunk.empty[PgSchemaName])
          harness = makeHarness(
            createdSchemas = Some(schemasRef),
            createdCounter = Some(created),
            cleanedCounter = Some(cleaned)
          )
          _ <-
            given ConformanceAssert = conformanceAssert
            ConformanceChecks.runAllConformanceChecks(harness)
          totalCreated <- created.get
          totalCleaned <- cleaned.get
          schemas <- schemasRef.get
          remainingCount <- countExistingSchemas(connCfg, schemas)
        yield
          assert(totalCreated == 7)
          assert(totalCleaned == 7)
          assert(schemas.length == 7)
          assert(remainingCount == 0)
      }
    }
  }

  private def countExistingSchemas(
      connCfg: PgConnectionConfig,
      schemas: Chunk[PgSchemaName]
  ): Int < (Async & Abort[EventStoreError]) =
    def loop(idx: Int, acc: Int): Int < (Async & Abort[EventStoreError]) =
      if idx >= schemas.length then acc
      else
        PgTestSupport.schemaExists(connCfg, schemas(idx)).flatMap { exists =>
          loop(idx + 1, if exists then acc + 1 else acc)
        }
    loop(0, 0)
end PgConformanceTest
