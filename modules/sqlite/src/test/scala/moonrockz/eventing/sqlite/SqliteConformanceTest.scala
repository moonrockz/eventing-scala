package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Result
import kyo.Scope
import kyo.Sync
import kyo.<
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Timestamp
import moonrockz.eventing.conformance.ConformanceAssert
import moonrockz.eventing.conformance.ConformanceChecks
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock

class SqliteConformanceTest extends EventStoreConformanceSuite:
  private val startTimestamp: Timestamp =
    Timestamp
      .parse(1_700_000_000_000L)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val inMemoryHarness
      : ConformanceHarness[SqliteEventStore, SqliteCheckpointStore, SqliteSnapshotStore] =
    ConformanceHarness(
      createFixture =
        for
          clock <- FakeClock.init(startTimestamp)
          db <- Abort
            .run[SqliteOpenError](SqliteDatabase.open(SqliteConfig.inMemory(clock.clock)))
            .map {
              case Result.Success(d)   => d
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.toString))
              case Result.Panic(err)   => Abort.panic(err)
            }
        yield ConformanceFixture(
          eventStore = db.eventStore,
          checkpointStore = db.checkpointStore,
          snapshotStore = db.snapshotStore,
          clock = clock,
          cleanup = db.close
        )
    )

  private def makeWalHarness(
      createdDirs: Option[AtomicRef[Chunk[String]]] = None,
      createdCounter: Option[AtomicInt] = None,
      cleanedCounter: Option[AtomicInt] = None
  ): ConformanceHarness[SqliteEventStore, SqliteCheckpointStore, SqliteSnapshotStore] =
    ConformanceHarness(
      createFixture =
        for
          _ <- createdCounter.fold((): Unit < Sync)(_.incrementAndGet.unit)
          dir <- Sync.defer(SqliteTestFs.createTempDir("eventing-sqlite-conf-"))
          _ <- Scope.ensure(Async.uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir))))
          _ <- createdDirs.fold((): Unit < Sync)(_.updateAndGet(_.append(dir)).unit)
          path <- Abort.get(
            SqliteFilePath
              .parse(SqliteTestFs.join(dir, "conformance.sqlite"))
              .mapFailure(e => EventStoreError.StorageError(e.toString))
          )
          clock <- FakeClock.init(startTimestamp)
          openRes <- Abort.run[SqliteOpenError](
            SqliteDatabase.open(SqliteConfig.file(path, clock.clock, FileJournalMode.Wal))
          )
          db <- (openRes match
            case Result.Success(d)   => d: SqliteDatabase < (Async & Abort[EventStoreError])
            case Result.Failure(err) =>
              Async
                .uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir)))
                .andThen(Abort.fail(EventStoreError.StorageError(err.toString)))
            case Result.Panic(err) =>
              Async
                .uninterruptible(Sync.defer(SqliteTestFs.deleteTree(dir)))
                .andThen(Abort.panic(err))
          )
        yield ConformanceFixture(
          eventStore = db.eventStore,
          checkpointStore = db.checkpointStore,
          snapshotStore = db.snapshotStore,
          clock = clock,
          cleanup = Async.uninterruptible {
            for
              _ <- db.close
              _ <- Sync.defer(SqliteTestFs.deleteTree(dir))
              _ <- cleanedCounter.fold((): Unit < Sync)(_.incrementAndGet.unit)
            yield ()
          }
        )
    )

  registerConformanceChecks("SqliteEventStore (in-memory) conformance", inMemoryHarness)
  registerConformanceChecks("SqliteEventStore (file-backed WAL) conformance", makeWalHarness())

  "SqliteEventStore aggregate conformance isolation" - {
    "runs all 7 checks with 7 fresh fixtures and 7 cleanups in in-memory mode" in {
      for
        created <- AtomicInt.init(0)
        cleaned <- AtomicInt.init(0)
        countingHarness = ConformanceHarness(
          createFixture =
            for
              _ <- created.incrementAndGet
              clock <- FakeClock.init(startTimestamp)
              db <- Abort
                .run[SqliteOpenError](SqliteDatabase.open(SqliteConfig.inMemory(clock.clock)))
                .map {
                  case Result.Success(d)   => d
                  case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.toString))
                  case Result.Panic(err)   => Abort.panic(err)
                }
            yield ConformanceFixture(
              eventStore = db.eventStore,
              checkpointStore = db.checkpointStore,
              snapshotStore = db.snapshotStore,
              clock = clock,
              cleanup = db.close.andThen(cleaned.incrementAndGet.unit)
            )
        )
        _ <-
          given ConformanceAssert = conformanceAssert
          ConformanceChecks.runAllConformanceChecks(countingHarness)
        totalCreated <- created.get
        totalCleaned <- cleaned.get
      yield
        assert(totalCreated == 7)
        assert(totalCleaned == 7)
    }

    "runs all 7 checks with 7 fresh WAL fixtures and leaves zero residual directories or WAL files" in {
      for
        created <- AtomicInt.init(0)
        cleaned <- AtomicInt.init(0)
        dirsRef <- AtomicRef.init(Chunk.empty[String])
        walHarness = makeWalHarness(
          createdDirs = Some(dirsRef),
          createdCounter = Some(created),
          cleanedCounter = Some(cleaned)
        )
        _ <-
          given ConformanceAssert = conformanceAssert
          ConformanceChecks.runAllConformanceChecks(walHarness)
        totalCreated <- created.get
        totalCleaned <- cleaned.get
        dirs <- dirsRef.get
        anyRemaining <- Sync.defer(dirs.exists(SqliteTestFs.exists))
      yield
        assert(totalCreated == 7)
        assert(totalCleaned == 7)
        assert(dirs.length == 7)
        assert(!anyRemaining)
    }
  }
end SqliteConformanceTest
