package moonrockz.eventing.indexeddb

import java.util.concurrent.atomic.AtomicInteger
import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.Chunk
import kyo.Clock
import kyo.Fiber
import kyo.Instant
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.conformance.ConformanceFixture
import moonrockz.eventing.conformance.ConformanceHarness
import moonrockz.eventing.conformance.EventStoreConformanceSuite
import moonrockz.eventing.testing.FakeClock
import scala.scalajs.js as sjs

class FakeIdbConformanceTest extends EventStoreConformanceSuite:

  private val dbCounter = new AtomicInteger(0)

  private def mustDbName(s: String): IndexedDbName =
    IndexedDbName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new AssertionError(e.toString)

  private def mustStreamId(s: String): StreamId =
    StreamId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamType(s: String): StreamType =
    StreamType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventId(s: String): EventId =
    EventId.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustEventType(s: String): EventType =
    EventType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustContentType(s: String): ContentType =
    ContentType.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustGlobalPos(v: Long): GlobalPosition =
    GlobalPosition.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamVer(v: Long): StreamVersion =
    StreamVersion.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustProjName(s: String): ProjectionName =
    ProjectionName.parse(s).fold(e => throw new AssertionError(e.toString), identity)

  private def mustSchemaVer(v: Long): IndexedDbSchemaVersion =
    IndexedDbSchemaVersion.parse(v) match
      case Right(ok) => ok
      case Left(e)   => throw new AssertionError(e.toString)

  private val harness: ConformanceHarness[
    IndexedDbEventStore[BrowserIdbBackend],
    IndexedDbCheckpointStore[BrowserIdbBackend],
    IndexedDbSnapshotStore[BrowserIdbBackend]
  ] = ConformanceHarness {
    for
      fakeClock <- FakeClock.init(Timestamp.zero)
      env <- FakeIdbTestSupport.freshEnv
      nameStr <- Sync.defer(s"fake-idb-conf-${dbCounter.incrementAndGet()}")
      cfg <- Abort.get(
        IndexedDbConfig
          .parse(database = mustDbName(nameStr), clock = fakeClock.clock)
          .left
          .map(e => EventStoreError.StorageError(e.toString))
      )
      store <- IndexedDbStore
        .scoped(cfg, env)
        .handle(Abort.run[IndexedDbOpenError])
        .flatMap {
          case Result.Success(s)   => s
          case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.toString))
          case Result.Panic(err)   =>
            Abort.fail(EventStoreError.StorageError(Option(err.getMessage).getOrElse(err.toString)))
        }
    yield ConformanceFixture(
      eventStore = store.eventStore,
      checkpointStore = store.checkpointStore,
      snapshotStore = store.snapshotStore,
      clock = fakeClock,
      cleanup = store.close
    )
  }

  registerConformanceChecks("FakeIdbConformance", harness)

  "FakeIdb reopen durability, clocks, MoonBit v0.5.0 fixture interop, close lifecycle, and cancellation recovery" - {
    "persists canonical BigNum JSON, binary slices, metadata, checkpoints, and snapshots across close and reopen" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(
          Timestamp
            .parse(1_700_000_000_000L)
            .fold(e => throw new AssertionError(e.toString), identity)
        )
        cfg = IndexedDbConfig
          .parse(database = mustDbName("reopen-db"), clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        // Create a sub-slice of a larger byte array to confirm standalone Uint8Array copy
        backing = Chunk[Byte](97.toByte, 0x00.toByte, 0x7f.toByte, 0xff.toByte, 98.toByte)
        slice = backing.drop(1).take(3)
        bigJson = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "whole" -> Structure.Value.BigNum(BigDecimal(1)),
              "frac" -> Structure.Value.BigNum(BigDecimal("1.25"))
            )
          )
        )
        binPayload = Payload.Binary(slice, mustContentType("application/octet-stream"))
        meta = EventMetadata(
          correlationId = Maybe.Present(
            CorrelationId.parse("corr-r").fold(e => throw new AssertionError(e.toString), identity)
          ),
          causationId = Maybe.Present(
            CausationId.parse("caus-r").fold(e => throw new AssertionError(e.toString), identity)
          ),
          custom = Map("env" -> "browser")
        )
        s1 = mustStreamId("acct-reopen")
        batch = Chunk(
          ProposedEvent(
            mustEventId("r-1"),
            mustEventType("JsonEv"),
            payload = bigJson,
            metadata = meta
          ),
          ProposedEvent(mustEventId("r-2"), mustEventType("BinEv"), payload = binPayload)
        )
        firstAppend <- Scope.run {
          for
            store <- IndexedDbStore.scoped(cfg, env)
            res <- store.eventStore.append(
              s1,
              ExpectedVersion.NoStream,
              batch,
              Maybe.Present(mustStreamType("account"))
            )
            _ <- store.checkpointStore.save(mustProjName("ledger"), mustGlobalPos(Long.MaxValue))
            ts <- clock.now
            _ <- store.snapshotStore.save(
              Snapshot(s1, mustStreamVer(2L), SchemaVersion.first, binPayload, ts)
            )
          yield res
        }
        // Reopen the same database name on the same IDBFactory
        reopened <- Scope.run {
          for
            store <- IndexedDbStore.scoped(cfg, env)
            events <- store.eventStore.readStream(s1)
            retried <- store.eventStore.append(s1, ExpectedVersion.NoStream, batch)
            cp <- store.checkpointStore.load(mustProjName("ledger"))
            snap <- store.snapshotStore.load(s1)
          yield (events, retried, cp, snap)
        }
        (eventsAfter, retriedAfter, cpAfter, snapAfter) = reopened
      yield
        assert(eventsAfter == firstAppend.recordedEvents)
        assert(retriedAfter == firstAppend)
        assert(cpAfter == Maybe.Present(mustGlobalPos(Long.MaxValue)))
        assert(snapAfter.exists(_.payload == binPayload))
        assert(eventsAfter(1).data == binPayload)
        assert(eventsAfter(0).metadata == meta)
    }

    "opens and reads a valid MoonBit v0.5.0 format-1 database and enforces admitted clocks" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        // Seed a valid MoonBit v0.5.0 schema-format-1 database with one MoonBit-encoded event
        _ <- FakeIdbTestSupport.seedRawDb(env, "moonbit-v050-db", 1L) { (db, tx) =>
          val _ = db.createObjectStore("eventing_meta")
          val evStore =
            db.createObjectStore("eventing_events", sjs.Dynamic.literal(keyPath = "global_pos_key"))
          val _ = evStore.createIndex(
            "by_stream_version",
            sjs.Array("stream_id", "stream_version_key"),
            sjs.Dynamic.literal(unique = true)
          )
          val _ = evStore.createIndex("by_event_id", "event_id", sjs.Dynamic.literal(unique = true))
          val _ = evStore.createIndex(
            "by_stream_type_pos",
            sjs.Array("stream_type", "global_pos_key"),
            sjs.Dynamic.literal(unique = false)
          )
          val _ = db.createObjectStore("eventing_checkpoints")
          val _ = db.createObjectStore("eventing_snapshots")
          val _ = tx
            .objectStore("eventing_meta")
            .put(sjs.Dynamic.literal(schema_format_version = 1), "schema")
          val keyOne = BrowserIdbBackend.chunkToStandaloneUint8Array(
            IdbKeys.encodeInt64Key(1L).fold(e => throw new AssertionError(e.toString), identity)
          )
          val moonbitEvent = sjs.Dynamic.literal(
            global_pos_key = keyOne,
            global_position = "1",
            stream_id = "mb-stream",
            stream_type = "account",
            stream_version_key = keyOne,
            stream_version = "1",
            event_id = "mb-ev-1",
            event_type = "Deposited",
            schema_version = 1,
            recorded_at = "1700000000000",
            metadata = sjs.Dynamic.literal(
              correlation_id = "mb-corr",
              custom = sjs.Array(sjs.Array("src", "moonbit"))
            ),
            payload = sjs.Dynamic.literal(json = "{\"amount\":500}")
          )
          val _ = tx.objectStore("eventing_events").add(moonbitEvent)
        }
        ticks <- AtomicInt.init(0)
        countingClock = EventClock(
          ticks.incrementAndGet.flatMap(_ => EventClock.fromKyoClock.now)
        )
        cfg = IndexedDbConfig
          .parse(database = mustDbName("moonbit-v050-db"), clock = countingClock)
          .fold(e => throw new AssertionError(e.toString), identity)
        out <- Clock.withTimeControl { control =>
          for
            _ <- control.set(Instant.fromJava(java.time.Instant.ofEpochMilli(88_888L)))
            res <- Scope.run {
              for
                store <- IndexedDbStore.scoped(cfg, env)
                fromMoonbit <- store.eventStore.readAll()
                // Conflict must NOT tick the clock
                conflict <- Abort.run[EventStoreError](
                  store.eventStore.append(
                    mustStreamId("mb-stream"),
                    ExpectedVersion.NoStream,
                    Chunk(
                      ProposedEvent(
                        mustEventId("new-1"),
                        mustEventType("Ev"),
                        payload = Payload.Json(Structure.Value.Null)
                      )
                    )
                  )
                )
                ticksAfterConflict <- ticks.get
                // Admitted append ticks ONCE and sees scoped Kyo Clock 88_888L
                appended <- store.eventStore.append(
                  mustStreamId("mb-stream"),
                  ExpectedVersion.Exact(mustStreamVer(1L)),
                  Chunk(
                    ProposedEvent(
                      mustEventId("scala-ev-2"),
                      mustEventType("Withdrawn"),
                      payload = Payload.Json(Structure.Value.Integer(50L))
                    )
                  )
                )
                ticksAfterAppend <- ticks.get
              yield (fromMoonbit, conflict, ticksAfterConflict, appended, ticksAfterAppend)
            }
          yield res
        }
        (fromMoonbit, conflict, ticksAfterConflict, appended, ticksAfterAppend) = out
      yield
        assert(fromMoonbit.length == 1)
        assert(fromMoonbit(0).eventId == mustEventId("mb-ev-1"))
        assert(fromMoonbit(0).metadata.custom == Map("src" -> "moonbit"))
        assert(conflict match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(ticksAfterConflict == 0)
        assert(ticksAfterAppend == 1)
        assert(appended.recordedEvents(0).recordedAt.epochMillis == 88_888L)
        assert(appended.recordedEvents(0).globalPosition == mustGlobalPos(2L))
    }

    "supports panicking clocks only on admission, Explicit/VersionChange/Abnormal post-close rejection across all operations, and interrupted-append retry recovery" in {
      def assertAllOpsFailClosed(
          store: IndexedDbStore,
          expectedReason: IndexedDbCloseReason,
          ts: Timestamp
      ): Unit < Async =
        for
          closed <- store.isClosed
          reason <- store.closeReason
          _ <- store.close
          reasonAfterRepeat <- store.closeReason
          r1 <- Abort.run[EventStoreError](
            store.eventStore.append(
              mustStreamId("s-closed"),
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  mustEventId("c-ev"),
                  mustEventType("Ev"),
                  payload = Payload.Json(Structure.Value.Null)
                )
              )
            )
          )
          r2 <- Abort.run[EventStoreError](store.eventStore.readStream(mustStreamId("s-closed")))
          r3 <- Abort.run[EventStoreError](
            store.eventStore.readAll(
              ReadAllOptions(afterPosition = Maybe.Present(mustGlobalPos(Long.MaxValue)))
            )
          )
          r4 <- Abort.run[EventStoreError](store.eventStore.streamVersion(mustStreamId("s-closed")))
          r5 <- Abort.run[EventStoreError](store.checkpointStore.load(mustProjName("cp")))
          r6 <- Abort.run[EventStoreError](
            store.checkpointStore.save(mustProjName("cp"), mustGlobalPos(1L))
          )
          r7 <- Abort.run[EventStoreError](store.snapshotStore.load(mustStreamId("s-closed")))
          r8 <- Abort.run[EventStoreError](
            store.snapshotStore.save(
              Snapshot(
                mustStreamId("s-closed"),
                mustStreamVer(1L),
                SchemaVersion.first,
                Payload.Json(Structure.Value.Null),
                ts
              )
            )
          )
        yield
          assert(closed)
          assert(reason == Maybe.Present(expectedReason))
          assert(reasonAfterRepeat == Maybe.Present(expectedReason))
          Chunk(r1, r2, r3, r4, r5, r6, r7, r8).foreach { r =>
            assert(r match
              case Result.Failure(EventStoreError.StorageError(_)) => true
              case _                                               => false)
          }
          ()

      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        ts0 <- clock.now
        // 1. Panicking clock through IndexedDbStore.eventStore.append: skipped on empty/conflict,
        //    fails cleanly with StorageError on admitted append and rolls back atomically.
        panickingClock = EventClock(Sync.defer(throw new IllegalStateException("js-clock-boom")))
        cfgPanic = IndexedDbConfig
          .parse(database = mustDbName("panic-js-db"), clock = panickingClock)
          .fold(e => throw new AssertionError(e.toString), identity)
        panicChecks <- Scope.run {
          for
            ps <- IndexedDbStore.scoped(cfgPanic, env)
            emptyOk <- ps.eventStore.append(
              mustStreamId("p"),
              ExpectedVersion.NoStream,
              Chunk.empty
            )
            conflictOk <- Abort.run[EventStoreError](
              ps.eventStore.append(
                mustStreamId("p"),
                ExpectedVersion.StreamExists,
                Chunk(
                  ProposedEvent(
                    mustEventId("p-1"),
                    mustEventType("Ev"),
                    payload = Payload.Json(Structure.Value.Null)
                  )
                )
              )
            )
            admittedFail <- Abort.run[EventStoreError](
              ps.eventStore.append(
                mustStreamId("p"),
                ExpectedVersion.NoStream,
                Chunk(
                  ProposedEvent(
                    mustEventId("p-1"),
                    mustEventType("Ev"),
                    payload = Payload.Json(Structure.Value.Null)
                  )
                )
              )
            )
            afterPanic <- ps.eventStore.readAll()
          yield (emptyOk, conflictOk, admittedFail, afterPanic)
        }
        (emptyOk, conflictOk, admittedFail, afterPanic) = panicChecks
        // 2. Interrupted append followed by positional retry recovers deterministically
        cfg1 = IndexedDbConfig
          .parse(
            database = mustDbName("life-db"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(1L)
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        cfg2 = IndexedDbConfig
          .parse(
            database = mustDbName("life-db"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(2L)
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        store1 <- IndexedDbStore.open(cfg1, env)
        batch = Chunk(
          ProposedEvent(
            mustEventId("int-1"),
            mustEventType("Ev"),
            payload = Payload.Json(Structure.Value.Integer(1L))
          )
        )
        f <- Fiber.initUnscoped(
          store1.eventStore.append(mustStreamId("s-int"), ExpectedVersion.NoStream, batch)
        )
        _ <- f.interrupt
        recovered <- store1.eventStore.append(
          mustStreamId("s-int"),
          ExpectedVersion.NoStream,
          batch
        )
        allInt <- store1.eventStore.readStream(mustStreamId("s-int"))
        // 3. External versionchange closes store1 -> all 8 ops fail closed, first reason preserved
        store2 <- IndexedDbStore.open(cfg2, env)
        _ <- assertAllOpsFailClosed(store1, IndexedDbCloseReason.VersionChange, ts0)
        // 4. Explicit close on store2 -> all 8 ops fail closed, first reason preserved
        _ <- store2.close
        _ <- assertAllOpsFailClosed(store2, IndexedDbCloseReason.Explicit, ts0)
        // 5. Forced Abnormal close via deterministic synchronous req capture (zero timers)
        rawReqRef = new java.util.concurrent.atomic.AtomicReference[Option[sjs.Dynamic]](None)
        captureEnv = IdbEnvironment.fromDynamic(
          sjs.Dynamic.literal(
            open = (name: sjs.Any, ver: sjs.Any) =>
              val req = env.indexedDB.open(name, ver)
              rawReqRef.set(Some(req))
              req
            ,
            databases = () => env.indexedDB.databases()
          ),
          env.idbKeyRange
        )
        cfgAbn = IndexedDbConfig
          .parse(database = mustDbName("abn-db"), clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        storeAbn <- IndexedDbStore.open(cfgAbn, captureEnv)
        _ <- Sync.defer {
          rawReqRef.get().foreach { req =>
            val db = req.selectDynamic("result")
            if !BrowserIdbBackend.isNullOrUndefined(db) then
              val handler = db.selectDynamic("onclose")
              if sjs.typeOf(handler) == "function" then
                val _ = handler.asInstanceOf[sjs.Function1[sjs.Any, Unit]](sjs.Dynamic.literal())
          }
        }
        _ <- assertAllOpsFailClosed(storeAbn, IndexedDbCloseReason.Abnormal, ts0)
      yield
        assert(emptyOk.recordedEvents.isEmpty)
        assert(conflictOk match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(admittedFail match
          case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("js-clock-boom")
          case _                                                 => false)
        assert(afterPanic.isEmpty)
        assert(recovered.recordedEvents.length == 1)
        assert(allInt.length == 1)
    }
  }
end FakeIdbConformanceTest
