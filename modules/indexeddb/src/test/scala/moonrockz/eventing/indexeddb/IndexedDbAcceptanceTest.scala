package moonrockz.eventing.indexeddb

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock
import scala.scalajs.js as sjs

/** All 6 Gherkin acceptance scenarios for `eventing-indexeddb` executed against `fake-indexeddb`
  * 6.2.9 and Node.js W3C `BroadcastChannel`.
  */
class IndexedDbAcceptanceTest extends Test:

  private def mustDbName(s: String): IndexedDbName =
    IndexedDbName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new AssertionError(e.toString)

  private def mustStoreName(s: String): ObjectStoreName =
    ObjectStoreName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new AssertionError(e.toString)

  private def mustChannel(s: String): BroadcastChannelName =
    BroadcastChannelName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new AssertionError(e.toString)

  private def mustSchemaVer(v: Long): IndexedDbSchemaVersion =
    IndexedDbSchemaVersion.parse(v) match
      case Right(ok) => ok
      case Left(e)   => throw new AssertionError(e.toString)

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

  private def ev(id: String, amount: Long): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("Deposited"),
      payload = Payload.Json(Structure.Value.Integer(amount))
    )

  private def delayMs(ms: Int): Unit < Async =
    Async.fromFuture {
      val p = scala.concurrent.Promise[Unit]()
      val _ = sjs.Dynamic.global.setTimeout(() => p.trySuccess(()), ms)
      p.future
    }

  "IndexedDB Gherkin acceptance scenarios" - {
    "Scenario 1: Reopen durability preserves JSON/binary events, metadata, checkpoints, snapshots, and projections" in {
      val balStore = mustStoreName("account_balances")
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(
          Timestamp
            .parse(1_700_000_000_000L)
            .fold(e => throw new AssertionError(e.toString), identity)
        )
        cfg = IndexedDbConfig
          .parse(
            database = mustDbName("acc-reopen"),
            clock = clock.clock,
            projectionStores = Chunk(ProjectionStoreSpec(balStore))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        proj = IndexedDbInlineProjection(
          project = (_, _) =>
            Right(
              Chunk(
                IdbProjectionOp.Put(
                  balStore,
                  "acct-1",
                  IdbProjectionValue.Json(Structure.Value.Integer(500L))
                ),
                IdbProjectionOp.Put(
                  balStore,
                  "acct-bin",
                  IdbProjectionValue.Binary(Chunk(0x00.toByte, 0x7f.toByte, 0xff.toByte))
                )
              )
            )
        )
        meta = EventMetadata(
          correlationId = Maybe.Present(
            CorrelationId.parse("c-1").fold(e => throw new AssertionError(e.toString), identity)
          ),
          causationId = Maybe.Present(
            CausationId.parse("k-1").fold(e => throw new AssertionError(e.toString), identity)
          ),
          custom = Map("origin" -> "tab-a")
        )
        binBytes = Chunk(0x00.toByte, 0x01.toByte, 0xfe.toByte, 0xff.toByte)
        binPayload = Payload.Binary(binBytes, mustContentType("application/octet-stream"))
        s1 = mustStreamId("acct-1")
        written <- Scope.run {
          for
            base <- IndexedDbStore.scoped(cfg, env)
            store = base.withInlineProjection(proj)
            res <- store.eventStore.append(
              s1,
              ExpectedVersion.NoStream,
              Chunk(
                ProposedEvent(
                  mustEventId("r-json"),
                  mustEventType("Deposited"),
                  payload = Payload.Json(Structure.Value.Integer(500L)),
                  metadata = meta
                ),
                ProposedEvent(mustEventId("r-bin"), mustEventType("Receipt"), payload = binPayload)
              ),
              Maybe.Present(mustStreamType("account"))
            )
            _ <- store.checkpointStore.save(mustProjName("catchup"), mustGlobalPos(2L))
            ts <- clock.now
            _ <- store.snapshotStore.save(
              Snapshot(s1, mustStreamVer(2L), SchemaVersion.first, binPayload, ts)
            )
          yield res
        }
        reopened <- Scope.run {
          for
            store <- IndexedDbStore.scoped(cfg, env)
            evs <- store.eventStore.readStream(s1)
            cp <- store.checkpointStore.load(mustProjName("catchup"))
            snap <- store.snapshotStore.load(s1)
            pJson <- store.readProjection(balStore, "acct-1")
            pBin <- store.readProjection(balStore, "acct-bin")
          yield (evs, cp, snap, pJson, pBin)
        }
        (evsAfter, cpAfter, snapAfter, pJsonAfter, pBinAfter) = reopened
      yield
        assert(evsAfter == written.recordedEvents)
        assert(evsAfter(0).metadata == meta)
        assert(evsAfter(1).data == binPayload)
        assert(cpAfter == Maybe.Present(mustGlobalPos(2L)))
        assert(snapAfter.exists(_.payload == binPayload))
        assert(pJsonAfter == Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(500L))))
        assert(
          pBinAfter == Maybe.Present(
            IdbProjectionValue.Binary(Chunk(0x00.toByte, 0x7f.toByte, 0xff.toByte))
          )
        )
    }

    "Scenario 2: Open guards reject future schema_format_version, malformed metadata, drifted schemas, and all 8 open errors without modifying data" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        cfg1 = IndexedDbConfig
          .parse(
            database = mustDbName("acc-guards"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(1L)
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        // 1. Seed valid DB with one sentinel event
        _ <- Scope.run {
          for
            s <- IndexedDbStore.scoped(cfg1, env)
            _ <- s.eventStore.append(
              mustStreamId("sentinel"),
              ExpectedVersion.NoStream,
              Chunk(ev("sent-1", 42L))
            )
          yield ()
        }
        // 2. MissingProjectionStore on existing v1 DB
        cfgMissingProj = IndexedDbConfig
          .parse(
            database = mustDbName("acc-guards"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(1L),
            projectionStores = Chunk(ProjectionStoreSpec(mustStoreName("absent_proj")))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        missingProjErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfgMissingProj, env))
        // 3. Future schema_format_version = 2 -> UnsupportedSchemaVersion (no version bump, no store created)
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val req = env.indexedDB.open("acc-guards", 1.0)
          req.onsuccess = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val tx = db.transaction(sjs.Array("eventing_meta"), "readwrite")
            val _ = tx
              .objectStore("eventing_meta")
              .put(sjs.Dynamic.literal(schema_format_version = 2), "schema")
            tx.oncomplete = (_: sjs.Any) =>
              val _ = db.close()
              val _ = p.trySuccess(())
          p.future
        }
        cfg2 = IndexedDbConfig
          .parse(
            database = mustDbName("acc-guards"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(2L),
            projectionStores = Chunk(ProjectionStoreSpec(mustStoreName("never_created")))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        futureErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfg2, env))
        // 4. Malformed metadata (non-integer schema_format_version) -> StorageError
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val req = env.indexedDB.open("acc-guards", 1.0)
          req.onsuccess = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val tx = db.transaction(sjs.Array("eventing_meta"), "readwrite")
            val _ = tx
              .objectStore("eventing_meta")
              .put(sjs.Dynamic.literal(schema_format_version = "corrupt"), "schema")
            tx.oncomplete = (_: sjs.Any) =>
              val _ = db.close()
              val _ = p.trySuccess(())
          p.future
        }
        malformedErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfg1, env))
        // Restore schema_format_version = 1
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val req = env.indexedDB.open("acc-guards", 1.0)
          req.onsuccess = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val tx = db.transaction(sjs.Array("eventing_meta"), "readwrite")
            val _ = tx
              .objectStore("eventing_meta")
              .put(sjs.Dynamic.literal(schema_format_version = 1), "schema")
            tx.oncomplete = (_: sjs.Any) =>
              val _ = db.close()
              val _ = p.trySuccess(())
          p.future
        }
        // 5. Blocked when another connection holds v1 without closing on versionchange
        rawBlocker <- Async.fromFuture {
          val p = scala.concurrent.Promise[sjs.Dynamic]()
          val req = env.indexedDB.open("acc-guards", 1.0)
          req.onsuccess = (_: sjs.Any) =>
            val _ = p.trySuccess(req.selectDynamic("result"))
          p.future
        }
        cfgBlocked = IndexedDbConfig
          .parse(
            database = mustDbName("acc-guards"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(2L)
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        blockedErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfgBlocked, env))
        _ <- Sync.defer(rawBlocker.close())
        // 6. Verify version stayed 1, never_created was not created, and sentinel survived intact
        rawAfter <- FakeIdbTestSupport.openRawDb(env, "acc-guards")
        (rawDb, verAfter, storesAfter) = rawAfter
        _ <- Sync.defer(rawDb.close())
        sentinelAfter <- Scope.run {
          for
            s <- IndexedDbStore.scoped(cfg1, env)
            evs <- s.eventStore.readStream(mustStreamId("sentinel"))
          yield evs
        }
        // 7. Upgrade to v2 then open at v1 -> VersionTooLow
        _ <- Scope.run(IndexedDbStore.scoped(cfg2, env).unit)
        verTooLowErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfg1, env))
        // 8. Foreign non-eventing DB -> MissingEventingStores leaving foreign data intact
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val req = env.indexedDB.open("foreign-app-db", 1.0)
          req.onupgradeneeded = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val _ = db.createObjectStore("users")
          req.onsuccess = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val _ = db.close()
            val _ = p.trySuccess(())
          p.future
        }
        foreignCfg = IndexedDbConfig
          .parse(database = mustDbName("foreign-app-db"), clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        missingEventingErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(foreignCfg, env))
        // 9. Drifted internal schema (non-unique by_event_id) -> StorageError
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val req = env.indexedDB.open("drifted-db", 1.0)
          req.onupgradeneeded = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val tx = req.selectDynamic("transaction")
            val _ = db.createObjectStore("eventing_meta")
            val evs =
              db.createObjectStore(
                "eventing_events",
                sjs.Dynamic.literal(keyPath = "global_pos_key")
              )
            val _ = evs.createIndex(
              "by_stream_version",
              sjs.Array("stream_id", "stream_version_key"),
              sjs.Dynamic.literal(unique = true)
            )
            val _ = evs.createIndex("by_event_id", "event_id", sjs.Dynamic.literal(unique = false))
            val _ = evs.createIndex(
              "by_stream_type_pos",
              sjs.Array("stream_type", "global_pos_key"),
              sjs.Dynamic.literal(unique = false)
            )
            val _ = db.createObjectStore("eventing_checkpoints")
            val _ = db.createObjectStore("eventing_snapshots")
            val _ = tx
              .objectStore("eventing_meta")
              .put(sjs.Dynamic.literal(schema_format_version = 1), "schema")
          req.onsuccess = (_: sjs.Any) =>
            val db = req.selectDynamic("result")
            val _ = db.close()
            val _ = p.trySuccess(())
          p.future
        }
        driftedCfg = IndexedDbConfig
          .parse(database = mustDbName("drifted-db"), clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        driftedErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(driftedCfg, env))
        // 10. UpgradeAborted via synthetic AbortError from IDBFactory.open
        abortEnv = IdbEnvironment.fromDynamic(
          sjs.Dynamic.literal(
            open = (_: sjs.Any, _: sjs.Any) =>
              val req = sjs.Dynamic.literal()
              val _ = sjs.Dynamic.global.setTimeout(
                () =>
                  req.updateDynamic("error")(
                    sjs.Dynamic.literal(name = "AbortError", message = "synthetic upgrade abort")
                  )
                  val onerr = req.selectDynamic("onerror")
                  if sjs.typeOf(onerr) == "function" then
                    val _ = onerr(sjs.Dynamic.literal())
                ,
                0
              )
              req
          ),
          env.idbKeyRange
        )
        upgradeAbortedErr <- Abort.run[IndexedDbOpenError](IndexedDbStore.open(cfg1, abortEnv))
        // 11. Unavailable runtime
        unavailErr <- Abort.run[IndexedDbOpenError](
          IndexedDbStore.open(cfg1, IdbEnvironment.unavailable)
        )
      yield
        assert(
          missingProjErr == Result.fail(
            IndexedDbOpenError.MissingProjectionStore(mustStoreName("absent_proj"))
          )
        )
        assert(futureErr == Result.fail(IndexedDbOpenError.UnsupportedSchemaVersion(2, 1)))
        assert(malformedErr match
          case Result.Failure(IndexedDbOpenError.StorageError(_)) => true
          case _                                                  => false)
        assert(blockedErr match
          case Result.Failure(IndexedDbOpenError.Blocked(_)) => true
          case _                                             => false)
        assert(verAfter == 1L)
        assert(!storesAfter.contains("never_created"))
        assert(sentinelAfter.length == 1)
        assert(sentinelAfter(0).eventId == mustEventId("sent-1"))
        assert(verTooLowErr match
          case Result.Failure(IndexedDbOpenError.VersionTooLow(_, _)) => true
          case _                                                      => false)
        assert(missingEventingErr match
          case Result.Failure(IndexedDbOpenError.MissingEventingStores(_)) => true
          case _                                                           => false)
        assert(driftedErr match
          case Result.Failure(IndexedDbOpenError.StorageError(_)) => true
          case _                                                  => false)
        assert(upgradeAbortedErr match
          case Result.Failure(IndexedDbOpenError.UpgradeAborted(_)) => true
          case _                                                    => false)
        assert(unavailErr match
          case Result.Failure(IndexedDbOpenError.Unavailable(_)) => true
          case _                                                 => false)
    }

    "Scenario 3: Sequential Put/Delete inline projections commit atomically and rollback on errors or undeclared ops" in {
      val balStore = mustStoreName("account_balances")
      val sumStore = mustStoreName("account_summaries")
      val undeclaredStore = mustStoreName("ghost_store")
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        cfg = IndexedDbConfig
          .parse(
            database = mustDbName("acc-proj"),
            clock = clock.clock,
            projectionStores = Chunk(ProjectionStoreSpec(balStore), ProjectionStoreSpec(sumStore)),
            broadcastChannel = Maybe.Present(mustChannel("acc-proj-ch"))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        projA = IndexedDbInlineProjection(
          keysToRead = _ => Chunk(IdbProjectionKey(balStore, "acct-42")),
          project = (events, snap) =>
            val prev = snap.get(IdbProjectionKey(balStore, "acct-42")) match
              case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
              case _                                                                  => 0L
            val delta = events.foldLeft(0L) { (a, e) =>
              e.data match
                case Payload.Json(Structure.Value.Integer(n)) => a + n
                case _                                        => a
            }
            Right(
              Chunk(
                IdbProjectionOp.Put(
                  balStore,
                  "acct-42",
                  IdbProjectionValue.Json(Structure.Value.Integer(prev + delta))
                ),
                IdbProjectionOp.Delete(balStore, "temp-flag")
              )
            )
        )
        projB = IndexedDbInlineProjection(
          keysToRead = _ =>
            Chunk(IdbProjectionKey(balStore, "acct-42"), IdbProjectionKey(balStore, "temp-flag")),
          project = (_, snap) =>
            val bal = snap.get(IdbProjectionKey(balStore, "acct-42")) match
              case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
              case _                                                                  => -1L
            val deleted = snap.get(IdbProjectionKey(balStore, "temp-flag")).isEmpty
            if bal > 600L then
              Left(EventStoreError.InvalidStream(mustStreamId("acct-42"), "cap exceeded"))
            else
              Right(
                Chunk(
                  IdbProjectionOp.Put(
                    sumStore,
                    "acct-42",
                    IdbProjectionValue.Json(
                      Structure.Value.Record(
                        Chunk(
                          "doubled" -> Structure.Value.Integer(bal * 2L),
                          "deleted" -> Structure.Value.Bool(deleted)
                        )
                      )
                    )
                  )
                )
              )
        )
        localRollNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        remoteRollNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        res <- Scope.run {
          for
            base <- IndexedDbStore.scoped(cfg, env)
            observer <- IndexedDbStore.scoped(cfg, env)
            // Seed temp-flag via a one-off projection
            _ <- base
              .withInlineProjection(
                IndexedDbInlineProjection(project =
                  (_, _) =>
                    Right(
                      Chunk(
                        IdbProjectionOp.Put(
                          balStore,
                          "temp-flag",
                          IdbProjectionValue.Json(Structure.Value.Bool(true))
                        )
                      )
                    )
                )
              )
              .eventStore
              .append(mustStreamId("seed"), ExpectedVersion.NoStream, Chunk(ev("seed-1", 0L)))
            _ <- delayMs(20)
            // Subscribe AFTER seed so only committed acct-42 (1 notification) may arrive;
            // all 4 rolled-back appends below must produce ZERO local and ZERO broadcast notifications.
            _ <- base.subscribe(n => localRollNotifs.updateAndGet(_.append(n)).unit)
            _ <- observer.subscribe(n => remoteRollNotifs.updateAndGet(_.append(n)).unit)
            store = base.withInlineProjection(projA).withInlineProjection(projB)
            // Commit 500 -> succeeds, projB sees 500 and deleted temp-flag
            _ <- store.eventStore.append(
              mustStreamId("acct-42"),
              ExpectedVersion.NoStream,
              Chunk(ev("d-1", 200L), ev("d-2", 300L))
            )
            // Commit +200 -> exceeds cap 600 -> rolls back with exact InvalidStream
            capErr <- Abort.run[EventStoreError](
              store.eventStore.append(
                mustStreamId("acct-42"),
                ExpectedVersion.Exact(mustStreamVer(2L)),
                Chunk(ev("d-3", 200L))
              )
            )
            // Undeclared keysToRead / Put / Delete each roll back atomically
            uRead <- Abort.run[EventStoreError](
              base
                .withInlineProjection(projA)
                .withInlineProjection(
                  IndexedDbInlineProjection(
                    keysToRead = _ => Chunk(IdbProjectionKey(undeclaredStore, "x")),
                    project = (_, _) => Right(Chunk.empty)
                  )
                )
                .eventStore
                .append(
                  mustStreamId("acct-42"),
                  ExpectedVersion.Exact(mustStreamVer(2L)),
                  Chunk(ev("u-r", 10L))
                )
            )
            uPut <- Abort.run[EventStoreError](
              base
                .withInlineProjection(projA)
                .withInlineProjection(
                  IndexedDbInlineProjection(project =
                    (_, _) =>
                      Right(
                        Chunk(
                          IdbProjectionOp.Put(
                            undeclaredStore,
                            "x",
                            IdbProjectionValue.Json(Structure.Value.Null)
                          )
                        )
                      )
                  )
                )
                .eventStore
                .append(
                  mustStreamId("acct-42"),
                  ExpectedVersion.Exact(mustStreamVer(2L)),
                  Chunk(ev("u-p", 10L))
                )
            )
            uDel <- Abort.run[EventStoreError](
              base
                .withInlineProjection(projA)
                .withInlineProjection(
                  IndexedDbInlineProjection(project =
                    (_, _) => Right(Chunk(IdbProjectionOp.Delete(undeclaredStore, "x")))
                  )
                )
                .eventStore
                .append(
                  mustStreamId("acct-42"),
                  ExpectedVersion.Exact(mustStreamVer(2L)),
                  Chunk(ev("u-d", 10L))
                )
            )
            _ <- delayMs(30)
            bal <- store.readProjection(balStore, "acct-42")
            sum <- store.readProjection(sumStore, "acct-42")
            tempFlag <- store.readProjection(balStore, "temp-flag")
            ver <- store.eventStore.streamVersion(mustStreamId("acct-42"))
            lNotifs <- localRollNotifs.get
            rNotifs <- remoteRollNotifs.get
          yield (capErr, uRead, uPut, uDel, bal, sum, tempFlag, ver, lNotifs, rNotifs)
        }
        (capErr, uRead, uPut, uDel, bal, sum, tempFlag, ver, lNotifs, rNotifs) = res
      yield
        assert(
          capErr == Result.fail(
            EventStoreError.InvalidStream(mustStreamId("acct-42"), "cap exceeded")
          )
        )
        assert(uRead match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(uPut match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(uDel match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(bal == Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(500L))))
        assert(
          sum == Maybe.Present(
            IdbProjectionValue.Json(
              Structure.Value.Record(
                Chunk(
                  "doubled" -> Structure.Value.Integer(1000L),
                  "deleted" -> Structure.Value.Bool(true)
                )
              )
            )
          )
        )
        assert(tempFlag.isEmpty)
        assert(ver == Maybe.Present(mustStreamVer(2L)))
        assert(lNotifs.length == 1)
        assert(rNotifs.length == 1)
    }

    "Scenario 4: Retry, conflict, and empty batches invoke zero inline projection callbacks and zero notifications" in {
      val balStore = mustStoreName("account_balances")
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        cfg = IndexedDbConfig
          .parse(
            database = mustDbName("acc-once"),
            clock = clock.clock,
            projectionStores = Chunk(ProjectionStoreSpec(balStore)),
            broadcastChannel = Maybe.Present(mustChannel("acc-once-ch"))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        keysCalls = new java.util.concurrent.atomic.AtomicInteger(0)
        projCalls = new java.util.concurrent.atomic.AtomicInteger(0)
        proj = IndexedDbInlineProjection(
          keysToRead = _ =>
            val _ = keysCalls.incrementAndGet()
            Chunk(IdbProjectionKey(balStore, "acct"))
          ,
          project = (events, snap) =>
            val _ = projCalls.incrementAndGet()
            val cur = snap.get(IdbProjectionKey(balStore, "acct")) match
              case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
              case _                                                                  => 0L
            val add = events.foldLeft(0L) { (a, e) =>
              e.data match
                case Payload.Json(Structure.Value.Integer(n)) => a + n
                case _                                        => a
            }
            Right(
              Chunk(
                IdbProjectionOp.Put(
                  balStore,
                  "acct",
                  IdbProjectionValue.Json(Structure.Value.Integer(cur + add))
                )
              )
            )
        )
        notifsRef <- AtomicRef.init(Chunk.empty[CommitNotification])
        res <- Scope.run {
          for
            base <- IndexedDbStore.scoped(cfg, env)
            store = base.withInlineProjection(proj)
            _ <- store.subscribe(n => notifsRef.updateAndGet(_.append(n)).unit)
            batch = Chunk(ev("once-1", 200L), ev("once-2", 300L))
            s1 = mustStreamId("acct-once")
            r1 <- store.eventStore.append(s1, ExpectedVersion.NoStream, batch)
            rRetry <- store.eventStore.append(s1, ExpectedVersion.NoStream, batch)
            rConflict <- Abort.run[EventStoreError](
              store.eventStore
                .append(s1, ExpectedVersion.Exact(mustStreamVer(1L)), Chunk(ev("once-c", 1L)))
            )
            rEmpty <- store.eventStore.append(
              s1,
              ExpectedVersion.Exact(mustStreamVer(2L)),
              Chunk.empty
            )
            bal <- store.readProjection(balStore, "acct")
            notifs <- notifsRef.get
          yield (r1, rRetry, rConflict, rEmpty, bal, notifs)
        }
        (r1, rRetry, rConflict, rEmpty, bal, notifs) = res
      yield
        assert(rRetry == r1)
        assert(rConflict match
          case Result.Failure(EventStoreError.ConcurrencyConflict(_, _, _)) => true
          case _                                                            => false)
        assert(rEmpty.recordedEvents.isEmpty)
        assert(keysCalls.get() == 1)
        assert(projCalls.get() == 1)
        assert(notifs.length == 1)
        assert(bal == Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(500L))))
    }

    "Scenario 5: BroadcastChannel delivers per active subscription, isolates throwing/unsubscribing callbacks, and filters untrusted messages" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        chName = mustChannel("acc-sync-ch")
        cfg = IndexedDbConfig
          .parse(
            database = mustDbName("app-ledger"),
            clock = clock.clock,
            broadcastChannel = Maybe.Present(chName)
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        localLog <- AtomicRef.init(Chunk.empty[String])
        remoteLog <- AtomicRef.init(Chunk.empty[String])
        remoteNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        subBRef <- AtomicRef.init(Maybe.empty[IdbSubscription])
        remoteBRef <- AtomicRef.init(Maybe.empty[IdbSubscription])
        out <- Scope.run {
          for
            storeA <- IndexedDbStore.scoped(cfg, env)
            storeB <- IndexedDbStore.scoped(cfg, env)
            availA <- storeA.isBroadcastAvailable
            availB <- storeB.isBroadcastAvailable
            // On storeA: listener A unsubscribes B and throws; listener C must still run AND
            // storeB must still receive the remote BroadcastChannel notification!
            subA <- storeA.subscribe { _ =>
              for
                _ <- localLog.updateAndGet(_.append("A"))
                optB <- subBRef.get
                _ <- optB match
                  case Maybe.Present(sb) => sb.unsubscribe
                  case Maybe.Absent      => Sync.defer(())
                _ <- Sync.defer(throw new IllegalStateException("A throws"))
              yield ()
            }
            subB <- storeA.subscribe(_ => localLog.updateAndGet(_.append("B")).unit)
            _ <- subBRef.set(Maybe.Present(subB))
            subC <- storeA.subscribe(n =>
              localLog.updateAndGet(_.append(s"C:${n.lastPosition.toLong}")).unit
            )
            // On storeB (remote BroadcastChannel onmessage): remoteA unsubscribes remoteB and
            // throws; remoteC must STILL run and receive the notification cleanly!
            subRemoteA <- storeB.subscribe { _ =>
              for
                _ <- remoteLog.updateAndGet(_.append("rA"))
                optRB <- remoteBRef.get
                _ <- optRB match
                  case Maybe.Present(srb) => srb.unsubscribe
                  case Maybe.Absent       => Sync.defer(())
                _ <- Sync.defer(throw new IllegalStateException("remoteA throws"))
              yield ()
            }
            subRemoteB <- storeB.subscribe(_ => remoteLog.updateAndGet(_.append("rB")).unit)
            _ <- remoteBRef.set(Maybe.Present(subRemoteB))
            subRemoteC <- storeB.subscribe { n =>
              remoteLog
                .updateAndGet(_.append(s"rC:${n.lastPosition.toLong}"))
                .andThen(remoteNotifs.updateAndGet(_.append(n)).unit)
            }
            // Post hostile/untrusted messages on the raw BroadcastChannel: non-string, malformed
            // JSON, reversed range, and foreign database must ALL be silently dropped!
            _ <- Sync.defer {
              val ctor = sjs.Dynamic.global.selectDynamic("BroadcastChannel")
              val rawCh = sjs.Dynamic.newInstance(ctor)(chName.asString)
              if sjs.typeOf(rawCh.selectDynamic("unref")) == "function" then
                val _ = rawCh.unref()
              val _ = rawCh.postMessage(12345)
              val _ = rawCh.postMessage("not-valid-json")
              val _ = rawCh.postMessage(
                "{\"database\":\"other-db\",\"stream_id\":\"s\",\"first_position\":\"1\",\"last_position\":\"1\",\"stream_version\":\"1\"}"
              )
              val _ = rawCh.postMessage(
                "{\"database\":\"app-ledger\",\"stream_id\":\"s\",\"first_position\":\"5\",\"last_position\":\"2\",\"stream_version\":\"1\"}"
              )
              val _ = rawCh.close()
            }
            _ <- delayMs(30)
            // Commit on storeA -> triggers A (throws + unsubscribes B), C, and remote storeB
            _ <- storeA.eventStore.append(
              mustStreamId("ledger-1"),
              ExpectedVersion.NoStream,
              Chunk(ev("sync-1", 10L)),
              Maybe.Present(mustStreamType("ledger"))
            )
            _ <- delayMs(40)
            // Unsubscribe remote and local, then commit again -> zero new deliveries
            _ <- subA.unsubscribe
            _ <- subC.unsubscribe
            _ <- subRemoteA.unsubscribe
            _ <- subRemoteC.unsubscribe
            _ <- subRemoteC.unsubscribe // idempotent
            _ <- storeA.eventStore.append(
              mustStreamId("ledger-1"),
              ExpectedVersion.Exact(mustStreamVer(1L)),
              Chunk(ev("sync-2", 20L))
            )
            _ <- delayMs(30)
            lLog <- localLog.get
            rLog <- remoteLog.get
            rNotifs <- remoteNotifs.get
          yield (availA, availB, lLog, rLog, rNotifs)
        }
        (availA, availB, lLog, rLog, rNotifs) = out
        // Verify graceful degradation when BroadcastChannel is unconfigured (Maybe.Absent)
        // AND when globalThis.BroadcastChannel is unavailable (local subscribe still works)
        cfgNoCh = IndexedDbConfig
          .parse(database = mustDbName("app-ledger-noch"), clock = clock.clock)
          .fold(e => throw new AssertionError(e.toString), identity)
        noChNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        noChAvail <- Scope.run {
          for
            s <- IndexedDbStore.scoped(cfgNoCh, env)
            avail <- s.isBroadcastAvailable
            _ <- s.subscribe(n => noChNotifs.updateAndGet(_.append(n)).unit)
            _ <- s.eventStore.append(
              mustStreamId("local-only"),
              ExpectedVersion.NoStream,
              Chunk(ev("lo-1", 1L))
            )
          yield avail
        }
        noChGot <- noChNotifs.get
        missingGlobalNotifs <- AtomicRef.init(Chunk.empty[CommitNotification])
        noBroadcastEnv = IdbEnvironment.fromDynamic(
          env.indexedDB,
          env.idbKeyRange,
          sjs.undefined.asInstanceOf[sjs.Dynamic]
        )
        missingGlobalAvail <- Scope.run {
          for
            s <- IndexedDbStore.scoped(cfg, noBroadcastEnv)
            av <- s.isBroadcastAvailable
            _ <- s.subscribe(n => missingGlobalNotifs.updateAndGet(_.append(n)).unit)
            _ <- s.eventStore.append(
              mustStreamId("local-degraded"),
              ExpectedVersion.NoStream,
              Chunk(ev("ld-1", 1L))
            )
          yield av
        }
        missingGlobalGot <- missingGlobalNotifs.get
      yield
        assert(availA)
        assert(availB)
        assert(lLog == Chunk("A", "C:1"))
        assert(rLog == Chunk("rA", "rC:1"))
        assert(rNotifs.length == 1)
        assert(rNotifs(0).database == mustDbName("app-ledger"))
        assert(rNotifs(0).streamId == mustStreamId("ledger-1"))
        assert(rNotifs(0).streamType == Maybe.Present(mustStreamType("ledger")))
        assert(rNotifs(0).firstPosition == mustGlobalPos(1L))
        assert(!noChAvail)
        assert(noChGot.length == 1)
        assert(!missingGlobalAvail)
        assert(missingGlobalGot.length == 1)
        assert(rNotifs(0).lastPosition == mustGlobalPos(1L))
        assert(rNotifs(0).streamVersion == mustStreamVer(1L))
    }

    "Scenario 6: Explicit, VersionChange, and Abnormal close shut down BroadcastChannel and reject subsequent operations" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        clock <- FakeClock.init(Timestamp.zero)
        cfg1 = IndexedDbConfig
          .parse(
            database = mustDbName("acc-close"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(1L),
            broadcastChannel = Maybe.Present(mustChannel("acc-close-ch"))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        cfg2 = IndexedDbConfig
          .parse(
            database = mustDbName("acc-close"),
            clock = clock.clock,
            schemaVersion = mustSchemaVer(2L),
            broadcastChannel = Maybe.Present(mustChannel("acc-close-ch"))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        s1 <- IndexedDbStore.open(cfg1, env)
        availBefore <- s1.isBroadcastAvailable
        // Opening v2 triggers versionchange -> closes s1 and shuts down s1's BroadcastChannel
        s2 <- IndexedDbStore.open(cfg2, env)
        s1Closed <- s1.isClosed
        s1Reason <- s1.closeReason
        s1AvailAfter <- s1.isBroadcastAvailable
        s1OpAfter <- Abort.run[EventStoreError](s1.eventStore.readAll())
        // Explicit close on s2 shuts down s2's BroadcastChannel
        _ <- s2.close
        s2Closed <- s2.isClosed
        s2Reason <- s2.closeReason
        s2AvailAfter <- s2.isBroadcastAvailable
        // Forced Abnormal close on s3 shuts down BroadcastChannel and sets Abnormal reason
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
        cfg3 = IndexedDbConfig
          .parse(
            database = mustDbName("acc-close-abn"),
            clock = clock.clock,
            broadcastChannel = Maybe.Present(mustChannel("acc-close-abn-ch"))
          )
          .fold(e => throw new AssertionError(e.toString), identity)
        s3 <- IndexedDbStore.open(cfg3, captureEnv)
        s3AvailBefore <- s3.isBroadcastAvailable
        _ <- Sync.defer {
          rawReqRef.get().foreach { req =>
            val db = req.selectDynamic("result")
            if !BrowserIdbBackend.isNullOrUndefined(db) then
              val handler = db.selectDynamic("onclose")
              if sjs.typeOf(handler) == "function" then
                val _ = handler.asInstanceOf[sjs.Function1[sjs.Any, Unit]](sjs.Dynamic.literal())
          }
        }
        s3Closed <- s3.isClosed
        s3Reason <- s3.closeReason
        s3AvailAfter <- s3.isBroadcastAvailable
        s3OpAfter <- Abort.run[EventStoreError](s3.eventStore.readAll())
      yield
        assert(availBefore)
        assert(s1Closed)
        assert(s1Reason == Maybe.Present(IndexedDbCloseReason.VersionChange))
        assert(!s1AvailAfter)
        assert(s1OpAfter match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
        assert(s2Closed)
        assert(s2Reason == Maybe.Present(IndexedDbCloseReason.Explicit))
        assert(!s2AvailAfter)
        assert(s3AvailBefore)
        assert(s3Closed)
        assert(s3Reason == Maybe.Present(IndexedDbCloseReason.Abnormal))
        assert(!s3AvailAfter)
        assert(s3OpAfter match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
    }
  }
end IndexedDbAcceptanceTest
