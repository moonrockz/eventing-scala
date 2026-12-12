package moonrockz.eventing.indexeddb

import java.util.concurrent.atomic.AtomicReference
import kyo.Abort
import kyo.Async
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
import scala.scalajs.js as sjs

class BrowserIdbBackendTest extends Test:

  private val fixedTs: Timestamp =
    Timestamp.parse(1_700_000_000_000L).fold(e => throw new AssertionError(e.toString), identity)
  private val fixedClock: EventClock = EventClock.fixed(fixedTs)

  private def mustDbName(s: String): IndexedDbName =
    IndexedDbName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new AssertionError(e.toString)

  private def mustStoreName(s: String): ObjectStoreName =
    ObjectStoreName.parse(s) match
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

  private def mustGlobalPos(v: Long): GlobalPosition =
    GlobalPosition.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def mustStreamVer(v: Long): StreamVersion =
    StreamVersion.parse(v).fold(e => throw new AssertionError(e.toString), identity)

  private def makeConfig(
      db: String,
      schemaVersion: Long = 1L,
      stores: Chunk[String] = Chunk.empty
  ): IndexedDbConfig =
    IndexedDbConfig
      .parse(
        database = mustDbName(db),
        clock = fixedClock,
        schemaVersion = mustSchemaVer(schemaVersion),
        projectionStores = stores.map(s => ProjectionStoreSpec(mustStoreName(s)))
      )
      .fold(e => throw new AssertionError(e.toString), identity)

  private def sampleEvent(
      gp: Long,
      streamId: String,
      streamType: Maybe[String],
      sv: Long,
      eventId: String
  ): IdbEventRecord =
    val ev = StoredEvent[Payload](
      eventId = mustEventId(eventId),
      streamId = mustStreamId(streamId),
      streamType = streamType.map(mustStreamType),
      streamVersion = mustStreamVer(sv),
      globalPosition = mustGlobalPos(gp),
      eventType = mustEventType("Sampled"),
      schemaVersion = SchemaVersion.first,
      recordedAt = fixedTs,
      metadata = EventMetadata.empty,
      data = Payload.Json(Structure.Value.Integer(gp))
    )
    IdbEventRecord.fromStoredEvent(ev).fold(e => throw new AssertionError(e.toString), identity)

  "BrowserIdbBackend open guards covering all 8 IndexedDbOpenError variants" - {
    "reports Unavailable when IDBFactory is missing" in {
      for res <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("unavail-db"), IdbEnvironment.unavailable)
        )
      yield assert(res match
        case Result.Failure(IndexedDbOpenError.Unavailable(_)) => true
        case _                                                 => false)
    }

    "aborts future schema_format_version = 2 before DDL on upgrade and rejects on non-upgrade open" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        cfg1 = makeConfig("future-v2", schemaVersion = 1L)
        b1 <- BrowserIdbBackend.open(cfg1, env)
        _ <- b1.runTx(
          Chunk(IdbSchemaConstants.metaStoreName),
          IdbTxMode.ReadWrite(IdbDurability.Strict)
        ) { () =>
          IdbTxStep.Batch(
            Chunk(
              IdbTxRequest.Put(
                IdbSchemaConstants.metaStoreName,
                Maybe.Present(IdbTxKey.Str(IdbSchemaConstants.schemaMetaKey)),
                IdbRecord.SchemaMeta(2)
              )
            ),
            _ => IdbTxStep.Complete(())
          )
        }
        _ <- b1.close
        // Non-upgrade open rejects schema_format_version = 2
        resSameVer <- Abort.run[IndexedDbOpenError](BrowserIdbBackend.open(cfg1, env))
        // Upgrade open to version 2 with new projection store aborts BEFORE creating the store
        cfg2 = makeConfig("future-v2", schemaVersion = 2L, stores = Chunk("proposed_proj"))
        resUpgrade <- Abort.run[IndexedDbOpenError](BrowserIdbBackend.open(cfg2, env))
        rawAfter <- FakeIdbTestSupport.openRawDb(env, "future-v2")
        (rawDb, verAfter, storesAfter) = rawAfter
        _ <- Sync.defer(rawDb.close())
      yield
        assert(resSameVer == Result.fail(IndexedDbOpenError.UnsupportedSchemaVersion(2, 1)))
        assert(resUpgrade == Result.fail(IndexedDbOpenError.UnsupportedSchemaVersion(2, 1)))
        assert(verAfter == 1L)
        assert(!storesAfter.contains("proposed_proj"))
    }

    "rejects malformed metadata (NaN, 0, 0.5, string, missing) on both upgrade and read-only paths" in {
      val badMetaPayloads: Chunk[(String, sjs.Dynamic)] = Chunk(
        ("nan", sjs.Dynamic.literal(schema_format_version = Double.NaN)),
        ("zero", sjs.Dynamic.literal(schema_format_version = 0)),
        ("frac", sjs.Dynamic.literal(schema_format_version = 0.5)),
        ("str", sjs.Dynamic.literal(schema_format_version = "1")),
        ("missing_field", sjs.Dynamic.literal(other = 1))
      )
      for
        env <- FakeIdbTestSupport.freshEnv
        _ <- Async.collectAll(
          badMetaPayloads.map { case (tag, badObj) =>
            val dbName = s"malformed-$tag"
            for
              b <- BrowserIdbBackend.open(makeConfig(dbName, 1L), env)
              _ <- b.close
              _ <- Async.fromFuture {
                val p = scala.concurrent.Promise[Unit]()
                val req = env.indexedDB.open(dbName, 1.0)
                req.onsuccess = (_: sjs.Any) =>
                  val db = req.selectDynamic("result")
                  val tx = db.transaction(sjs.Array("eventing_meta"), "readwrite")
                  val _ = tx.objectStore("eventing_meta").put(badObj, "schema")
                  tx.oncomplete = (_: sjs.Any) =>
                    val _ = db.close()
                    val _ = p.trySuccess(())
                p.future
              }
              roRes <- Abort.run[IndexedDbOpenError](
                BrowserIdbBackend.open(makeConfig(dbName, 1L), env)
              )
              upgRes <- Abort.run[IndexedDbOpenError](
                BrowserIdbBackend.open(makeConfig(dbName, 2L, Chunk("should_not_create")), env)
              )
              rawAfter <- FakeIdbTestSupport.openRawDb(env, dbName)
              (rawDb, verAfter, storesAfter) = rawAfter
              _ <- Sync.defer(rawDb.close())
            yield
              assert(roRes match
                case Result.Failure(IndexedDbOpenError.StorageError(_)) => true
                case _                                                  => false)
              assert(upgRes match
                case Result.Failure(IndexedDbOpenError.StorageError(_)) => true
                case _                                                  => false)
              assert(verAfter == 1L)
              assert(!storesAfter.contains("should_not_create"))
          }
        )
      yield assert(true)
    }

    "rejects foreign DBs, empty pre-existing oldVersion > 0 DBs, lookalike stores, and drifted indexes" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        // 1. Foreign DB with non-eventing store
        _ <- FakeIdbTestSupport.seedRawDb(env, "foreign-db", 1L) { (db, _) =>
          val _ = db.createObjectStore("users")
        }
        foreignRes <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("foreign-db", 2L), env)
        )
        // 2. Empty pre-existing DB at oldVersion = 1 (zero stores)
        _ <- FakeIdbTestSupport.seedRawDb(env, "empty-v1", 1L) { (_, _) => () }
        emptyRes <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("empty-v1", 2L), env)
        )
        // 3. Lookalike DB with only eventing_events (lacks eventing_meta)
        _ <- FakeIdbTestSupport.seedRawDb(env, "lookalike-db", 1L) { (db, _) =>
          val _ =
            db.createObjectStore("eventing_events", sjs.Dynamic.literal(keyPath = "global_pos_key"))
        }
        lookalikeRes <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("lookalike-db", 2L), env)
        )
        // 4. Drifted format-1 DB where by_event_id points at wrong field
        _ <- FakeIdbTestSupport.seedRawDb(env, "drifted-idx-db", 1L) { (db, tx) =>
          val _ = db.createObjectStore("eventing_meta")
          val evStore =
            db.createObjectStore("eventing_events", sjs.Dynamic.literal(keyPath = "global_pos_key"))
          val _ = evStore.createIndex(
            "by_stream_version",
            sjs.Array("stream_id", "stream_version_key"),
            sjs.Dynamic.literal(unique = true)
          )
          // Wrong keyPath for by_event_id!
          val _ =
            evStore.createIndex("by_event_id", "wrong_field", sjs.Dynamic.literal(unique = true))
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
        }
        driftReadOnly <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("drifted-idx-db", 1L), env)
        )
        driftUpgrade <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("drifted-idx-db", 2L, Chunk("new_proj")), env)
        )
        rawDrift <- FakeIdbTestSupport.openRawDb(env, "drifted-idx-db")
        (driftDb, driftVer, driftStores) = rawDrift
        _ <- Sync.defer(driftDb.close())
      yield
        assert(foreignRes match
          case Result.Failure(IndexedDbOpenError.MissingEventingStores(_)) => true
          case _                                                           => false)
        assert(emptyRes match
          case Result.Failure(IndexedDbOpenError.MissingEventingStores(_)) => true
          case _                                                           => false)
        assert(lookalikeRes match
          case Result.Failure(IndexedDbOpenError.MissingEventingStores(_)) => true
          case _                                                           => false)
        assert(driftReadOnly match
          case Result.Failure(IndexedDbOpenError.StorageError(msg)) => msg.contains("drift")
          case _                                                    => false)
        assert(driftUpgrade match
          case Result.Failure(IndexedDbOpenError.StorageError(msg)) => msg.contains("drift")
          case _                                                    => false)
        assert(driftVer == 1L)
        assert(!driftStores.contains("new_proj"))
    }

    "reports MissingProjectionStore, VersionTooLow without DB recreation, Blocked with late-upgrade abort, and UpgradeAborted" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        // Seed version 2 DB
        b2 <- BrowserIdbBackend.open(makeConfig("guards-db", 2L), env)
        _ <- b2.close
        // MissingProjectionStore on same version 2
        missingProj <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("guards-db", 2L, Chunk("undeclared_store")), env)
        )
        // VersionTooLow when opening at version 1
        verLow <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("guards-db", 1L), env)
        )
        // VersionTooLow with a wrapped IDBFactory simulating deletion before databases() lookup:
        // confirms NO unversioned open recreates the deleted database.
        deletedDbName = "deleted-race-db"
        _ <- FakeIdbTestSupport.seedRawDb(env, deletedDbName, 3L) { (_, _) => () }
        _ <- FakeIdbTestSupport.deleteRawDb(env, deletedDbName)
        fakeVersionErrEnv = IdbEnvironment.fromDynamic(
          sjs.Dynamic.literal(
            open = (_: sjs.Any, _: sjs.Any) =>
              val req = sjs.Dynamic.literal()
              val _ = sjs.Dynamic.global.setTimeout(
                () =>
                  req.updateDynamic("error")(
                    sjs.Dynamic.literal(name = "VersionError", message = "requested version lower")
                  )
                  if sjs.typeOf(req.selectDynamic("onerror")) == "function" then
                    val _ = req.onerror(sjs.Dynamic.literal())
                ,
                0
              )
              req
            ,
            databases = () => env.indexedDB.databases()
          ),
          env.idbKeyRange
        )
        verLowDeleted <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig(deletedDbName, 1L), fakeVersionErrEnv)
        )
        dbsAfterRace <- FakeIdbTestSupport.listDatabaseNames(env)
        // UpgradeAborted on raw AbortError
        fakeAbortEnv = IdbEnvironment.fromDynamic(
          sjs.Dynamic.literal(
            open = (_: sjs.Any, _: sjs.Any) =>
              val req = sjs.Dynamic.literal()
              val _ = sjs.Dynamic.global.setTimeout(
                () =>
                  req.updateDynamic("error")(
                    sjs.Dynamic.literal(name = "AbortError", message = "synthetic abort")
                  )
                  if sjs.typeOf(req.selectDynamic("onerror")) == "function" then
                    val _ = req.onerror(sjs.Dynamic.literal())
                ,
                0
              )
              req
          ),
          env.idbKeyRange
        )
        abortRes <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("abort-db", 1L), fakeAbortEnv)
        )
        // Blocked with late onupgradeneeded: hold raw v1 handle without closing on versionchange,
        // wait for Blocked, then close raw handle so late onupgradeneeded fires and MUST abort!
        bBlockSeed <- BrowserIdbBackend.open(makeConfig("blocked-db", 1L), env)
        _ <- bBlockSeed.close
        rawBlocker <- FakeIdbTestSupport.openRawDb(env, "blocked-db")
        (blockerDb, _, _) = rawBlocker
        blockedRes <- Abort.run[IndexedDbOpenError](
          BrowserIdbBackend.open(makeConfig("blocked-db", 2L, Chunk("late_candidate")), env)
        )
        // Release blocker so the abandoned upgrade request receives onupgradeneeded + onabort.
        _ <- Sync.defer(blockerDb.close())
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val _ = sjs.Dynamic.global.setTimeout(() => p.trySuccess(()), 50)
          p.future
        }
        afterBlocked <- FakeIdbTestSupport.openRawDb(env, "blocked-db")
        (afterDb, afterVer, afterStores) = afterBlocked
        _ <- Sync.defer(afterDb.close())
      yield
        assert(
          missingProj == Result.fail(
            IndexedDbOpenError.MissingProjectionStore(mustStoreName("undeclared_store"))
          )
        )
        assert(verLow == Result.fail(IndexedDbOpenError.VersionTooLow(1L, Maybe.Present(2L))))
        assert(verLowDeleted == Result.fail(IndexedDbOpenError.VersionTooLow(1L, Maybe.empty)))
        assert(!dbsAfterRace.contains(deletedDbName))
        assert(abortRes match
          case Result.Failure(IndexedDbOpenError.UpgradeAborted(_)) => true
          case _                                                    => false)
        assert(blockedRes match
          case Result.Failure(IndexedDbOpenError.Blocked(_)) => true
          case _                                             => false)
        assert(afterVer == 1L)
        assert(!afterStores.contains("late_candidate"))
    }

    "manages lifecycle with Scope, cancels pending opens without DDL or handle leaks, and triggers VersionChange external close hook" in {
      for
        env <- FakeIdbTestSupport.freshEnv
        extReasonRef = new AtomicReference[Maybe[IndexedDbCloseReason]](Maybe.empty)
        // Scoped backend closes on scope exit
        scopedRef <- Scope.run {
          for
            b <- BrowserIdbBackend.scoped(makeConfig("scoped-db", 1L), env)
            openBefore <- b.isClosed
          yield (b, openBefore)
        }
        (scopedBackend, wasClosedInside) = scopedRef
        closedAfterScope <- scopedBackend.isClosed
        reasonAfterScope <- scopedBackend.closeReason
        // Fiber interruption during a pending open marks the request abandoned so a late
        // onupgradeneeded aborts before DDL and leaves version 1 + schema untouched.
        bCancelSeed <- BrowserIdbBackend.open(makeConfig("cancel-open-db", 1L), env)
        _ <- bCancelSeed.close
        openStarted = scala.concurrent.Promise[Unit]()
        rawReqRef = new AtomicReference[Option[sjs.Dynamic]](None)
        pendingEnv = IdbEnvironment.fromDynamic(
          sjs.Dynamic.literal(
            open = (name: sjs.Any, ver: sjs.Any) =>
              val realReq = env.indexedDB.open(name, ver)
              rawReqRef.set(Some(realReq))
              val _ = sjs.Dynamic.global.setTimeout(() => openStarted.trySuccess(()), 0)
              realReq
            ,
            databases = () => env.indexedDB.databases()
          ),
          env.idbKeyRange
        )
        rawCancelBlocker <- FakeIdbTestSupport.openRawDb(env, "cancel-open-db")
        (cancelBlockerDb, _, _) = rawCancelBlocker
        cancelOpenFiber <- Fiber.initUnscoped(
          Scope.run {
            BrowserIdbBackend
              .scoped(makeConfig("cancel-open-db", 2L, Chunk("cancelled_proj")), pendingEnv)
          }
        )
        _ <- Async.fromFuture(openStarted.future)
        _ <- Sync.defer {
          rawReqRef.get().foreach(_.updateDynamic("onblocked")(sjs.undefined))
        }
        _ <- cancelOpenFiber.interrupt
        _ <- Sync.defer(cancelBlockerDb.close())
        _ <- Async.fromFuture {
          val p = scala.concurrent.Promise[Unit]()
          val _ = sjs.Dynamic.global.setTimeout(() => p.trySuccess(()), 50)
          p.future
        }
        afterCancel <- FakeIdbTestSupport.openRawDb(env, "cancel-open-db")
        (afterCancelDb, afterCancelVer, afterCancelStores) = afterCancel
        _ <- Sync.defer(afterCancelDb.close())
        // VersionChange hook when a second handle upgrades from v1 to v2
        b1 <- BrowserIdbBackend.open(
          makeConfig("vc-db", 1L),
          env,
          onExternalClose = reason =>
            val _ = extReasonRef.set(Maybe.Present(reason))
        )
        b2 <- BrowserIdbBackend.open(makeConfig("vc-db", 2L, Chunk("added_proj")), env)
        b1Closed <- b1.isClosed
        b1Reason <- b1.closeReason
        extReason <- Sync.defer(extReasonRef.get())
        // Subsequent explicit close does not overwrite VersionChange reason
        _ <- b1.close
        b1ReasonAfterExplicit <- b1.closeReason
        _ <- b2.close
        // Hardened decodeJsRecord rejects primitive binary payloads and ambiguous dual-tag DTOs
        badBinPayload = BrowserIdbBackend.decodeJsRecord(
          IdbSchemaConstants.snapshotsStoreName,
          sjs.Dynamic.literal(
            stream_version = "1",
            schema_version = 1,
            recorded_at = "0",
            payload = sjs.Dynamic.literal(binary = "oops")
          )
        )
        dualTagProj = BrowserIdbBackend.decodeJsRecord(
          "proj_a",
          sjs.Dynamic.literal(json = "1", binary = new sjs.typedarray.Uint8Array(0))
        )
      yield
        assert(!wasClosedInside)
        assert(closedAfterScope)
        assert(reasonAfterScope == Maybe.Present(IndexedDbCloseReason.Explicit))
        assert(afterCancelVer == 1L)
        assert(!afterCancelStores.contains("cancelled_proj"))
        assert(b1Closed)
        assert(b1Reason == Maybe.Present(IndexedDbCloseReason.VersionChange))
        assert(extReason == Maybe.Present(IndexedDbCloseReason.VersionChange))
        assert(b1ReasonAfterExplicit == Maybe.Present(IndexedDbCloseReason.VersionChange))
        assert(badBinPayload match
          case Left(EventStoreError.StorageError(_)) => true
          case _                                     => false)
        assert(dualTagProj match
          case Left(EventStoreError.StorageError(_)) => true
          case _                                     => false)
    }
  }

  "Interpreter parity between InMemoryIdbBackend and BrowserIdbBackend (fake-indexeddb)" - {
    "runs identical transaction programs for Add collisions, sequential batches, empty binary keys, ranges, SampleClock, and rollback" in {
      def verifyParityProgram(backend: IdbBackend): Unit < (Async & Abort[EventStoreError]) =
        val ev1 = sampleEvent(1L, "s-1", Maybe.Present("acct"), 1L, "e-1")
        val ev2 = sampleEvent(2L, "s-2", Maybe.Absent, 1L, "e-2")
        val evDupId = sampleEvent(3L, "s-3", Maybe.Absent, 1L, "e-1")
        val evDupPk = sampleEvent(1L, "s-9", Maybe.Absent, 1L, "e-pk")
        val evDupSv = sampleEvent(4L, "s-1", Maybe.Present("acct"), 1L, "e-sv")
        val panickingClock = EventClock(Sync.defer(throw new IllegalStateException("boom")))

        for
          // 1. Sequential mixed write + cursor in one Batch sees writes immediately.
          mixed <- backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName, "proj_a"),
            IdbTxMode.ReadWrite(IdbDurability.Strict)
          ) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest
                  .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(ev1)),
                IdbTxRequest
                  .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(ev2)),
                IdbTxRequest.ReadCursor(
                  IdbSchemaConstants.eventsStoreName,
                  Maybe.empty,
                  IdbKeyRange.All,
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                // Empty binary key round-trip (uses ArrayBuffer(0) on JS)
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Bin(Chunk.empty)),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("empty-bin-ok")))
                ),
                IdbTxRequest.Get("proj_a", IdbTxKey.Bin(Chunk.empty))
              ),
              resps =>
                (resps(2), resps(4)) match
                  case (IdbTxResponse.Records(recs), IdbTxResponse.Record(emptyBinVal)) =>
                    IdbTxStep.Complete((recs, emptyBinVal))
                  case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected response"))
            )
          }
          // 2. Duplicate EventId via Add -> DuplicateEventId + atomic rollback.
          dupId <- Abort.run[EventStoreError](
            backend.runTx(
              Chunk(IdbSchemaConstants.eventsStoreName, "proj_a"),
              IdbTxMode.ReadWrite(IdbDurability.Strict)
            ) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest.Put(
                    "proj_a",
                    Maybe.Present(IdbTxKey.Str("rolled")),
                    IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(1L)))
                  ),
                  IdbTxRequest
                    .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupId))
                ),
                _ => IdbTxStep.Complete(())
              )
            }
          )
          // 3. Primary-key collision via Add -> StorageError (never silently overwrites).
          dupPk <- Abort.run[EventStoreError](
            backend.runTx(
              Chunk(IdbSchemaConstants.eventsStoreName),
              IdbTxMode.ReadWrite(IdbDurability.Strict)
            ) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest
                    .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupPk))
                ),
                _ => IdbTxStep.Complete(())
              )
            }
          )
          // 4. Stream-version collision via Add -> StorageError.
          dupSv <- Abort.run[EventStoreError](
            backend.runTx(
              Chunk(IdbSchemaConstants.eventsStoreName),
              IdbTxMode.ReadWrite(IdbDurability.Strict)
            ) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest
                    .Add(IdbSchemaConstants.eventsStoreName, Maybe.empty, IdbRecord.Event(evDupSv))
                ),
                _ => IdbTxStep.Complete(())
              )
            }
          )
          // 5. Verify original ev1 survived and rolled-back projection is absent.
          verifySurvive <- backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName, "proj_a"),
            IdbTxMode.ReadOnly
          ) { () =>
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest
                  .Get(IdbSchemaConstants.eventsStoreName, IdbTxKey.Bin(ev1.globalPosKey)),
                IdbTxRequest.Get("proj_a", IdbTxKey.Str("rolled"))
              ),
              resps =>
                (resps(0), resps(1)) match
                  case (IdbTxResponse.Record(e1), IdbTxResponse.Record(rb)) =>
                    IdbTxStep.Complete((e1, rb))
                  case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
            )
          }
          // 6. SampleClock preserves scoped Kyo Clock and panics abort cleanly.
          scopedTs <- Clock.withTimeControl { control =>
            for
              _ <- control.set(Instant.fromJava(java.time.Instant.ofEpochMilli(77_777L)))
              ts <- backend.runTx(Chunk("proj_a"), IdbTxMode.ReadOnly) { () =>
                IdbTxStep.SampleClock(EventClock.fromKyoClock, ts => IdbTxStep.Complete(ts))
              }
            yield ts
          }
          panicClockRes <- Abort.run[EventStoreError](
            backend.runTx(Chunk("proj_a"), IdbTxMode.ReadWrite(IdbDurability.Strict)) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest.Put(
                    "proj_a",
                    Maybe.Present(IdbTxKey.Str("clock-rb")),
                    IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(1L)))
                  )
                ),
                _ => IdbTxStep.SampleClock(panickingClock, _ => IdbTxStep.Complete(()))
              )
            }
          )
          clockRb <- backend.runTx(Chunk("proj_a"), IdbTxMode.ReadOnly) { () =>
            IdbTxStep.Batch(
              Chunk(IdbTxRequest.Get("proj_a", IdbTxKey.Str("clock-rb"))),
              resps =>
                resps(0) match
                  case IdbTxResponse.Record(opt) => IdbTxStep.Complete(opt)
                  case _ => IdbTxStep.Abort(EventStoreError.StorageError("unexpected"))
            )
          }
          // 7. Overlapping ReadOnly queued behind an active ReadWrite observes committed snapshot.
          overlapPair <- Async.gather(
            backend.runTx(Chunk("proj_a"), IdbTxMode.ReadWrite(IdbDurability.Strict)) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest.Put(
                    "proj_a",
                    Maybe.Present(IdbTxKey.Str("rw-order")),
                    IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Integer(42L)))
                  )
                ),
                _ => IdbTxStep.Complete(42L)
              )
            },
            backend.runTx(Chunk("proj_a"), IdbTxMode.ReadOnly) { () =>
              IdbTxStep.Batch(
                Chunk(IdbTxRequest.Get("proj_a", IdbTxKey.Str("rw-order"))),
                resps =>
                  resps(0) match
                    case IdbTxResponse.Record(
                          Maybe.Present(
                            IdbRecord.Projection(
                              IdbProjectionValue.Json(Structure.Value.Integer(n))
                            )
                          )
                        ) =>
                      IdbTxStep.Complete(n)
                    case _ => IdbTxStep.Complete(-1L)
              )
            }
          )
          // 8. UTF-16 ordering, all IdbKeyRange variants (Only, LowerBound, UpperBound, Bound),
          //    GetByIndex, Delete, Prev, limit=1, limit=0, and sparse by_stream_type_pos parity.
          utf16AndRangeChecks <- backend.runTx(
            Chunk(IdbSchemaConstants.eventsStoreName, "proj_a"),
            IdbTxMode.ReadWrite(IdbDurability.Strict)
          ) { () =>
            val boundClosed = IdbKeyRange
              .bound(IdbTxKey.Str("k1"), IdbTxKey.Str("k3"), lowerOpen = false, upperOpen = false)
              .fold(e => throw new AssertionError(e.toString), identity)
            val boundOpen = IdbKeyRange
              .bound(IdbTxKey.Str("k1"), IdbTxKey.Str("k3"), lowerOpen = true, upperOpen = true)
              .fold(e => throw new AssertionError(e.toString), identity)
            IdbTxStep.Batch(
              Chunk(
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Str("\uE000")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("pua")))
                ),
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Str("\uD83D\uDE00")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("emoji")))
                ),
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Str("k1")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v1")))
                ),
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Str("k2")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v2")))
                ),
                IdbTxRequest.Put(
                  "proj_a",
                  Maybe.Present(IdbTxKey.Str("k3")),
                  IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v3")))
                ),
                // UTF-16 cursor order across emoji and U+E000
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  IdbKeyRange.LowerBound(IdbTxKey.Str("\uD83D\uDE00"), open = false),
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                // Only range
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  IdbKeyRange.Only(IdbTxKey.Str("k2")),
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                // UpperBound(open = true) with Prev and limit = 1
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  IdbKeyRange.UpperBound(IdbTxKey.Str("k3"), open = true),
                  IdbCursorDirection.Prev,
                  Maybe.Present(1)
                ),
                // Closed Bound vs Open Bound
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  boundClosed,
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  boundOpen,
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                // Limit 0 returns empty
                IdbTxRequest.ReadCursor(
                  "proj_a",
                  Maybe.empty,
                  IdbKeyRange.All,
                  IdbCursorDirection.Next,
                  Maybe.Present(0)
                ),
                // GetByIndex on by_event_id and sparse by_stream_type_pos (excludes untyped ev2)
                IdbTxRequest.GetByIndex(
                  IdbSchemaConstants.eventsStoreName,
                  IdbIndexNames.byEventId,
                  IdbTxKey.Str("e-1")
                ),
                IdbTxRequest.ReadCursor(
                  IdbSchemaConstants.eventsStoreName,
                  Maybe.Present(IdbIndexNames.byStreamTypePos),
                  IdbKeyRange.All,
                  IdbCursorDirection.Next,
                  Maybe.empty
                ),
                // Delete k2 and confirm absence
                IdbTxRequest.Delete("proj_a", IdbTxKey.Str("k2")),
                IdbTxRequest.Get("proj_a", IdbTxKey.Str("k2"))
              ),
              resps =>
                IdbTxStep.Complete(
                  (
                    resps(5),
                    resps(6),
                    resps(7),
                    resps(8),
                    resps(9),
                    resps(10),
                    resps(11),
                    resps(12),
                    resps(14)
                  )
                )
            )
          }
          // 9. Parity edge cases: empty store scope and inline-key Add on eventing_events fail cleanly
          emptyScopeRes <- Abort.run[EventStoreError](
            backend.runTx(Chunk.empty, IdbTxMode.ReadOnly)(() => IdbTxStep.Complete(()))
          )
          inlineKeyRes <- Abort.run[EventStoreError](
            backend.runTx(
              Chunk(IdbSchemaConstants.eventsStoreName),
              IdbTxMode.ReadWrite(IdbDurability.Strict)
            ) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest.Add(
                    IdbSchemaConstants.eventsStoreName,
                    Maybe.Present(IdbTxKey.Bin(ev1.globalPosKey)),
                    IdbRecord.Event(ev1)
                  )
                ),
                _ => IdbTxStep.Complete(())
              )
            }
          )
        yield
          val (recs, emptyBinVal) = mixed
          val (
            utf16Resp,
            onlyResp,
            upperPrevResp,
            boundClosedResp,
            boundOpenResp,
            limitZeroResp,
            byEidResp,
            typedCursorResp,
            deletedGetResp
          ) = utf16AndRangeChecks
          assert(recs == Chunk(IdbRecord.Event(ev1), IdbRecord.Event(ev2)))
          assert(
            emptyBinVal == Maybe.Present(
              IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("empty-bin-ok")))
            )
          )
          assert(
            dupId == Result.fail(
              EventStoreError.DuplicateEventId(mustStreamId("s-3"), mustEventId("e-1"))
            )
          )
          assert(dupPk match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(dupSv match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(verifySurvive._1 == Maybe.Present(IdbRecord.Event(ev1)))
          assert(verifySurvive._2.isEmpty)
          assert(scopedTs.epochMillis == 77_777L)
          assert(panicClockRes match
            case Result.Failure(EventStoreError.StorageError(msg)) => msg.contains("boom")
            case _                                                 => false)
          assert(clockRb.isEmpty)
          assert(overlapPair == Chunk(42L, 42L))
          assert(
            utf16Resp == IdbTxResponse.Records(
              Chunk(
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("emoji"))),
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("pua"))),
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("empty-bin-ok")))
              )
            )
          )
          assert(
            onlyResp == IdbTxResponse.Records(
              Chunk(IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v2"))))
            )
          )
          assert(
            upperPrevResp == IdbTxResponse.Records(
              Chunk(IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v2"))))
            )
          )
          assert(
            boundClosedResp == IdbTxResponse.Records(
              Chunk(
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v1"))),
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v2"))),
                IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v3")))
              )
            )
          )
          assert(
            boundOpenResp == IdbTxResponse.Records(
              Chunk(IdbRecord.Projection(IdbProjectionValue.Json(Structure.Value.Str("v2"))))
            )
          )
          assert(limitZeroResp == IdbTxResponse.Records(Chunk.empty))
          assert(byEidResp == IdbTxResponse.Record(Maybe.Present(IdbRecord.Event(ev1))))
          assert(typedCursorResp == IdbTxResponse.Records(Chunk(IdbRecord.Event(ev1))))
          assert(deletedGetResp == IdbTxResponse.Record(Maybe.empty))
          assert(emptyScopeRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          assert(inlineKeyRes match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false)
          ()

      for
        env <- FakeIdbTestSupport.freshEnv
        cfg = makeConfig("parity-db", 1L, Chunk("proj_a"))
        memBackend <- InMemoryIdbBackend.init(cfg)
        _ <- verifyParityProgram(memBackend)
        _ <- Scope.run {
          for
            browserBackend <- BrowserIdbBackend.scoped(cfg, env)
            _ <- verifyParityProgram(browserBackend)
          yield ()
        }
      yield assert(true)
    }
  }
end BrowserIdbBackendTest
