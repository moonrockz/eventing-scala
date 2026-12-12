package moonrockz.eventing.indexeddb.harness

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kyo.Abort
import kyo.AllowUnsafe
import kyo.Async
import kyo.Chunk
import kyo.Fiber
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.*
import moonrockz.eventing.indexeddb.*
import scala.concurrent.Promise as ScalaPromise
import scala.scalajs.js
import scala.scalajs.js.JSConverters.*
import scala.scalajs.js.annotation.JSExportTopLevel
import scala.scalajs.js.typedarray.Uint8Array

/** Standalone browser E2E verification harness compiled to a Scala.js ES module and executed in
  * real headless Chromium via Playwright (`mise run test:indexeddb:browser`).
  *
  * Exported as a named ES module factory `createEventingHarness` and mounted on
  * `globalThis.__eventingHarness` by the Scala-served HTML module bootstrap.
  */
object IndexedDbBrowserHarness:
  private val fixedTs: Timestamp =
    Timestamp.parse(1_700_000_000_000L).fold(e => throw new AssertionError(e.toString), identity)
  private val fixedClock: EventClock = EventClock.fixed(fixedTs)

  private val tabBStoreRef = new AtomicReference[Option[IndexedDbStore]](None)
  private val tabBNotifsRef = new AtomicReference[Vector[CommitNotification]](Vector.empty)
  private val raceStoreRef = new AtomicReference[Option[IndexedDbStore]](None)
  private val barrierHoldRef = new AtomicBoolean(false)
  private val barrierDbRef = new AtomicReference[Option[js.Dynamic]](None)
  private val barrierDoneRef = new AtomicReference[Option[ScalaPromise[Unit]]](None)

  private def mustDb(s: String): IndexedDbName =
    IndexedDbName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new IllegalStateException(e.toString)

  private def mustStore(s: String): ObjectStoreName =
    ObjectStoreName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new IllegalStateException(e.toString)

  private def mustChannel(s: String): BroadcastChannelName =
    BroadcastChannelName.parse(s) match
      case Right(v) => v
      case Left(e)  => throw new IllegalStateException(e.toString)

  private def mustVer(v: Long): IndexedDbSchemaVersion =
    IndexedDbSchemaVersion.parse(v) match
      case Right(ok) => ok
      case Left(e)   => throw new IllegalStateException(e.toString)

  private def mustStreamId(s: String): StreamId =
    StreamId.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustStreamType(s: String): StreamType =
    StreamType.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustEventId(s: String): EventId =
    EventId.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustEventType(s: String): EventType =
    EventType.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustContentType(s: String): ContentType =
    ContentType.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustGlobalPos(v: Long): GlobalPosition =
    GlobalPosition.parse(v).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustStreamVer(v: Long): StreamVersion =
    StreamVersion.parse(v).fold(e => throw new IllegalStateException(e.toString), identity)

  private def mustProjName(s: String): ProjectionName =
    ProjectionName.parse(s).fold(e => throw new IllegalStateException(e.toString), identity)

  /** Application/test harness edge discharging Kyo `Async` into a JS `Promise`.
    *
    * Justification (`CODING_STANDARDS.md` §2): this private browser E2E harness is a top-level
    * application entrypoint driven by Playwright `page.evaluate`, so it discharges Kyo effects to
    * JS `Promise` at the edge.
    */
  private def runToJsPromise(effect: js.Dynamic < Async): js.Promise[js.Dynamic] =
    val p = ScalaPromise[js.Dynamic]()
    import AllowUnsafe.embrace.danger
    val wired: Unit < Async = effect.map { v =>
      val _ = p.trySuccess(v)
    }
    val fiber = Sync.Unsafe.evalOrThrow(Fiber.initUnscoped(wired))
    val _ = fiber.unsafe.onComplete {
      case Result.Success(_)   => ()
      case Result.Failure(err) =>
        val _ = p.tryFailure(new RuntimeException(s"Kyo failure: $err"))
      case Result.Panic(err) =>
        val _ = p.tryFailure(err)
    }
    p.future.toJSPromise(using scala.scalajs.concurrent.JSExecutionContext.Implicits.queue)

  private def makeConfig(
      dbName: String,
      channelName: String,
      schemaVersion: Long,
      extraStores: Chunk[String] = Chunk.empty
  ): IndexedDbConfig =
    val stores = Chunk("account_balances", "account_summaries") ++ extraStores
    IndexedDbConfig
      .parse(
        database = mustDb(dbName),
        clock = fixedClock,
        schemaVersion = mustVer(schemaVersion),
        projectionStores = stores.map(s => ProjectionStoreSpec(mustStore(s))),
        broadcastChannel = Maybe.Present(mustChannel(channelName))
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  /** Named ES module factory exported to the HTML bootstrap (`globalThis.__eventingHarness`). */
  @JSExportTopLevel("createEventingHarness")
  def createEventingHarness(): js.Dynamic =
    js.Dynamic.literal(
      tabBOpenAndSubscribe = (dbName: String, channelName: String) =>
        runToJsPromise(tabBOpenAndSubscribe(dbName, channelName)),
      tabAPhase2WriteAndRollback = (dbName: String, channelName: String) =>
        runToJsPromise(tabAPhase2WriteAndRollback(dbName, channelName)),
      tabBReadNotifications = () => runToJsPromise(tabBReadNotifications()),
      tabAHoldWriterBarrier = (dbName: String) => runToJsPromise(tabAHoldWriterBarrier(dbName)),
      tabAReleaseWriterBarrier = () => runToJsPromise(tabAReleaseWriterBarrier()),
      tabPrepareRaceStore = (dbName: String, channelName: String) =>
        runToJsPromise(tabPrepareRaceStore(dbName, channelName)),
      tabStartRaceAppend =
        (eventId: String, amount: Double) => tabStartRaceAppend(eventId, amount.toLong),
      tabAPhase5VerifyAfterReload = (dbName: String, channelName: String) =>
        runToJsPromise(tabAPhase5VerifyAfterReload(dbName, channelName)),
      tabAPhase6TriggerVersionChange = (dbName: String, channelName: String) =>
        runToJsPromise(tabAPhase6TriggerVersionChange(dbName, channelName)),
      tabBInspectAfterVersionChange = () => runToJsPromise(tabBInspectAfterVersionChange())
    )

  /** Phase 1: Tab B opens v1 store and subscribes on `BroadcastChannel`. */
  private def tabBOpenAndSubscribe(dbName: String, channelName: String): js.Dynamic < Async =
    val cfg = makeConfig(dbName, channelName, 1L)
    Abort
      .run[IndexedDbOpenError](IndexedDbStore.open(cfg))
      .flatMap {
        case Result.Success(store) =>
          for
            _ <- Sync.defer {
              tabBStoreRef.set(Some(store))
              tabBNotifsRef.set(Vector.empty)
            }
            _ <- store.subscribe { notif =>
              Sync.defer {
                val _ = tabBNotifsRef.updateAndGet(_ :+ notif)
              }
            }
            avail <- store.isBroadcastAvailable
          yield js.Dynamic.literal(broadcastAvailable = avail)
        case Result.Failure(err) =>
          Sync.defer(throw new RuntimeException(s"tabB open failed: $err"))
        case Result.Panic(err) =>
          Sync.defer(throw err)
      }

  /** Phase 2: Tab A writes canonical JSON + binary slice events with sequential Put/Delete inline
    * projections, verifies atomic rollback on projection cap error, saves checkpoint & binary
    * snapshot, and posts hostile untrusted BroadcastChannel messages to confirm filtering.
    */
  private def tabAPhase2WriteAndRollback(dbName: String, channelName: String): js.Dynamic < Async =
    val balStore = mustStore("account_balances")
    val sumStore = mustStore("account_summaries")
    val cfg = makeConfig(dbName, channelName, 1L)

    val projA = IndexedDbInlineProjection(
      keysToRead = _ => Chunk(IdbProjectionKey(balStore, "acct-42")),
      project = (events, snap) =>
        val prev = snap.get(IdbProjectionKey(balStore, "acct-42")) match
          case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
          case _                                                                  => 0L
        val delta = events.foldLeft(0L) { (acc, e) =>
          e.data match
            case Payload.Json(Structure.Value.Record(fields)) =>
              fields.toMap.get("amount") match
                case Some(Structure.Value.Integer(n)) => acc + n
                case _                                => acc
            case _ => acc
        }
        Right(
          Chunk(
            IdbProjectionOp.Put(
              balStore,
              "acct-42",
              IdbProjectionValue.Json(Structure.Value.BigNum(BigDecimal(prev + delta)))
            ),
            IdbProjectionOp.Delete(balStore, "obsolete")
          )
        )
    )

    val projB = IndexedDbInlineProjection(
      keysToRead =
        _ => Chunk(IdbProjectionKey(balStore, "acct-42"), IdbProjectionKey(balStore, "obsolete")),
      project = (_, snap) =>
        val bal = snap.get(IdbProjectionKey(balStore, "acct-42")) match
          case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n
          case _                                                                  => -1L
        val deletedObserved = snap.get(IdbProjectionKey(balStore, "obsolete")).isEmpty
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
                      "deletedObserved" -> Structure.Value.Bool(deletedObserved)
                    )
                  )
                )
              )
            )
          )
    )

    val effect = Scope.run {
      for
        base <- IndexedDbStore.scoped(cfg)
        // Seed "obsolete" key directly inside raw browser IndexedDB before running projections
        _ <- seedObsoleteKey(dbName)
        store = base.withInlineProjection(projA).withInlineProjection(projB)
        s1 = mustStreamId("acct-42")
        backing = Chunk[Byte](97.toByte, 0x00.toByte, 0x7f.toByte, 0xff.toByte, 98.toByte)
        slice = backing.drop(1).take(3)
        binPayload = Payload.Binary(slice, mustContentType("application/octet-stream"))
        jsonPayload = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "amount" -> Structure.Value.BigNum(BigDecimal(500)),
              "whole" -> Structure.Value.BigNum(BigDecimal(1))
            )
          )
        )
        meta = EventMetadata(
          correlationId = Maybe.Present(
            CorrelationId
              .parse("corr-e2e")
              .fold(e => throw new IllegalStateException(e.toString), identity)
          ),
          custom = Map("tab" -> "A")
        )
        firstRes <- store.eventStore.append(
          s1,
          ExpectedVersion.NoStream,
          Chunk(
            ProposedEvent(
              mustEventId("e2e-1"),
              mustEventType("Deposited"),
              payload = jsonPayload,
              metadata = meta
            ),
            ProposedEvent(mustEventId("e2e-2"), mustEventType("Receipt"), payload = binPayload)
          ),
          Maybe.Present(mustStreamType("account"))
        )
        // Trigger cap rollback via projection B (must leave balance=500, stream version=2)
        capErr <- Abort.run[EventStoreError](
          store.eventStore.append(
            s1,
            ExpectedVersion.Exact(mustStreamVer(2L)),
            Chunk(
              ProposedEvent(
                mustEventId("e2e-cap"),
                mustEventType("Deposited"),
                payload = Payload.Json(
                  Structure.Value.Record(Chunk("amount" -> Structure.Value.Integer(200L)))
                )
              )
            )
          )
        )
        _ <- store.checkpointStore.save(mustProjName("e2e-cp"), mustGlobalPos(2L))
        _ <- store.snapshotStore.save(
          Snapshot(s1, mustStreamVer(2L), SchemaVersion.first, binPayload, fixedTs)
        )
        // Post hostile/other-DB BroadcastChannel messages to verify Tab B ignores them cleanly
        _ <- Sync.defer {
          val ctor = js.Dynamic.global.selectDynamic("BroadcastChannel")
          val ch = js.Dynamic.newInstance(ctor)(channelName)
          val _ = ch.postMessage(12345)
          val _ = ch.postMessage("malformed-json")
          val _ = ch.postMessage(
            "{\"database\":\"other-db\",\"stream_id\":\"s\",\"first_position\":\"1\",\"last_position\":\"1\",\"stream_version\":\"1\"}"
          )
          val _ = ch.close()
        }
        bal <- store.readProjection(balStore, "acct-42")
        sum <- store.readProjection(sumStore, "acct-42")
        obsolete <- store.readProjection(balStore, "obsolete")
      yield
        val rollbackName = capErr match
          case Result.Failure(EventStoreError.InvalidStream(_, _)) => "InvalidStream"
          case other                                               => other.toString
        val balNum = bal match
          case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n.toDouble
          case _                                                                  => -1.0
        val (sumDoubled, sumDeleted) = sum match
          case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Record(fields))) =>
            val m = fields.toMap
            val d = m.get("doubled") match
              case Some(Structure.Value.Integer(n)) => n.toDouble
              case _                                => -1.0
            val del = m.get("deletedObserved") match
              case Some(Structure.Value.Bool(b)) => b
              case _                             => false
            (d, del)
          case _ => (-1.0, false)
        js.Dynamic.literal(
          committedEvents = firstRes.recordedEvents.length,
          rollbackError = rollbackName,
          balanceAfterRollback = balNum,
          summaryDoubled = sumDoubled,
          summaryDeletedObserved = sumDeleted,
          obsoleteAbsent = obsolete.isEmpty
        )
    }

    Abort.run[IndexedDbOpenError | EventStoreError](effect).flatMap {
      case Result.Success(v)   => Sync.defer(v)
      case Result.Failure(err) => Sync.defer(throw new RuntimeException(s"phase2 failed: $err"))
      case Result.Panic(err)   => Sync.defer(throw err)
    }

  private def seedObsoleteKey(dbName: String): Unit < Async =
    Async.fromFuture {
      val p = ScalaPromise[Unit]()
      val req = js.Dynamic.global.indexedDB.open(dbName, 1.0)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val tx = db.transaction(js.Array("account_balances"), "readwrite")
        val _ = tx
          .objectStore("account_balances")
          .put(js.Dynamic.literal(json = "\"old\""), "obsolete")
        tx.oncomplete = (_: js.Any) =>
          val _ = db.close()
          val _ = p.trySuccess(())
        tx.onerror = (_: js.Any) =>
          val _ = db.close()
          val _ = p.tryFailure(new RuntimeException("seedObsoleteKey failed"))
      req.onerror = (_: js.Any) =>
        val _ = p.tryFailure(new RuntimeException("seedObsoleteKey open failed"))
      p.future
    }

  /** Phase 3: Read Tab B's accumulated cross-tab `CommitNotification`s. */
  private def tabBReadNotifications(): js.Dynamic < Async =
    Sync.defer {
      val list = tabBNotifsRef.get()
      val arr = js.Array[js.Dynamic]()
      list.foreach { n =>
        val _ = arr.push(
          js.Dynamic.literal(
            database = n.database.asString,
            streamId = n.streamId.value,
            streamType = n.streamType.fold("")(_.value),
            firstPosition = n.firstPosition.toLong.toDouble,
            lastPosition = n.lastPosition.toLong.toDouble,
            streamVersion = n.streamVersion.toLong.toDouble
          )
        )
      }
      js.Dynamic.literal(count = list.length, notifications = arr)
    }

  /** Phase 4 (barrier acquire): Holds an active raw `readwrite` transaction on `eventing_events` by
    * chaining `count()` requests inside `onsuccess` until `tabAReleaseWriterBarrier()` runs.
    */
  private def tabAHoldWriterBarrier(dbName: String): js.Dynamic < Async =
    Async.fromFuture {
      val ready = ScalaPromise[js.Dynamic]()
      val done = ScalaPromise[Unit]()
      barrierHoldRef.set(true)
      barrierDoneRef.set(Some(done))
      val req = js.Dynamic.global.indexedDB.open(dbName, 1.0)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        barrierDbRef.set(Some(db))
        val tx = db.transaction(js.Array("eventing_events"), "readwrite")
        val store = tx.objectStore("eventing_events")
        def keepAlive(): Unit =
          if barrierHoldRef.get() then
            val cReq = store.count()
            cReq.onsuccess = (_: js.Any) =>
              val _ = ready.trySuccess(js.Dynamic.literal(barrierHeld = true))
              keepAlive()
            cReq.onerror = (_: js.Any) =>
              val _ = ready.tryFailure(new RuntimeException("barrier count failed"))
        tx.oncomplete = (_: js.Any) =>
          val _ = db.close()
          barrierDbRef.set(None)
          val _ = done.trySuccess(())
        tx.onabort = (_: js.Any) =>
          val _ = db.close()
          barrierDbRef.set(None)
          val _ = done.trySuccess(())
        keepAlive()
      req.onerror = (_: js.Any) =>
        val _ = ready.tryFailure(new RuntimeException("barrier open failed"))
      ready.future
    }

  /** Phase 4 (barrier release): Releases the held writer lock so both queued transactions run. */
  private def tabAReleaseWriterBarrier(): js.Dynamic < Async =
    Sync.defer(barrierHoldRef.set(false)).flatMap { _ =>
      barrierDoneRef.get() match
        case Some(done) =>
          Async.fromFuture(done.future).map(_ => js.Dynamic.literal(released = true))
        case None =>
          Sync.defer(js.Dynamic.literal(released = true))
    }

  /** Phase 4 (prepare): Opens this tab's `IndexedDbStore` BEFORE the writer barrier is acquired so
    * `open`'s schema validation transaction does not queue behind the writer barrier.
    */
  private def tabPrepareRaceStore(dbName: String, channelName: String): js.Dynamic < Async =
    val cfg = makeConfig(dbName, channelName, 1L)
    Abort
      .run[IndexedDbOpenError](IndexedDbStore.open(cfg))
      .flatMap {
        case Result.Success(store) =>
          Sync.defer {
            raceStoreRef.set(Some(store))
            js.Dynamic.literal(prepared = true)
          }
        case Result.Failure(err) =>
          Sync.defer(throw new RuntimeException(s"race prepare open failed: $err"))
        case Result.Panic(err) =>
          Sync.defer(throw err)
      }

  /** Phase 4 (concurrent racer): Starts `append(acct-42, Exact(2))` on the prepared store while the
    * writer barrier is held, resolving `{ queued: true }` while the append is blocked behind the
    * barrier, and returning `{ queued: Promise, result: Promise }`.
    */
  private def tabStartRaceAppend(
      eventId: String,
      amount: Long
  ): js.Dynamic =
    val queuedPromise = ScalaPromise[Boolean]()
    val resultPromise = ScalaPromise[js.Dynamic]()

    val runEff: Unit < Async =
      raceStoreRef.get() match
        case None =>
          Sync.defer {
            val _ = queuedPromise.trySuccess(false)
            val _ = resultPromise.tryFailure(new RuntimeException("race store was not prepared"))
          }
        case Some(store) =>
          val appendStarted = new AtomicBoolean(false)
          val appendFinished = new AtomicBoolean(false)
          for
            // Fork append immediately so its IDBTransaction queues onto eventing_events while
            // the writer barrier is held, then verify the append genuinely started AND has NOT
            // finished while the barrier is still held before signalling queued.
            fiber <- Fiber.initUnscoped(
              Sync.defer(appendStarted.set(true)).flatMap { _ =>
                Abort
                  .run[EventStoreError](
                    store.eventStore.append(
                      mustStreamId("acct-42"),
                      ExpectedVersion.Exact(mustStreamVer(2L)),
                      Chunk(
                        ProposedEvent(
                          mustEventId(eventId),
                          mustEventType("Deposited"),
                          payload = Payload.Json(
                            Structure.Value.Record(
                              Chunk("amount" -> Structure.Value.Integer(amount))
                            )
                          )
                        )
                      )
                    )
                  )
                  .map { res =>
                    appendFinished.set(true)
                    res
                  }
              }
            )
            // Yield so the forked fiber has called db.transaction("eventing_events", "readwrite")
            _ <- Async.fromFuture {
              val tick = ScalaPromise[Unit]()
              val _ = js.Dynamic.global.setTimeout(() => tick.trySuccess(()), 25)
              tick.future
            }
            _ <- Sync.defer {
              val _ = queuedPromise.trySuccess(appendStarted.get() && !appendFinished.get())
            }
            res <- fiber.getResult
            _ <- store.close
            _ <- Sync.defer {
              raceStoreRef.set(None)
              val out: js.Dynamic = res match
                case Result.Success(Result.Success(appended)) =>
                  js.Dynamic.literal(
                    outcome = "won",
                    eventId = eventId,
                    version = appended.nextExpectedVersion.fold(0L)(_.toLong).toDouble
                  )
                case Result.Success(
                      Result.Failure(EventStoreError.ConcurrencyConflict(_, _, actual))
                    ) =>
                  js.Dynamic.literal(
                    outcome = "conflict",
                    eventId = eventId,
                    actual = actual.fold(0L)(_.toLong).toDouble
                  )
                case other =>
                  js.Dynamic.literal(outcome = s"error:$other", eventId = eventId)
              val _ = resultPromise.trySuccess(out)
            }
          yield ()

    val _ = runToJsPromise(runEff.map(_ => js.Dynamic.literal()))
    val ec = scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
    js.Dynamic.literal(
      queued = queuedPromise.future.toJSPromise(using ec),
      result = resultPromise.future.toJSPromise(using ec)
    )

  /** Phase 5: Runs after `pageA.reload()` — verifies durable Chromium `indexedDB` recovery plus
    * bidirectional MoonBit v0.5.0 schema-format-1 interoperability.
    */
  private def tabAPhase5VerifyAfterReload(dbName: String, channelName: String): js.Dynamic < Async =
    val balStore = mustStore("account_balances")
    val sumStore = mustStore("account_summaries")
    val cfg = makeConfig(dbName, channelName, 1L)
    val expectedBin = Chunk[Byte](0x00.toByte, 0x7f.toByte, 0xff.toByte)
    val expectedBinPayload =
      Payload.Binary(expectedBin, mustContentType("application/octet-stream"))

    val effect = for
      reloaded <- Scope.run {
        for
          store <- IndexedDbStore.scoped(cfg)
          evs <- store.eventStore.readStream(mustStreamId("acct-42"))
          cp <- store.checkpointStore.load(mustProjName("e2e-cp"))
          snap <- store.snapshotStore.load(mustStreamId("acct-42"))
          bal <- store.readProjection(balStore, "acct-42")
          sum <- store.readProjection(sumStore, "acct-42")
        yield (evs, cp, snap, bal, sum)
      }
      // Inspect raw IndexedDB schema & wire records written by Scala for MoonBit v0.5.0 compatibility
      wireValid <- verifyRawScalaWireSchema(dbName)
      // Bidirectional interop: seed a MoonBit v0.5.0 format-1 DB and open/read/append with Scala
      moonbitInterop <- verifyMoonBitV050Interop(s"$dbName-moonbit-interop")
    yield
      val (evs, cp, snap, bal, sum) = reloaded
      val expectedEv0Data = Payload.Json(
        Structure.Value.Record(
          Chunk(
            "amount" -> Structure.Value.Integer(500L),
            "whole" -> Structure.Value.Integer(1L)
          )
        )
      )
      val ev0MetaMatch = evs.nonEmpty &&
        evs(0).metadata.correlationId.exists(_.value == "corr-e2e") &&
        evs(0).metadata.custom == Map("tab" -> "A")
      val ev0CanonicalJsonMatch = evs.nonEmpty && evs(0).data == expectedEv0Data
      val binMatch = evs.length >= 2 && evs(1).data == expectedBinPayload
      val ev2RaceMatch = evs.length == 3 &&
        (evs(2).eventId.value == "race-A" || evs(2).eventId.value == "race-B") &&
        evs(2).streamVersion.toLong == 3L
      val snapMatch = snap.exists(_.payload == expectedBinPayload)
      val balNum = bal match
        case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Integer(n))) => n.toDouble
        case _                                                                  => -1.0
      val sumDoubled = sum match
        case Maybe.Present(IdbProjectionValue.Json(Structure.Value.Record(fields))) =>
          fields.toMap.get("doubled") match
            case Some(Structure.Value.Integer(n)) => n.toDouble
            case _                                => -1.0
        case _ => -1.0
      js.Dynamic.literal(
        reloadEventCount = evs.length,
        reloadEv0MetaMatch = ev0MetaMatch,
        reloadEv0CanonicalJsonMatch = ev0CanonicalJsonMatch,
        reloadBinaryMatch = binMatch,
        reloadEv2RaceMatch = ev2RaceMatch,
        reloadCheckpoint = cp.fold(-1L)(_.toLong).toDouble,
        reloadSnapshotMatch = snapMatch,
        reloadBalance = balNum,
        reloadSummaryDoubled = sumDoubled,
        scalaWireSchemaValid = wireValid,
        moonbitInteropReadCount = moonbitInterop._1,
        moonbitInteropDecodedValid = moonbitInterop._2,
        moonbitInteropAppendedVersion = moonbitInterop._3.toDouble
      )

    Abort.run[IndexedDbOpenError | EventStoreError](effect).flatMap {
      case Result.Success(v)   => Sync.defer(v)
      case Result.Failure(err) => Sync.defer(throw new RuntimeException(s"phase5 failed: $err"))
      case Result.Panic(err)   => Sync.defer(throw err)
    }

  private def verifyRawScalaWireSchema(dbName: String): Boolean < Async =
    Async.fromFuture {
      val p = ScalaPromise[Boolean]()
      val req = js.Dynamic.global.indexedDB.open(dbName, 1.0)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val tx = db.transaction(js.Array("eventing_meta", "eventing_events"), "readonly")
        val evStore = tx.objectStore("eventing_events")
        val kpOk = evStore.selectDynamic("keyPath").asInstanceOf[String] == "global_pos_key"
        val eidIdx = evStore.index("by_event_id")
        val eidOk =
          eidIdx.selectDynamic("keyPath").asInstanceOf[String] == "event_id" &&
            eidIdx.selectDynamic("unique").asInstanceOf[Boolean]
        val metaReq = tx.objectStore("eventing_meta").get("schema")
        val allReq = evStore.getAll()
        val metaOk = new AtomicBoolean(false)
        val rowsOk = new AtomicBoolean(false)
        metaReq.onsuccess = (_: js.Any) =>
          val m = metaReq.selectDynamic("result")
          metaOk.set(
            !js.isUndefined(m) &&
              js.Dynamic.global.Boolean(m) == (true: js.Any) &&
              m.selectDynamic("schema_format_version").asInstanceOf[Double] == 1.0
          )
        allReq.onsuccess = (_: js.Any) =>
          val rows = allReq.selectDynamic("result").asInstanceOf[js.Array[js.Dynamic]]
          if rows.length == 3 then
            val r0 = rows(0)
            val r1 = rows(1)
            val gpk = r0.selectDynamic("global_pos_key").asInstanceOf[Uint8Array]
            val jsonTag = r0.selectDynamic("payload").selectDynamic("json").asInstanceOf[String]
            val binBytes =
              r1.selectDynamic("payload")
                .selectDynamic("binary")
                .selectDynamic("bytes")
                .asInstanceOf[Uint8Array]
            rowsOk.set(
              gpk.length == 8 &&
                gpk.buffer.byteLength == 8 &&
                jsonTag.contains("\"amount\":500") &&
                binBytes.length == 3 &&
                binBytes.buffer.byteLength == 3
            )
        tx.oncomplete = (_: js.Any) =>
          val _ = db.close()
          val _ = p.trySuccess(kpOk && eidOk && metaOk.get() && rowsOk.get())
        tx.onerror = (_: js.Any) =>
          val _ = db.close()
          val _ = p.trySuccess(false)
      req.onerror = (_: js.Any) =>
        val _ = p.trySuccess(false)
      p.future
    }

  private def verifyMoonBitV050Interop(
      dbName: String
  ): (Int, Boolean, Long) < (Async & Abort[IndexedDbOpenError | EventStoreError]) =
    val seedEff: Unit < Async = Async.fromFuture {
      val p = ScalaPromise[Unit]()
      val req = js.Dynamic.global.indexedDB.open(dbName, 1.0)
      req.onupgradeneeded = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val tx = req.selectDynamic("transaction")
        val _ = db.createObjectStore("eventing_meta")
        val evStore =
          db.createObjectStore("eventing_events", js.Dynamic.literal(keyPath = "global_pos_key"))
        val _ = evStore.createIndex(
          "by_stream_version",
          js.Array("stream_id", "stream_version_key"),
          js.Dynamic.literal(unique = true)
        )
        val _ = evStore.createIndex("by_event_id", "event_id", js.Dynamic.literal(unique = true))
        val _ = evStore.createIndex(
          "by_stream_type_pos",
          js.Array("stream_type", "global_pos_key"),
          js.Dynamic.literal(unique = false)
        )
        val _ = db.createObjectStore("eventing_checkpoints")
        val _ = db.createObjectStore("eventing_snapshots")
        val _ = tx
          .objectStore("eventing_meta")
          .put(js.Dynamic.literal(schema_format_version = 1), "schema")
        val k1 = new Uint8Array(8)
        k1(7) = 1
        val mbEvent = js.Dynamic.literal(
          global_pos_key = k1,
          global_position = "1",
          stream_id = "mb-s1",
          stream_type = "account",
          stream_version_key = new Uint8Array(k1),
          stream_version = "1",
          event_id = "mb-e1",
          event_type = "Opened",
          schema_version = 1,
          recorded_at = "1700000000000",
          metadata = js.Dynamic.literal(custom = js.Array(js.Array("origin", "moonbit-v0.5.0"))),
          payload = js.Dynamic.literal(json = "{\"balance\":100}")
        )
        val _ = tx.objectStore("eventing_events").add(mbEvent)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val _ = db.close()
        val _ = p.trySuccess(())
      req.onerror = (_: js.Any) =>
        val _ = p.tryFailure(new RuntimeException("moonbit interop seed failed"))
      p.future
    }

    val cfg = IndexedDbConfig
      .parse(database = mustDb(dbName), clock = fixedClock)
      .fold(e => throw new IllegalStateException(e.toString), identity)

    for
      _ <- seedEff
      pair <- Scope.run {
        for
          store <- IndexedDbStore.scoped(cfg)
          initial <- store.eventStore.readAll()
          appended <- store.eventStore.append(
            mustStreamId("mb-s1"),
            ExpectedVersion.Exact(mustStreamVer(1L)),
            Chunk(
              ProposedEvent(
                mustEventId("scala-e2"),
                mustEventType("Credited"),
                payload = Payload.Json(Structure.Value.Integer(50L))
              )
            )
          )
        yield
          val decodedValid = initial.length == 1 &&
            initial(0).eventId.value == "mb-e1" &&
            initial(0).streamType.exists(_.value == "account") &&
            initial(0).metadata.custom == Map("origin" -> "moonbit-v0.5.0") &&
            initial(0).data == Payload.Json(
              Structure.Value.Record(Chunk("balance" -> Structure.Value.Integer(100L)))
            )
          (initial.length, decodedValid, appended.nextExpectedVersion.fold(0L)(_.toLong))
      }
    yield pair

  /** Phase 6: Tab A opens schema version 2 while Tab B holds version 1 -> triggers versionchange.
    */
  private def tabAPhase6TriggerVersionChange(dbName: String, channelName: String): js.Dynamic <
    Async =
    val cfg2 = makeConfig(dbName, channelName, 2L, Chunk("audit_log"))
    Abort
      .run[IndexedDbOpenError](
        Scope.run {
          for
            store <- IndexedDbStore.scoped(cfg2)
            closed <- store.isClosed
          yield js.Dynamic.literal(upgradedToV2 = !closed)
        }
      )
      .flatMap {
        case Result.Success(v)   => Sync.defer(v)
        case Result.Failure(err) => Sync.defer(throw new RuntimeException(s"phase6 failed: $err"))
        case Result.Panic(err)   => Sync.defer(throw err)
      }

  /** Phase 6 (Tab B inspection): Verifies Tab B closed automatically with `VersionChange`,
    * `isBroadcastAvailable == false`, and post-close `readAll` fails with `StorageError`.
    */
  private def tabBInspectAfterVersionChange(): js.Dynamic < Async =
    tabBStoreRef.get() match
      case None =>
        Sync.defer(throw new RuntimeException("tabB store was not opened"))
      case Some(store) =>
        for
          closed <- store.isClosed
          reason <- store.closeReason
          avail <- store.isBroadcastAvailable
          opAfter <- Abort.run[EventStoreError](store.eventStore.readAll())
        yield
          val reasonStr = reason match
            case Maybe.Present(IndexedDbCloseReason.Explicit)      => "Explicit"
            case Maybe.Present(IndexedDbCloseReason.VersionChange) => "VersionChange"
            case Maybe.Present(IndexedDbCloseReason.Abnormal)      => "Abnormal"
            case Maybe.Absent                                      => "None"
          val postCloseFailed = opAfter match
            case Result.Failure(EventStoreError.StorageError(_)) => true
            case _                                               => false
          js.Dynamic.literal(
            closed = closed,
            closeReason = reasonStr,
            broadcastAvailable = avail,
            postCloseFailed = postCloseFailed
          )
end IndexedDbBrowserHarness
