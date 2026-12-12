package moonrockz.eventing.indexeddb

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kyo.Abort
import kyo.AllowUnsafe
import kyo.Async
import kyo.Chunk
import kyo.Clock
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.StreamId
import moonrockz.eventing.indexeddb.core.*
import scala.annotation.tailrec
import scala.concurrent.Promise as ScalaPromise
import scala.scalajs.js
import scala.scalajs.js.typedarray.ArrayBuffer
import scala.scalajs.js.typedarray.Uint8Array
import scala.util.control.NonFatal

/** Scala.js Web Platform implementation of `IdbBackend` backed by W3C IndexedDB.
  *
  * Enforces fail-closed schema ownership and structural drift guards on open, drives `IdbTxStep[A]`
  * requests sequentially and synchronously inside `IDBRequest.onsuccess` callbacks (preventing
  * premature W3C IndexedDB auto-commit across Kyo fiber rescheduling), classifies `eventing_events`
  * constraint violations via an in-transaction `by_event_id` probe, and maps all JS faults to typed
  * `IndexedDbOpenError` / `EventStoreError` values.
  */
final class BrowserIdbBackend private (
    val config: IndexedDbConfig,
    private val env: IdbEnvironment,
    private val db: js.Dynamic,
    private val closeReasonRef: AtomicReference[Maybe[IndexedDbCloseReason]]
) extends IdbBackend:

  override def isClosed: Boolean < Sync =
    Sync.defer(closeReasonRef.get().isDefined)

  override def closeReason: Maybe[IndexedDbCloseReason] < Sync =
    Sync.defer(closeReasonRef.get())

  override def close: Unit < Sync =
    Sync.defer {
      val transitioned =
        closeReasonRef.compareAndSet(Maybe.empty, Maybe.Present(IndexedDbCloseReason.Explicit))
      if transitioned then BrowserIdbBackend.safeCloseDb(db)
      ()
    }

  override def runTx[A](
      stores: Chunk[String],
      mode: IdbTxMode
  )(start: () => IdbTxStep[A]): A < (Async & Abort[EventStoreError]) =
    for
      closed <- isClosed
      _ <-
        if closed then Abort.fail(EventStoreError.StorageError("IndexedDB store is closed"))
        else Sync.defer(())
      scopedClock <- Clock.get
      outcome <- Async.fromFuture(executeTxFuture(stores, mode, start, scopedClock))
      value <- Abort.get(outcome)
    yield value

  private def executeTxFuture[A](
      stores: Chunk[String],
      mode: IdbTxMode,
      start: () => IdbTxStep[A],
      scopedClock: Clock
  ): scala.concurrent.Future[Either[EventStoreError, A]] =
    val promise = ScalaPromise[Either[EventStoreError, A]]()
    val txErrorRef = new AtomicReference[Option[EventStoreError]](None)
    val completedRef = new AtomicReference[Option[A]](None)
    val txRef = new AtomicReference[Option[js.Dynamic]](None)

    def failAndAbort(tx: js.Dynamic, err: EventStoreError): Unit =
      txErrorRef.compareAndSet(None, Some(err))
      BrowserIdbBackend.safeAbortTx(tx)

    try
      val jsStores = js.Array[String]()
      @tailrec
      def pushStores(i: Int): Unit =
        if i < stores.length then
          jsStores.push(stores(i))
          pushStores(i + 1)
      pushStores(0)

      val tx: js.Dynamic = mode match
        case IdbTxMode.ReadOnly =>
          db.transaction(jsStores, "readonly")
        case IdbTxMode.ReadWrite(durability) =>
          val opts = js.Dynamic.literal(durability = durability.asString)
          db.transaction(jsStores, "readwrite", opts)
      txRef.set(Some(tx))

      tx.oncomplete = (_: js.Any) =>
        completedRef.get() match
          case Some(v) =>
            val _ = promise.trySuccess(Right(v))
          case None =>
            val err = txErrorRef
              .get()
              .getOrElse(
                EventStoreError.StorageError("IndexedDB transaction completed without result")
              )
            val _ = promise.trySuccess(Left(err))

      tx.onabort = (_: js.Any) =>
        val err = txErrorRef
          .get()
          .getOrElse(
            EventStoreError.StorageError(
              BrowserIdbBackend.formatJsError(tx.selectDynamic("error"), "transaction aborted")
            )
          )
        val _ = promise.trySuccess(Left(err))

      tx.onerror = (_: js.Any) =>
        val err = txErrorRef
          .get()
          .getOrElse(
            EventStoreError.StorageError(
              BrowserIdbBackend.formatJsError(tx.selectDynamic("error"), "transaction error")
            )
          )
        val _ = promise.trySuccess(Left(err))

      def driveStep(step: IdbTxStep[A]): Unit =
        if txErrorRef.get().isDefined then ()
        else
          step match
            case IdbTxStep.Complete(value) =>
              completedRef.set(Some(value))
            case IdbTxStep.Abort(err) =>
              failAndAbort(tx, err)
            case IdbTxStep.SampleClock(clock, next) =>
              // Adapter boundary justification (CODING_STANDARDS.md §2): W3C IDBTransaction
              // auto-commits if control yields across a Kyo Async fiber suspension. Sampling the
              // admitted EventClock synchronously inside IDBRequest.onsuccess while restoring the
              // caller's scoped Kyo Clock preserves EventClock.fromKyoClock and exact commit order.
              // Condition to remove: if Kyo adds a non-unsafe synchronous Local-preserving runner
              // for JS DOM callbacks.
              val sampled: Result[Nothing, moonrockz.eventing.Timestamp] =
                try
                  import AllowUnsafe.embrace.danger
                  Sync.Unsafe.evalOrThrow(Abort.run(Clock.let(scopedClock)(clock.now)))
                catch case NonFatal(ex) => Result.Panic(ex)
              sampled match
                case Result.Success(ts) =>
                  try driveStep(next(ts))
                  catch
                    case NonFatal(ex) =>
                      failAndAbort(
                        tx,
                        EventStoreError.StorageError(
                          s"IndexedDB step failed after clock sample: ${Option(ex.getMessage).getOrElse(ex.toString)}"
                        )
                      )
                case Result.Panic(ex) =>
                  failAndAbort(
                    tx,
                    EventStoreError.StorageError(
                      s"EventClock failed inside transaction: ${Option(ex.getMessage).getOrElse(ex.toString)}"
                    )
                  )
            case IdbTxStep.Batch(requests, next) =>
              runBatchSequential(tx, requests, 0, Nil, next)

      def runBatchSequential(
          tx: js.Dynamic,
          requests: Chunk[IdbTxRequest],
          idx: Int,
          accRev: List[IdbTxResponse],
          next: Chunk[IdbTxResponse] => IdbTxStep[A]
      ): Unit =
        if txErrorRef.get().isDefined then ()
        else if idx >= requests.length then
          val responses = Chunk.from(accRev.reverse)
          try driveStep(next(responses))
          catch
            case NonFatal(ex) =>
              failAndAbort(
                tx,
                EventStoreError.StorageError(
                  s"IndexedDB step continuation failed: ${Option(ex.getMessage).getOrElse(ex.toString)}"
                )
              )
        else
          val reqSpec = requests(idx)
          def continueWith(resp: IdbTxResponse): Unit =
            runBatchSequential(tx, requests, idx + 1, resp :: accRev, next)

          try
            reqSpec match
              case IdbTxRequest.Get(storeName, key) =>
                val store = tx.objectStore(storeName)
                val idbReq = store.get(BrowserIdbBackend.encodeJsKey(key))
                idbReq.onsuccess = (_: js.Any) =>
                  val raw = idbReq.selectDynamic("result")
                  if BrowserIdbBackend.isNullOrUndefined(raw) then
                    continueWith(IdbTxResponse.Record(Maybe.empty))
                  else
                    BrowserIdbBackend.decodeJsRecord(storeName, raw) match
                      case Left(err)  => failAndAbort(tx, err)
                      case Right(rec) => continueWith(IdbTxResponse.Record(Maybe.Present(rec)))
                idbReq.onerror = (_: js.Any) =>
                  failAndAbort(
                    tx,
                    EventStoreError.StorageError(
                      BrowserIdbBackend.formatJsError(idbReq.selectDynamic("error"), "get failed")
                    )
                  )

              case IdbTxRequest.GetByIndex(storeName, indexName, key) =>
                val store = tx.objectStore(storeName)
                val idbReq = store.index(indexName).get(BrowserIdbBackend.encodeJsKey(key))
                idbReq.onsuccess = (_: js.Any) =>
                  val raw = idbReq.selectDynamic("result")
                  if BrowserIdbBackend.isNullOrUndefined(raw) then
                    continueWith(IdbTxResponse.Record(Maybe.empty))
                  else
                    BrowserIdbBackend.decodeJsRecord(storeName, raw) match
                      case Left(err)  => failAndAbort(tx, err)
                      case Right(rec) => continueWith(IdbTxResponse.Record(Maybe.Present(rec)))
                idbReq.onerror = (_: js.Any) =>
                  failAndAbort(
                    tx,
                    EventStoreError.StorageError(
                      BrowserIdbBackend.formatJsError(
                        idbReq.selectDynamic("error"),
                        "getByIndex failed"
                      )
                    )
                  )

              case IdbTxRequest.ReadCursor(storeName, indexOpt, range, direction, limitOpt) =>
                limitOpt match
                  case Maybe.Present(n) if n < 0 =>
                    failAndAbort(
                      tx,
                      EventStoreError.StorageError(s"invalid negative cursor limit: $n")
                    )
                  case Maybe.Present(0) =>
                    // Validate store and index handles before returning empty to match InMemoryIdbBackend.
                    val store = tx.objectStore(storeName)
                    val _ = indexOpt match
                      case Maybe.Present(idxName) => store.index(idxName)
                      case Maybe.Absent           => store
                    continueWith(IdbTxResponse.Records(Chunk.empty))
                  case _ =>
                    val store = tx.objectStore(storeName)
                    val target = indexOpt match
                      case Maybe.Present(idxName) => store.index(idxName)
                      case Maybe.Absent           => store
                    val jsRange = BrowserIdbBackend.encodeJsRange(env, range)
                    val idbReq = target.openCursor(jsRange, direction.asString)
                    val collected = new AtomicReference[List[IdbRecord]](Nil)
                    val countRef = new AtomicReference[Int](0)
                    idbReq.onsuccess = (_: js.Any) =>
                      val cursor = idbReq.selectDynamic("result")
                      if BrowserIdbBackend.isNullOrUndefined(cursor) then
                        continueWith(IdbTxResponse.Records(Chunk.from(collected.get().reverse)))
                      else
                        BrowserIdbBackend.decodeJsRecord(
                          storeName,
                          cursor.selectDynamic("value")
                        ) match
                          case Left(err)  => failAndAbort(tx, err)
                          case Right(rec) =>
                            val nextCount = countRef.get() + 1
                            countRef.set(nextCount)
                            collected.set(rec :: collected.get())
                            limitOpt match
                              case Maybe.Present(lim) if nextCount >= lim =>
                                continueWith(
                                  IdbTxResponse.Records(Chunk.from(collected.get().reverse))
                                )
                              case _ =>
                                cursor.continue()
                    idbReq.onerror = (_: js.Any) =>
                      failAndAbort(
                        tx,
                        EventStoreError.StorageError(
                          BrowserIdbBackend.formatJsError(
                            idbReq.selectDynamic("error"),
                            "cursor read failed"
                          )
                        )
                      )

              case IdbTxRequest.Add(storeName, keyOpt, value) =>
                executeWriteRequest(
                  tx,
                  storeName,
                  keyOpt,
                  value,
                  insertOnly = true,
                  continueWith
                )

              case IdbTxRequest.Put(storeName, keyOpt, value) =>
                executeWriteRequest(
                  tx,
                  storeName,
                  keyOpt,
                  value,
                  insertOnly = false,
                  continueWith
                )

              case IdbTxRequest.Delete(storeName, key) =>
                val store = tx.objectStore(storeName)
                val idbReq = store.delete(BrowserIdbBackend.encodeJsKey(key))
                idbReq.onsuccess = (_: js.Any) => continueWith(IdbTxResponse.Written)
                idbReq.onerror = (_: js.Any) =>
                  failAndAbort(
                    tx,
                    EventStoreError.StorageError(
                      BrowserIdbBackend.formatJsError(
                        idbReq.selectDynamic("error"),
                        "delete failed"
                      )
                    )
                  )
          catch
            case NonFatal(ex) =>
              failAndAbort(
                tx,
                EventStoreError.StorageError(
                  s"IndexedDB request failed: ${Option(ex.getMessage).getOrElse(ex.toString)}"
                )
              )

      def executeWriteRequest(
          tx: js.Dynamic,
          storeName: String,
          keyOpt: Maybe[IdbTxKey],
          value: IdbRecord,
          insertOnly: Boolean,
          continueWith: IdbTxResponse => Unit
      ): Unit =
        BrowserIdbBackend.encodeJsRecord(value) match
          case Left(err)    => failAndAbort(tx, err)
          case Right(jsVal) =>
            val store = tx.objectStore(storeName)
            val idbReq: js.Dynamic =
              if insertOnly then
                keyOpt match
                  case Maybe.Present(k) => store.add(jsVal, BrowserIdbBackend.encodeJsKey(k))
                  case Maybe.Absent     => store.add(jsVal)
              else
                keyOpt match
                  case Maybe.Present(k) => store.put(jsVal, BrowserIdbBackend.encodeJsKey(k))
                  case Maybe.Absent     => store.put(jsVal)

            idbReq.onsuccess = (_: js.Any) => continueWith(IdbTxResponse.Written)
            idbReq.onerror = (evObj: js.Dynamic) =>
              val reqErr = idbReq.selectDynamic("error")
              val errName = BrowserIdbBackend.jsErrorName(reqErr)
              if storeName == IdbSchemaConstants.eventsStoreName && errName == "ConstraintError"
              then
                value match
                  case IdbRecord.Event(evRec) =>
                    // Keep the transaction briefly active to classify ConstraintError by evidence:
                    // probe `by_event_id` so DuplicateEventId is distinguished cleanly from
                    // primary-key or `by_stream_version` collisions across both Chromium and
                    // fake-indexeddb without fragile exception-message matching.
                    try
                      evObj.preventDefault()
                      evObj.stopPropagation()
                    catch case NonFatal(_) => ()
                    try
                      val probe = store.index(IdbIndexNames.byEventId).get(evRec.eventId)
                      probe.onsuccess = (_: js.Any) =>
                        val existing = probe.selectDynamic("result")
                        val sameOwnerPk =
                          if BrowserIdbBackend.isNullOrUndefined(existing) then false
                          else
                            BrowserIdbBackend.jsBytesToChunk(
                              existing.selectDynamic("global_pos_key")
                            ) match
                              case Right(ownerPk) => ownerPk == evRec.globalPosKey
                              case Left(_)        => false
                        val isEventIdCollision =
                          !BrowserIdbBackend.isNullOrUndefined(existing) &&
                            (insertOnly || !sameOwnerPk)
                        val classified: EventStoreError =
                          if isEventIdCollision then
                            (StreamId.parse(evRec.streamId), EventId.parse(evRec.eventId)) match
                              case (Right(sid), Right(eid)) =>
                                EventStoreError.DuplicateEventId(sid, eid)
                              case _ =>
                                EventStoreError.StorageError(
                                  s"duplicate event_id '${evRec.eventId}' in eventing_events"
                                )
                          else
                            EventStoreError.StorageError(
                              s"IndexedDB constraint violation on eventing_events (primary key or stream_version collision)"
                            )
                        failAndAbort(tx, classified)
                      probe.onerror = (_: js.Any) =>
                        failAndAbort(
                          tx,
                          EventStoreError.StorageError(
                            BrowserIdbBackend.formatJsError(reqErr, "constraint violation")
                          )
                        )
                    catch
                      case NonFatal(_) =>
                        failAndAbort(
                          tx,
                          EventStoreError.StorageError(
                            BrowserIdbBackend.formatJsError(reqErr, "constraint violation")
                          )
                        )
                  case _ =>
                    failAndAbort(
                      tx,
                      EventStoreError.StorageError(
                        BrowserIdbBackend.formatJsError(reqErr, "constraint violation")
                      )
                    )
              else
                failAndAbort(
                  tx,
                  EventStoreError.StorageError(
                    BrowserIdbBackend.formatJsError(reqErr, "write failed")
                  )
                )

      driveStep(start())
    catch
      case NonFatal(ex) =>
        txRef.get().foreach(BrowserIdbBackend.safeAbortTx)
        val _ = promise.trySuccess(
          Left(
            EventStoreError.StorageError(
              s"IndexedDB transaction failed to start: ${Option(ex.getMessage).getOrElse(ex.toString)}"
            )
          )
        )

    promise.future
end BrowserIdbBackend

object BrowserIdbBackend:
  /** Opens a `BrowserIdbBackend` enforcing all schema-ownership, format-version, structural-drift,
    * `Blocked`, `VersionTooLow`, and `versionchange`/`Abnormal` lifecycle guards.
    *
    * If the calling Kyo fiber is interrupted while the open request is pending (for example while
    * blocked on an upgrade), `abandoned` is flipped immediately so any late `onupgradeneeded`
    * aborts before DDL and any late `onsuccess` closes the handle without leaking it.
    */
  def open(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global,
      onExternalClose: IndexedDbCloseReason => Unit = _ => ()
  ): BrowserIdbBackend < (Async & Abort[IndexedDbOpenError]) =
    Sync
      .defer(
        (
          new AtomicBoolean(false),
          new AtomicBoolean(false),
          new AtomicReference[Option[js.Dynamic]](None)
        )
      )
      .flatMap { case (abandoned, handedOff, openedDbRef) =>
        Sync.ensure {
          if !handedOff.get() then
            abandoned.set(true)
            openedDbRef.getAndSet(None).foreach(safeCloseDb)
        } {
          Async
            .fromFuture(openFuture(config, env, onExternalClose, abandoned, openedDbRef))
            .flatMap { outcome =>
              Sync
                .defer {
                  outcome match
                    case Right(_) => handedOff.set(true)
                    case Left(_)  => ()
                }
                .andThen(Abort.get(outcome))
            }
        }
      }

  /** Opens a `BrowserIdbBackend` managed by a Kyo `Scope` so the handle closes automatically on
    * scope exit, failure, or fiber cancellation.
    */
  def scoped(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global,
      onExternalClose: IndexedDbCloseReason => Unit = _ => ()
  ): BrowserIdbBackend < (Async & Scope & Abort[IndexedDbOpenError]) =
    Scope.acquireRelease(open(config, env, onExternalClose))(_.close)

  private def openFuture(
      config: IndexedDbConfig,
      env: IdbEnvironment,
      onExternalClose: IndexedDbCloseReason => Unit,
      abandoned: AtomicBoolean,
      openedDbRef: AtomicReference[Option[js.Dynamic]]
  ): scala.concurrent.Future[Either[IndexedDbOpenError, BrowserIdbBackend]] =
    val promise = ScalaPromise[Either[IndexedDbOpenError, BrowserIdbBackend]]()
    if !env.isAvailable then
      val _ = promise.trySuccess(
        Left(
          IndexedDbOpenError.Unavailable(
            "IndexedDB (IDBFactory) is not available in this runtime"
          )
        )
      )
      promise.future
    else
      val settled = new AtomicBoolean(false)
      val upgraded = new AtomicBoolean(false)
      val upgradeErrorRef = new AtomicReference[Option[IndexedDbOpenError]](None)
      val closeReasonRef = new AtomicReference[Maybe[IndexedDbCloseReason]](Maybe.empty)

      def finish(result: Either[IndexedDbOpenError, BrowserIdbBackend]): Unit =
        if settled.compareAndSet(false, true) then
          val _ = promise.trySuccess(result)

      def recordUpgradeFailure(tx: js.Dynamic, err: IndexedDbOpenError): Unit =
        upgradeErrorRef.compareAndSet(None, Some(err))
        safeAbortTx(tx)

      def createMissingProjectionStores(db: js.Dynamic): Unit =
        @tailrec
        def loop(idx: Int): Unit =
          if idx < config.projectionStores.length then
            val name = config.projectionStores(idx).name.asString
            if !domListContains(db.selectDynamic("objectStoreNames"), name) then
              val _ = db.createObjectStore(name)
            loop(idx + 1)
        loop(0)

      def bootstrapFreshSchema(db: js.Dynamic, tx: js.Dynamic): Unit =
        val _ = db.createObjectStore(IdbSchemaConstants.metaStoreName)
        val eventsStore = db.createObjectStore(
          IdbSchemaConstants.eventsStoreName,
          js.Dynamic.literal(keyPath = "global_pos_key")
        )
        val _ = eventsStore.createIndex(
          IdbIndexNames.byStreamVersion,
          js.Array("stream_id", "stream_version_key"),
          js.Dynamic.literal(unique = true)
        )
        val _ = eventsStore.createIndex(
          IdbIndexNames.byEventId,
          "event_id",
          js.Dynamic.literal(unique = true)
        )
        val _ = eventsStore.createIndex(
          IdbIndexNames.byStreamTypePos,
          js.Array("stream_type", "global_pos_key"),
          js.Dynamic.literal(unique = false)
        )
        val _ = db.createObjectStore(IdbSchemaConstants.checkpointsStoreName)
        val _ = db.createObjectStore(IdbSchemaConstants.snapshotsStoreName)
        createMissingProjectionStores(db)
        val metaObj =
          js.Dynamic.literal(schema_format_version = IdbSchemaConstants.currentSchemaFormatVersion)
        val _ = tx
          .objectStore(IdbSchemaConstants.metaStoreName)
          .put(metaObj, IdbSchemaConstants.schemaMetaKey)

      def attachAndResolve(db: js.Dynamic): Unit =
        if abandoned.get() then safeCloseDb(db)
        else
          openedDbRef.set(Some(db))
          if abandoned.get() then openedDbRef.getAndSet(None).foreach(safeCloseDb)
          else
            db.onversionchange = (_: js.Any) =>
              val transitioned = closeReasonRef.compareAndSet(
                Maybe.empty,
                Maybe.Present(IndexedDbCloseReason.VersionChange)
              )
              safeCloseDb(db)
              if transitioned then
                try onExternalClose(IndexedDbCloseReason.VersionChange)
                catch case NonFatal(_) => ()
            db.onclose = (_: js.Any) =>
              val transitioned = closeReasonRef.compareAndSet(
                Maybe.empty,
                Maybe.Present(IndexedDbCloseReason.Abnormal)
              )
              if transitioned then
                try onExternalClose(IndexedDbCloseReason.Abnormal)
                catch case NonFatal(_) => ()
            finish(Right(new BrowserIdbBackend(config, env, db, closeReasonRef)))

      try
        val req = env.indexedDB.open(config.database.asString, config.schemaVersion.toLong.toDouble)

        req.onblocked = (_: js.Any) =>
          abandoned.set(true)
          finish(
            Left(
              IndexedDbOpenError.Blocked(
                "IndexedDB open blocked by another open connection"
              )
            )
          )

        req.onupgradeneeded = (ev: js.Dynamic) =>
          upgraded.set(true)
          val db = req.selectDynamic("result")
          val tx = req.selectDynamic("transaction")
          if abandoned.get() then
            // Abandoned after `onblocked`: abort immediately before reading metadata or doing DDL
            // so the database version and schema remain untouched.
            safeAbortTx(tx)
          else
            try
              val oldVersion: Double =
                if isNullOrUndefined(ev) then 0.0
                else
                  val rawOld = ev.selectDynamic("oldVersion")
                  if js.typeOf(rawOld) == "number" then rawOld.asInstanceOf[Double] else 0.0
              if oldVersion == 0.0 then bootstrapFreshSchema(db, tx)
              else
                validateInternalSchema(db, tx) match
                  case Left(err) =>
                    recordUpgradeFailure(tx, err)
                  case Right(()) =>
                    val metaReq =
                      tx.objectStore(IdbSchemaConstants.metaStoreName)
                        .get(IdbSchemaConstants.schemaMetaKey)
                    metaReq.onsuccess = (_: js.Any) =>
                      if abandoned.get() then safeAbortTx(tx)
                      else
                        parseSchemaFormatVersion(metaReq.selectDynamic("result")) match
                          case Left(err) =>
                            recordUpgradeFailure(tx, err)
                          case Right(_) =>
                            try createMissingProjectionStores(db)
                            catch
                              case NonFatal(ex) =>
                                recordUpgradeFailure(
                                  tx,
                                  IndexedDbOpenError.UpgradeAborted(
                                    Option(ex.getMessage).getOrElse(ex.toString)
                                  )
                                )
                    metaReq.onerror = (_: js.Any) =>
                      recordUpgradeFailure(
                        tx,
                        IndexedDbOpenError.UpgradeAborted(
                          formatJsError(
                            metaReq.selectDynamic("error"),
                            "schema metadata read failed"
                          )
                        )
                      )
            catch
              case NonFatal(ex) =>
                recordUpgradeFailure(
                  tx,
                  IndexedDbOpenError.UpgradeAborted(
                    Option(ex.getMessage).getOrElse(ex.toString)
                  )
                )

        req.onerror = (_: js.Any) =>
          if !settled.get() then
            upgradeErrorRef.get() match
              case Some(err) => finish(Left(err))
              case None      =>
                val reqErr = req.selectDynamic("error")
                val errName = jsErrorName(reqErr)
                if errName == "VersionError" then
                  lookupExistingVersionReadOnly(env.indexedDB, config.database.asString) {
                    existing =>
                      finish(
                        Left(
                          IndexedDbOpenError.VersionTooLow(
                            requested = config.schemaVersion.toLong,
                            existing = existing
                          )
                        )
                      )
                  }
                else if errName == "AbortError" then
                  finish(
                    Left(
                      IndexedDbOpenError.UpgradeAborted(
                        formatJsError(reqErr, "IndexedDB upgrade aborted")
                      )
                    )
                  )
                else
                  finish(
                    Left(
                      IndexedDbOpenError.StorageError(
                        formatJsError(reqErr, "IndexedDB open failed")
                      )
                    )
                  )

        req.onsuccess = (_: js.Any) =>
          val db = req.selectDynamic("result")
          if abandoned.get() || settled.get() then safeCloseDb(db)
          else
            checkInternalStoreNames(db) match
              case Left(err) =>
                safeCloseDb(db)
                finish(Left(err))
              case Right(()) =>
                if upgraded.get() then
                  checkProjectionStoreNames(db, config) match
                    case Left(err) =>
                      safeCloseDb(db)
                      finish(Left(err))
                    case Right(()) =>
                      attachAndResolve(db)
                else
                  try
                    val readStores = js.Array(
                      IdbSchemaConstants.metaStoreName,
                      IdbSchemaConstants.eventsStoreName,
                      IdbSchemaConstants.checkpointsStoreName,
                      IdbSchemaConstants.snapshotsStoreName
                    )
                    val tx = db.transaction(readStores, "readonly")
                    validateInternalSchema(db, tx) match
                      case Left(err) =>
                        safeAbortTx(tx)
                        safeCloseDb(db)
                        finish(Left(err))
                      case Right(()) =>
                        val metaReq =
                          tx.objectStore(IdbSchemaConstants.metaStoreName)
                            .get(IdbSchemaConstants.schemaMetaKey)
                        metaReq.onsuccess = (_: js.Any) =>
                          parseSchemaFormatVersion(metaReq.selectDynamic("result")) match
                            case Left(err) =>
                              safeCloseDb(db)
                              finish(Left(err))
                            case Right(_) =>
                              checkProjectionStoreNames(db, config) match
                                case Left(err) =>
                                  safeCloseDb(db)
                                  finish(Left(err))
                                case Right(()) =>
                                  attachAndResolve(db)
                        metaReq.onerror = (_: js.Any) =>
                          safeCloseDb(db)
                          finish(
                            Left(
                              IndexedDbOpenError.StorageError(
                                formatJsError(
                                  metaReq.selectDynamic("error"),
                                  "failed to read schema_format_version"
                                )
                              )
                            )
                          )
                  catch
                    case NonFatal(ex) =>
                      safeCloseDb(db)
                      finish(
                        Left(
                          IndexedDbOpenError.StorageError(
                            Option(ex.getMessage).getOrElse(ex.toString)
                          )
                        )
                      )
      catch
        case NonFatal(ex) =>
          finish(
            Left(
              IndexedDbOpenError.Unavailable(Option(ex.getMessage).getOrElse(ex.toString))
            )
          )

      promise.future

  /** Read-only `indexedDB.databases()` lookup used to populate `VersionTooLow.existing` without
    * issuing an unversioned `indexedDB.open` (which can recreate deleted DBs or block on upgrades).
    */
  private def lookupExistingVersionReadOnly(
      idb: js.Dynamic,
      dbName: String
  )(onDone: Maybe[Long] => Unit): Unit =
    if js.typeOf(idb.selectDynamic("databases")) != "function" then onDone(Maybe.empty)
    else
      try
        val jsPromise = idb.databases()
        if isNullOrUndefined(jsPromise) || js.typeOf(jsPromise.selectDynamic("then")) != "function"
        then onDone(Maybe.empty)
        else
          val _ = jsPromise.`then`(
            { (entriesAny: js.Dynamic) =>
              val found: Maybe[Long] =
                if js.Array.isArray(entriesAny) then
                  val arr = entriesAny.asInstanceOf[js.Array[js.Dynamic]]
                  @tailrec
                  def findLoop(i: Int): Maybe[Long] =
                    if i >= arr.length then Maybe.empty
                    else
                      val entry = arr(i)
                      if !isNullOrUndefined(entry) &&
                        js.typeOf(entry.selectDynamic("name")) == "string" &&
                        entry.selectDynamic("name").asInstanceOf[String] == dbName
                      then
                        val rawVer = entry.selectDynamic("version")
                        if js.typeOf(rawVer) == "number" then
                          val d = rawVer.asInstanceOf[Double]
                          if !d.isNaN && !d.isInfinite && d >= 1.0 &&
                            d <= IdbSchemaConstants.maxIndexedDbSchemaVersion.toDouble &&
                            math.floor(d) == d
                          then Maybe.Present(d.toLong)
                          else Maybe.empty
                        else Maybe.empty
                      else findLoop(i + 1)
                  findLoop(0)
                else Maybe.empty
              onDone(found)
            },
            { (_: js.Any) =>
              onDone(Maybe.empty)
            }
          )
      catch case NonFatal(_) => onDone(Maybe.empty)

  /** Shared schema format metadata parser used identically on both upgrade and non-upgrade paths.
    */
  private[indexeddb] def parseSchemaFormatVersion(
      raw: js.Dynamic
  ): Either[IndexedDbOpenError, Int] =
    if isNullOrUndefined(raw) || js.typeOf(raw) != "object" then
      Left(
        IndexedDbOpenError.StorageError(
          "eventing_meta schema metadata record is missing or malformed"
        )
      )
    else
      val v = raw.selectDynamic("schema_format_version")
      if js.typeOf(v) != "number" then
        Left(
          IndexedDbOpenError.StorageError(
            "eventing_meta schema_format_version must be an integer"
          )
        )
      else
        val d = v.asInstanceOf[Double]
        if d.isNaN || d.isInfinite || math.floor(d) != d || d < 1.0 || d > Int.MaxValue.toDouble
        then
          Left(
            IndexedDbOpenError.StorageError(
              s"eventing_meta schema_format_version is invalid: $d"
            )
          )
        else
          val found = d.toInt
          if found > IdbSchemaConstants.currentSchemaFormatVersion then
            Left(
              IndexedDbOpenError.UnsupportedSchemaVersion(
                found = found,
                maxSupported = IdbSchemaConstants.currentSchemaFormatVersion
              )
            )
          else Right(found)

  private def checkInternalStoreNames(db: js.Dynamic): Either[IndexedDbOpenError, Unit] =
    val names = db.selectDynamic("objectStoreNames")
    @tailrec
    def checkInternal(idx: Int): Either[IndexedDbOpenError, Unit] =
      if idx >= IdbSchemaConstants.internalStoreNames.length then Right(())
      else
        val reqName = IdbSchemaConstants.internalStoreNames(idx)
        if !domListContains(names, reqName) then
          Left(
            IndexedDbOpenError.MissingEventingStores(
              s"missing required internal object store: $reqName"
            )
          )
        else checkInternal(idx + 1)
    checkInternal(0)

  private def checkProjectionStoreNames(
      db: js.Dynamic,
      config: IndexedDbConfig
  ): Either[IndexedDbOpenError, Unit] =
    val names = db.selectDynamic("objectStoreNames")
    @tailrec
    def checkProjections(idx: Int): Either[IndexedDbOpenError, Unit] =
      if idx >= config.projectionStores.length then Right(())
      else
        val spec = config.projectionStores(idx)
        if !domListContains(names, spec.name.asString) then
          Left(IndexedDbOpenError.MissingProjectionStore(spec.name))
        else checkProjections(idx + 1)
    checkProjections(0)

  /** Validates that all four internal object stores exist AND match the exact `keyPath` and
    * `eventing_events` index definitions (`by_stream_version`, `by_event_id`,
    * `by_stream_type_pos`).
    */
  private def validateInternalSchema(
      db: js.Dynamic,
      tx: js.Dynamic
  ): Either[IndexedDbOpenError, Unit] =
    val names = db.selectDynamic("objectStoreNames")
    @tailrec
    def checkInternalNames(idx: Int): Either[IndexedDbOpenError, Unit] =
      if idx >= IdbSchemaConstants.internalStoreNames.length then Right(())
      else
        val reqName = IdbSchemaConstants.internalStoreNames(idx)
        if !domListContains(names, reqName) then
          Left(
            IndexedDbOpenError.MissingEventingStores(
              s"existing database is missing required internal object store: $reqName"
            )
          )
        else checkInternalNames(idx + 1)

    checkInternalNames(0).flatMap { _ =>
      try
        val metaStore = tx.objectStore(IdbSchemaConstants.metaStoreName)
        val cpStore = tx.objectStore(IdbSchemaConstants.checkpointsStoreName)
        val snapStore = tx.objectStore(IdbSchemaConstants.snapshotsStoreName)
        val eventsStore = tx.objectStore(IdbSchemaConstants.eventsStoreName)

        if !isNullOrUndefined(metaStore.selectDynamic("keyPath")) then
          Left(
            IndexedDbOpenError.StorageError(
              "IndexedDB schema drift: eventing_meta must use out-of-line keys"
            )
          )
        else if !isNullOrUndefined(cpStore.selectDynamic("keyPath")) then
          Left(
            IndexedDbOpenError.StorageError(
              "IndexedDB schema drift: eventing_checkpoints must use out-of-line keys"
            )
          )
        else if !isNullOrUndefined(snapStore.selectDynamic("keyPath")) then
          Left(
            IndexedDbOpenError.StorageError(
              "IndexedDB schema drift: eventing_snapshots must use out-of-line keys"
            )
          )
        else if !isStringKeyPath(eventsStore.selectDynamic("keyPath"), "global_pos_key") then
          Left(
            IndexedDbOpenError.StorageError(
              "IndexedDB schema drift: eventing_events keyPath must be 'global_pos_key'"
            )
          )
        else
          for
            _ <- validateIndex(
              eventsStore,
              IdbIndexNames.byStreamVersion,
              expectedArrayKeyPath = Some(Seq("stream_id", "stream_version_key")),
              expectedStringKeyPath = None,
              expectedUnique = true
            )
            _ <- validateIndex(
              eventsStore,
              IdbIndexNames.byEventId,
              expectedArrayKeyPath = None,
              expectedStringKeyPath = Some("event_id"),
              expectedUnique = true
            )
            _ <- validateIndex(
              eventsStore,
              IdbIndexNames.byStreamTypePos,
              expectedArrayKeyPath = Some(Seq("stream_type", "global_pos_key")),
              expectedStringKeyPath = None,
              expectedUnique = false
            )
          yield ()
      catch
        case NonFatal(ex) =>
          Left(
            IndexedDbOpenError.StorageError(
              s"IndexedDB schema validation failed: ${Option(ex.getMessage).getOrElse(ex.toString)}"
            )
          )
    }

  private def validateIndex(
      eventsStore: js.Dynamic,
      indexName: String,
      expectedArrayKeyPath: Option[Seq[String]],
      expectedStringKeyPath: Option[String],
      expectedUnique: Boolean
  ): Either[IndexedDbOpenError, Unit] =
    val indexNames = eventsStore.selectDynamic("indexNames")
    if !domListContains(indexNames, indexName) then
      Left(
        IndexedDbOpenError.StorageError(
          s"IndexedDB schema drift: missing index '$indexName' on eventing_events"
        )
      )
    else
      val idx = eventsStore.index(indexName)
      val kp = idx.selectDynamic("keyPath")
      val kpOk = (expectedStringKeyPath, expectedArrayKeyPath) match
        case (Some(s), _)     => isStringKeyPath(kp, s)
        case (_, Some(parts)) => isArrayKeyPath(kp, parts)
        case _                => false
      val uniqueOk =
        js.typeOf(idx.selectDynamic("unique")) == "boolean" &&
          idx.selectDynamic("unique").asInstanceOf[Boolean] == expectedUnique
      val multiEntryOk =
        js.typeOf(idx.selectDynamic("multiEntry")) == "boolean" &&
          !idx.selectDynamic("multiEntry").asInstanceOf[Boolean]
      if !kpOk || !uniqueOk || !multiEntryOk then
        Left(
          IndexedDbOpenError.StorageError(
            s"IndexedDB schema drift: index '$indexName' does not match required keyPath/unique/multiEntry contract"
          )
        )
      else Right(())

  private def isStringKeyPath(kp: js.Dynamic, expected: String): Boolean =
    js.typeOf(kp) == "string" && kp.asInstanceOf[String] == expected

  private def isArrayKeyPath(kp: js.Dynamic, expected: Seq[String]): Boolean =
    if !js.Array.isArray(kp) then false
    else
      val arr = kp.asInstanceOf[js.Array[js.Any]]
      if arr.length != expected.length then false
      else
        @tailrec
        def loop(i: Int): Boolean =
          if i >= arr.length then true
          else
            val item = arr(i)
            if js.typeOf(item) == "string" && item.asInstanceOf[String] == expected(i) then
              loop(i + 1)
            else false
        loop(0)

  private def domListContains(list: js.Dynamic, target: String): Boolean =
    if isNullOrUndefined(list) then false
    else if js.typeOf(list.selectDynamic("contains")) == "function" then
      list.contains(target).asInstanceOf[Boolean]
    else
      val len = list.selectDynamic("length").asInstanceOf[Int]
      @tailrec
      def loop(i: Int): Boolean =
        if i >= len then false
        else if list.selectDynamic(i.toString).asInstanceOf[String] == target then true
        else loop(i + 1)
      loop(0)

  private[indexeddb] def isNullOrUndefined(v: js.Any): Boolean =
    js.isUndefined(v) || v == null

  private[indexeddb] def safeCloseDb(db: js.Dynamic): Unit =
    try
      val _ = db.close()
    catch case NonFatal(_) => ()

  private[indexeddb] def safeAbortTx(tx: js.Dynamic): Unit =
    try
      val _ = tx.abort()
    catch case NonFatal(_) => ()

  private[indexeddb] def jsErrorName(err: js.Dynamic): String =
    if isNullOrUndefined(err) then ""
    else
      val n = err.selectDynamic("name")
      if js.typeOf(n) == "string" then n.asInstanceOf[String] else ""

  private[indexeddb] def formatJsError(err: js.Dynamic, fallback: String): String =
    if isNullOrUndefined(err) then fallback
    else
      val msg = err.selectDynamic("message")
      val name = jsErrorName(err)
      if js.typeOf(msg) == "string" && msg.asInstanceOf[String].nonEmpty then
        if name.nonEmpty then s"$name: ${msg.asInstanceOf[String]}"
        else msg.asInstanceOf[String]
      else if name.nonEmpty then name
      else
        try err.toString
        catch case NonFatal(_) => fallback

  /** Copies `Chunk[Byte]` into a standalone JS `Uint8Array` (never aliasing a larger buffer). */
  private[indexeddb] def chunkToStandaloneUint8Array(bytes: Chunk[Byte]): Uint8Array =
    val out = new Uint8Array(bytes.length)
    @tailrec
    def loop(i: Int): Uint8Array =
      if i >= bytes.length then out
      else
        out(i) = (bytes(i) & 0xff).toShort
        loop(i + 1)
    loop(0)

  /** Copies a JS `Uint8Array` / `ArrayBuffer` / `ArrayBufferView` into a fresh `Chunk[Byte]`. */
  private[indexeddb] def jsBytesToChunk(raw: js.Dynamic): Either[EventStoreError, Chunk[Byte]] =
    if isNullOrUndefined(raw) then
      Left(EventStoreError.StorageError("corrupt IndexedDB binary field: null or undefined"))
    else
      val view: Option[Uint8Array] =
        if raw.asInstanceOf[Any].isInstanceOf[Uint8Array] then Some(raw.asInstanceOf[Uint8Array])
        else if raw.asInstanceOf[Any].isInstanceOf[ArrayBuffer] then
          Some(new Uint8Array(raw.asInstanceOf[ArrayBuffer]))
        else if js.Dynamic.global.ArrayBuffer.isView(raw).asInstanceOf[Boolean] then
          Some(
            new Uint8Array(
              raw.selectDynamic("buffer").asInstanceOf[ArrayBuffer],
              raw.selectDynamic("byteOffset").asInstanceOf[Int],
              raw.selectDynamic("byteLength").asInstanceOf[Int]
            )
          )
        else None
      view match
        case None =>
          Left(EventStoreError.StorageError("corrupt IndexedDB binary field: not a byte buffer"))
        case Some(u8) =>
          val arr = new Array[Byte](u8.length)
          @tailrec
          def loop(i: Int): Chunk[Byte] =
            if i >= u8.length then Chunk.from(arr)
            else
              arr(i) = (u8(i) & 0xff).toByte
              loop(i + 1)
          Right(loop(0))

  /** Encodes an `IdbTxKey` into a W3C IndexedDB key value.
    *
    * Uses `new ArrayBuffer(0)` for empty `Bin(Chunk.empty)` keys so both `fake-indexeddb 6.2.9` and
    * Chromium accept empty binary keys identically.
    */
  private[indexeddb] def encodeJsKey(key: IdbTxKey): js.Any =
    key match
      case IdbTxKey.Str(s)     => s
      case IdbTxKey.Bin(bytes) =>
        if bytes.isEmpty then new ArrayBuffer(0)
        else chunkToStandaloneUint8Array(bytes)
      case IdbTxKey.StrBin(prefix, bytes) =>
        val bKey: js.Any =
          if bytes.isEmpty then new ArrayBuffer(0)
          else chunkToStandaloneUint8Array(bytes)
        js.Array[js.Any](prefix, bKey)

  private[indexeddb] def encodeJsRange(env: IdbEnvironment, range: IdbKeyRange): js.Any =
    val kr = env.idbKeyRange
    range match
      case IdbKeyRange.All                           => js.undefined
      case IdbKeyRange.Only(k)                       => kr.only(encodeJsKey(k))
      case IdbKeyRange.LowerBound(k, o)              => kr.lowerBound(encodeJsKey(k), o)
      case IdbKeyRange.UpperBound(k, o)              => kr.upperBound(encodeJsKey(k), o)
      case IdbKeyRange.Bound(lo, hi, loOpen, hiOpen) =>
        kr.bound(encodeJsKey(lo), encodeJsKey(hi), loOpen, hiOpen)

  private def encodeJsPayload(dto: IdbPayloadDto): js.Dynamic =
    dto match
      case IdbPayloadDto.Json(raw) =>
        js.Dynamic.literal(json = raw)
      case IdbPayloadDto.Binary(contentType, bytes) =>
        js.Dynamic.literal(
          binary = js.Dynamic.literal(
            content_type = contentType,
            bytes = chunkToStandaloneUint8Array(bytes)
          )
        )

  private def encodeJsMetadata(meta: IdbMetadataDto): js.Dynamic =
    val customArr = js.Array[js.Array[String]]()
    @tailrec
    def pushEntries(i: Int): Unit =
      if i < meta.custom.length then
        val (k, v) = meta.custom(i)
        customArr.push(js.Array(k, v))
        pushEntries(i + 1)
    pushEntries(0)
    val obj = js.Dynamic.literal(custom = customArr)
    meta.correlationId match
      case Maybe.Present(c) => obj.updateDynamic("correlation_id")(c)
      case Maybe.Absent     => ()
    meta.causationId match
      case Maybe.Present(c) => obj.updateDynamic("causation_id")(c)
      case Maybe.Absent     => ()
    obj

  private[indexeddb] def encodeJsRecord(rec: IdbRecord): Either[EventStoreError, js.Dynamic] =
    rec match
      case IdbRecord.Event(ev) =>
        val obj = js.Dynamic.literal(
          global_pos_key = chunkToStandaloneUint8Array(ev.globalPosKey),
          global_position = ev.globalPosition,
          stream_id = ev.streamId,
          stream_version_key = chunkToStandaloneUint8Array(ev.streamVersionKey),
          stream_version = ev.streamVersion,
          event_id = ev.eventId,
          event_type = ev.eventType,
          schema_version = ev.schemaVersion,
          recorded_at = ev.recordedAt,
          metadata = encodeJsMetadata(ev.metadata),
          payload = encodeJsPayload(ev.payload)
        )
        // Omit `stream_type` completely when absent so W3C `by_stream_type_pos` skips untyped events.
        ev.streamType match
          case Maybe.Present(st) => obj.updateDynamic("stream_type")(st)
          case Maybe.Absent      => ()
        Right(obj)

      case IdbRecord.Checkpoint(cp) =>
        Right(js.Dynamic.literal(position = cp.position))

      case IdbRecord.Snapshot(sn) =>
        Right(
          js.Dynamic.literal(
            stream_version = sn.streamVersion,
            schema_version = sn.schemaVersion,
            recorded_at = sn.recordedAt,
            payload = encodeJsPayload(sn.payload)
          )
        )

      case IdbRecord.Projection(IdbProjectionValue.Json(value)) =>
        IdbJsonCodec.encodeCanonicalJson(value) match
          case Left(err) =>
            Left(EventStoreError.StorageError(s"invalid projection JSON value: $err"))
          case Right((encoded, _)) =>
            Right(js.Dynamic.literal(json = encoded))

      case IdbRecord.Projection(IdbProjectionValue.Binary(bytes)) =>
        Right(js.Dynamic.literal(binary = chunkToStandaloneUint8Array(bytes)))

      case IdbRecord.SchemaMeta(v) =>
        Right(js.Dynamic.literal(schema_format_version = v))

  private def hasOwnDefinedField(obj: js.Dynamic, key: String): Boolean =
    !isNullOrUndefined(obj) &&
      js.typeOf(obj) == "object" &&
      js.Dynamic.global.Object.prototype.hasOwnProperty.call(obj, key).asInstanceOf[Boolean] &&
      !isNullOrUndefined(obj.selectDynamic(key))

  private def requireStringProp(obj: js.Dynamic, key: String): Either[EventStoreError, String] =
    if !hasOwnDefinedField(obj, key) then
      Left(EventStoreError.StorageError(s"corrupt IndexedDB record: missing '$key'"))
    else
      val v = obj.selectDynamic(key)
      if js.typeOf(v) == "string" then Right(v.asInstanceOf[String])
      else Left(EventStoreError.StorageError(s"corrupt IndexedDB record: '$key' is not a string"))

  private def optionalStringProp(
      obj: js.Dynamic,
      key: String
  ): Either[EventStoreError, Maybe[String]] =
    if !hasOwnDefinedField(obj, key) then Right(Maybe.empty)
    else
      val v = obj.selectDynamic(key)
      if js.typeOf(v) == "string" then Right(Maybe.Present(v.asInstanceOf[String]))
      else Left(EventStoreError.StorageError(s"corrupt IndexedDB record: '$key' is not a string"))

  private def requireIntProp(obj: js.Dynamic, key: String): Either[EventStoreError, Int] =
    if !hasOwnDefinedField(obj, key) then
      Left(EventStoreError.StorageError(s"corrupt IndexedDB record: missing '$key'"))
    else
      val v = obj.selectDynamic(key)
      if js.typeOf(v) == "number" then
        val d = v.asInstanceOf[Double]
        if !d.isNaN && !d.isInfinite && math.floor(d) == d && d >= Int.MinValue && d <= Int.MaxValue
        then Right(d.toInt)
        else Left(EventStoreError.StorageError(s"corrupt IndexedDB record: invalid int '$key'"))
      else Left(EventStoreError.StorageError(s"corrupt IndexedDB record: '$key' is not a number"))

  private def decodeJsPayload(raw: js.Dynamic): Either[EventStoreError, IdbPayloadDto] =
    if isNullOrUndefined(raw) || js.typeOf(raw) != "object" then
      Left(EventStoreError.StorageError("corrupt IndexedDB payload DTO: expected object"))
    else
      val hasJson = hasOwnDefinedField(raw, "json")
      val hasBinary = hasOwnDefinedField(raw, "binary")
      if hasJson && hasBinary then
        Left(
          EventStoreError.StorageError(
            "corrupt IndexedDB payload DTO: ambiguous 'json' and 'binary' tags"
          )
        )
      else if hasJson then requireStringProp(raw, "json").map(IdbPayloadDto.Json.apply)
      else if hasBinary then
        val bin = raw.selectDynamic("binary")
        if isNullOrUndefined(bin) || js.typeOf(bin) != "object" then
          Left(
            EventStoreError.StorageError("corrupt IndexedDB payload DTO: 'binary' is not an object")
          )
        else
          for
            ct <- requireStringProp(bin, "content_type")
            bytes <- jsBytesToChunk(bin.selectDynamic("bytes"))
          yield IdbPayloadDto.Binary(ct, bytes)
      else
        Left(
          EventStoreError.StorageError(
            "corrupt IndexedDB payload DTO: missing 'json' or 'binary' tag"
          )
        )

  private def decodeJsMetadata(raw: js.Dynamic): Either[EventStoreError, IdbMetadataDto] =
    if isNullOrUndefined(raw) || js.typeOf(raw) != "object" then
      Left(EventStoreError.StorageError("corrupt IndexedDB metadata DTO: expected object"))
    else
      for
        corr <- optionalStringProp(raw, "correlation_id")
        caus <- optionalStringProp(raw, "causation_id")
        custom <- decodeJsCustomEntries(raw.selectDynamic("custom"))
      yield IdbMetadataDto(correlationId = corr, causationId = caus, custom = custom)

  private def decodeJsCustomEntries(
      raw: js.Dynamic
  ): Either[EventStoreError, Chunk[(String, String)]] =
    if isNullOrUndefined(raw) then Right(Chunk.empty)
    else if js.Array.isArray(raw) then
      val arr = raw.asInstanceOf[js.Array[js.Dynamic]]
      @tailrec
      def loop(
          i: Int,
          acc: List[(String, String)]
      ): Either[EventStoreError, Chunk[(String, String)]] =
        if i >= arr.length then Right(Chunk.from(acc.reverse))
        else
          val pair = arr(i)
          if js.Array.isArray(pair) then
            val pArr = pair.asInstanceOf[js.Array[js.Any]]
            if pArr.length >= 2 && js.typeOf(pArr(0)) == "string" && js.typeOf(pArr(1)) == "string"
            then loop(i + 1, (pArr(0).asInstanceOf[String], pArr(1).asInstanceOf[String]) :: acc)
            else
              Left(
                EventStoreError.StorageError("corrupt IndexedDB metadata custom tuple entry")
              )
          else Left(EventStoreError.StorageError("corrupt IndexedDB metadata custom entry"))
      loop(0, Nil)
    else if js.typeOf(raw) == "object" then
      val keys = js.Object.keys(raw.asInstanceOf[js.Object])
      @tailrec
      def loop(
          i: Int,
          acc: List[(String, String)]
      ): Either[EventStoreError, Chunk[(String, String)]] =
        if i >= keys.length then Right(Chunk.from(acc.reverse))
        else
          val k = keys(i)
          val v = raw.selectDynamic(k)
          if js.typeOf(v) == "string" then loop(i + 1, (k, v.asInstanceOf[String]) :: acc)
          else
            Left(
              EventStoreError.StorageError(s"corrupt IndexedDB metadata custom value for '$k'")
            )
      loop(0, Nil)
    else Left(EventStoreError.StorageError("corrupt IndexedDB metadata custom field"))

  private[indexeddb] def decodeJsRecord(
      store: String,
      raw: js.Dynamic
  ): Either[EventStoreError, IdbRecord] =
    if isNullOrUndefined(raw) || js.typeOf(raw) != "object" then
      Left(EventStoreError.StorageError(s"corrupt IndexedDB record in '$store': expected object"))
    else
      store match
        case IdbSchemaConstants.eventsStoreName =>
          for
            gpk <- jsBytesToChunk(raw.selectDynamic("global_pos_key"))
            gp <- requireStringProp(raw, "global_position")
            sid <- requireStringProp(raw, "stream_id")
            st <- optionalStringProp(raw, "stream_type")
            svk <- jsBytesToChunk(raw.selectDynamic("stream_version_key"))
            sv <- requireStringProp(raw, "stream_version")
            eid <- requireStringProp(raw, "event_id")
            et <- requireStringProp(raw, "event_type")
            schVer <- requireIntProp(raw, "schema_version")
            recAt <- requireStringProp(raw, "recorded_at")
            meta <- decodeJsMetadata(raw.selectDynamic("metadata"))
            payload <- decodeJsPayload(raw.selectDynamic("payload"))
          yield IdbRecord.Event(
            IdbEventRecord(
              globalPosKey = gpk,
              globalPosition = gp,
              streamId = sid,
              streamType = st,
              streamVersionKey = svk,
              streamVersion = sv,
              eventId = eid,
              eventType = et,
              schemaVersion = schVer,
              recordedAt = recAt,
              metadata = meta,
              payload = payload
            )
          )

        case IdbSchemaConstants.checkpointsStoreName =>
          requireStringProp(raw, "position").map(p => IdbRecord.Checkpoint(IdbCheckpointRecord(p)))

        case IdbSchemaConstants.snapshotsStoreName =>
          for
            sv <- requireStringProp(raw, "stream_version")
            schVer <- requireIntProp(raw, "schema_version")
            recAt <- requireStringProp(raw, "recorded_at")
            payload <- decodeJsPayload(raw.selectDynamic("payload"))
          yield IdbRecord.Snapshot(
            IdbSnapshotRecord(
              streamVersion = sv,
              schemaVersion = schVer,
              recordedAt = recAt,
              payload = payload
            )
          )

        case IdbSchemaConstants.metaStoreName =>
          requireIntProp(raw, "schema_format_version").map(IdbRecord.SchemaMeta.apply)

        case _ =>
          val hasJson = hasOwnDefinedField(raw, "json")
          val hasBinary = hasOwnDefinedField(raw, "binary")
          if hasJson && hasBinary then
            Left(
              EventStoreError.StorageError(
                s"corrupt IndexedDB projection record in '$store': ambiguous 'json' and 'binary' tags"
              )
            )
          else if hasJson then
            requireStringProp(raw, "json").flatMap { text =>
              IdbJsonCodec.decodeStrictJson(text) match
                case Left(err) =>
                  Left(EventStoreError.StorageError(s"corrupt projection JSON record: $err"))
                case Right(v) =>
                  Right(IdbRecord.Projection(IdbProjectionValue.Json(v)))
            }
          else if hasBinary then
            jsBytesToChunk(raw.selectDynamic("binary")).map { bytes =>
              IdbRecord.Projection(IdbProjectionValue.Binary(bytes))
            }
          else
            Left(
              EventStoreError.StorageError(
                s"corrupt IndexedDB projection record in '$store': missing 'json' or 'binary' tag"
              )
            )
end BrowserIdbBackend
