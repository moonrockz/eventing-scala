package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Closed
import kyo.Maybe
import kyo.Meter
import kyo.Result
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.EventId
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.StreamId
import scala.annotation.tailrec
import scala.collection.immutable.TreeMap

/** Deterministic pure-Scala in-memory implementation of `IdbBackend` running on JVM, Scala.js, and
  * Scala Native.
  *
  * Serializes all transactions through a database-wide `Meter` mutex gate over an immutable
  * `AtomicRef[InMemoryBackendState]` so overlapping writes, disjoint store writes, and
  * read-after-write queries observe exact W3C IndexedDB snapshot and rollback semantics with zero
  * lost updates.
  */
final class InMemoryIdbBackend private (
    val config: IndexedDbConfig,
    private val stateRef: AtomicRef[InMemoryIdbBackend.BackendState],
    private val gate: Meter
) extends IdbBackend:

  override def runTx[A](
      stores: Chunk[String],
      mode: IdbTxMode
  )(start: () => IdbTxStep[A]): A < (Async & Abort[EventStoreError]) =
    Abort.run[Closed](gate.run(executeGated(stores, mode, start))).flatMap {
      case Result.Success(v) => v
      case Result.Failure(_) =>
        Abort.fail(EventStoreError.StorageError("IndexedDB store is closed"))
      case Result.Panic(err) =>
        Abort.fail(
          EventStoreError.StorageError(
            s"IndexedDB transaction failed: ${Option(err.getMessage).getOrElse(err.toString)}"
          )
        )
    }

  override def isClosed: Boolean < Sync =
    stateRef.get.map(_.closed.isDefined)

  override def closeReason: Maybe[IndexedDbCloseReason] < Sync =
    stateRef.get.map(_.closed)

  override def close: Unit < Sync =
    closeWithReason(IndexedDbCloseReason.Explicit)

  /** Transitions this backend to closed with `reason`, preserving the first recorded close reason.
    */
  def closeWithReason(reason: IndexedDbCloseReason): Unit < Sync =
    stateRef.updateAndGet { state =>
      if state.closed.isDefined then state
      else state.copy(closed = Maybe.Present(reason))
    }.unit

  private def executeGated[A](
      stores: Chunk[String],
      mode: IdbTxMode,
      start: () => IdbTxStep[A]
  ): A < (Sync & Abort[EventStoreError]) =
    stateRef.get.flatMap { initial =>
      if initial.closed.isDefined then
        Abort.fail(EventStoreError.StorageError("IndexedDB store is closed"))
      else
        validateStoreScope(stores) match
          case Result.Failure(err)      => Abort.fail(err)
          case panic: Result.Panic      => Abort.panic(panic.exception)
          case Result.Success(storeSet) =>
            val writable = mode match
              case IdbTxMode.ReadOnly     => false
              case IdbTxMode.ReadWrite(_) => true
            runStep(start(), initial.db, storeSet, writable).flatMap { case (value, nextDb) =>
              if !writable then value
              else
                stateRef
                  .updateAndGet { cur =>
                    if cur.closed.isDefined then cur
                    else cur.copy(db = nextDb)
                  }
                  .flatMap { after =>
                    if after.closed.isDefined then
                      Abort.fail(EventStoreError.StorageError("IndexedDB store is closed"))
                    else value
                  }
            }
    }

  private def validateStoreScope(stores: Chunk[String]): Result[EventStoreError, Set[String]] =
    if stores.isEmpty then
      Result.fail(
        EventStoreError.StorageError("transaction scope must include at least one object store")
      )
    else
      @tailrec
      def loop(idx: Int, acc: Set[String]): Result[EventStoreError, Set[String]] =
        if idx >= stores.length then Result.succeed(acc)
        else
          val name = stores(idx)
          val known =
            IdbSchemaConstants.isReservedStoreName(name) || config.hasProjectionStoreName(name)
          if !known then
            Result.fail(EventStoreError.StorageError(s"undeclared IndexedDB object store: $name"))
          else loop(idx + 1, acc + name)
      loop(0, Set.empty)

  private def runStep[A](
      step: IdbTxStep[A],
      db: InMemoryIdbBackend.DbState,
      scope: Set[String],
      writable: Boolean
  ): (A, InMemoryIdbBackend.DbState) < (Sync & Abort[EventStoreError]) =
    step match
      case IdbTxStep.Complete(value)          => (value, db)
      case IdbTxStep.Abort(err)               => Abort.fail(err)
      case IdbTxStep.SampleClock(clock, next) =>
        Abort.run(clock.now).flatMap {
          case Result.Success(ts) =>
            runStep(next(ts), db, scope, writable)
          case Result.Panic(err) =>
            Abort.fail(
              EventStoreError.StorageError(
                s"EventClock failed inside transaction: ${Option(err.getMessage).getOrElse(err.toString)}"
              )
            )
        }
      case IdbTxStep.Batch(requests, next) =>
        executeBatch(requests, db, scope, writable) match
          case Result.Failure(err)                 => Abort.fail(err)
          case panic: Result.Panic                 => Abort.panic(panic.exception)
          case Result.Success((responses, nextDb)) =>
            runStep(next(responses), nextDb, scope, writable)

  private def executeBatch(
      requests: Chunk[IdbTxRequest],
      initialDb: InMemoryIdbBackend.DbState,
      scope: Set[String],
      writable: Boolean
  ): Result[EventStoreError, (Chunk[IdbTxResponse], InMemoryIdbBackend.DbState)] =
    @tailrec
    def loop(
        idx: Int,
        db: InMemoryIdbBackend.DbState,
        acc: List[IdbTxResponse]
    ): Result[EventStoreError, (Chunk[IdbTxResponse], InMemoryIdbBackend.DbState)] =
      if idx >= requests.length then Result.succeed((Chunk.from(acc.reverse), db))
      else
        executeRequest(requests(idx), db, scope, writable) match
          case Result.Failure(err)               => Result.fail(err)
          case panic: Result.Panic               => panic
          case Result.Success((resp, updatedDb)) => loop(idx + 1, updatedDb, resp :: acc)
    loop(0, initialDb, Nil)

  private def ensureInScope(store: String, scope: Set[String]): Result[EventStoreError, Unit] =
    if scope.contains(store) then Result.unit
    else
      Result.fail(
        EventStoreError.StorageError(
          s"object store '$store' is not in this transaction's scope"
        )
      )

  private def executeRequest(
      req: IdbTxRequest,
      db: InMemoryIdbBackend.DbState,
      scope: Set[String],
      writable: Boolean
  ): Result[EventStoreError, (IdbTxResponse, InMemoryIdbBackend.DbState)] =
    req match
      case IdbTxRequest.Get(store, key) =>
        ensureInScope(store, scope).flatMap { _ =>
          val found = db.getPrimary(store, key)
          Result.succeed((IdbTxResponse.Record(found), db))
        }

      case IdbTxRequest.GetByIndex(store, index, key) =>
        ensureInScope(store, scope).flatMap { _ =>
          db.getByIndex(store, index, key).map(found => (IdbTxResponse.Record(found), db))
        }

      case IdbTxRequest.ReadCursor(store, indexOpt, range, direction, limitOpt) =>
        ensureInScope(store, scope).flatMap { _ =>
          limitOpt match
            case Maybe.Present(n) if n < 0 =>
              Result.fail(EventStoreError.StorageError(s"invalid negative cursor limit: $n"))
            case _ =>
              db.readCursor(store, indexOpt, range, direction, limitOpt).map { recs =>
                (IdbTxResponse.Records(recs), db)
              }
        }

      case IdbTxRequest.Add(store, keyOpt, value) =>
        if !writable then
          Result.fail(
            EventStoreError.StorageError("cannot write inside a readonly IndexedDB transaction")
          )
        else
          ensureInScope(store, scope).flatMap { _ =>
            db.writeRecord(store, keyOpt, value, insertOnly = true).map { nextDb =>
              (IdbTxResponse.Written, nextDb)
            }
          }

      case IdbTxRequest.Put(store, keyOpt, value) =>
        if !writable then
          Result.fail(
            EventStoreError.StorageError("cannot write inside a readonly IndexedDB transaction")
          )
        else
          ensureInScope(store, scope).flatMap { _ =>
            db.writeRecord(store, keyOpt, value, insertOnly = false).map { nextDb =>
              (IdbTxResponse.Written, nextDb)
            }
          }

      case IdbTxRequest.Delete(store, key) =>
        if !writable then
          Result.fail(
            EventStoreError.StorageError("cannot delete inside a readonly IndexedDB transaction")
          )
        else
          ensureInScope(store, scope).flatMap { _ =>
            db.deleteRecord(store, key).map(nextDb => (IdbTxResponse.Written, nextDb))
          }
end InMemoryIdbBackend

object InMemoryIdbBackend:
  private[core] final case class BackendState(
      db: DbState,
      closed: Maybe[IndexedDbCloseReason]
  )

  private[core] final case class DbState(
      meta: TreeMap[IdbTxKey, IdbRecord],
      events: TreeMap[IdbTxKey, IdbEventRecord],
      byStreamVersion: TreeMap[IdbTxKey, IdbTxKey],
      byEventId: TreeMap[IdbTxKey, IdbTxKey],
      byStreamTypePos: TreeMap[IdbTxKey, IdbTxKey],
      checkpoints: TreeMap[IdbTxKey, IdbRecord],
      snapshots: TreeMap[IdbTxKey, IdbRecord],
      projections: Map[String, TreeMap[IdbTxKey, IdbRecord]]
  ):
    def getPrimary(store: String, key: IdbTxKey): Maybe[IdbRecord] =
      store match
        case IdbSchemaConstants.metaStoreName =>
          Maybe.fromOption(meta.get(key))
        case IdbSchemaConstants.eventsStoreName =>
          Maybe.fromOption(events.get(key).map(IdbRecord.Event.apply))
        case IdbSchemaConstants.checkpointsStoreName =>
          Maybe.fromOption(checkpoints.get(key))
        case IdbSchemaConstants.snapshotsStoreName =>
          Maybe.fromOption(snapshots.get(key))
        case proj =>
          Maybe.fromOption(projections.get(proj).flatMap(_.get(key)))

    def getByIndex(
        store: String,
        index: String,
        key: IdbTxKey
    ): Result[EventStoreError, Maybe[IdbRecord]] =
      if store != IdbSchemaConstants.eventsStoreName then
        Result.fail(EventStoreError.StorageError(s"object store '$store' has no index '$index'"))
      else
        val pkOpt: Result[EventStoreError, Option[IdbTxKey]] = index match
          case IdbIndexNames.byStreamVersion => Result.succeed(byStreamVersion.get(key))
          case IdbIndexNames.byEventId       => Result.succeed(byEventId.get(key))
          case IdbIndexNames.byStreamTypePos => Result.succeed(byStreamTypePos.get(key))
          case other                         =>
            Result.fail(EventStoreError.StorageError(s"unknown index '$other' on '$store'"))
        pkOpt.map {
          case Some(pk) => Maybe.fromOption(events.get(pk).map(IdbRecord.Event.apply))
          case None     => Maybe.empty
        }

    def readCursor(
        store: String,
        indexOpt: Maybe[String],
        range: IdbKeyRange,
        direction: IdbCursorDirection,
        limitOpt: Maybe[Int]
    ): Result[EventStoreError, Chunk[IdbRecord]] =
      val entriesResult: Result[EventStoreError, Iterable[(IdbTxKey, IdbRecord)]] =
        indexOpt match
          case Maybe.Absent =>
            store match
              case IdbSchemaConstants.metaStoreName =>
                Result.succeed(meta)
              case IdbSchemaConstants.eventsStoreName =>
                Result.succeed(events.view.map { case (k, v) => (k, IdbRecord.Event(v)) })
              case IdbSchemaConstants.checkpointsStoreName =>
                Result.succeed(checkpoints)
              case IdbSchemaConstants.snapshotsStoreName =>
                Result.succeed(snapshots)
              case proj =>
                projections.get(proj) match
                  case Some(m) => Result.succeed(m)
                  case None    =>
                    Result.fail(EventStoreError.StorageError(s"unknown projection store '$proj'"))
          case Maybe.Present(index) =>
            if store != IdbSchemaConstants.eventsStoreName then
              Result.fail(
                EventStoreError.StorageError(s"object store '$store' has no index '$index'")
              )
            else
              val indexMapResult: Result[EventStoreError, TreeMap[IdbTxKey, IdbTxKey]] =
                index match
                  case IdbIndexNames.byStreamVersion => Result.succeed(byStreamVersion)
                  case IdbIndexNames.byEventId       => Result.succeed(byEventId)
                  case IdbIndexNames.byStreamTypePos => Result.succeed(byStreamTypePos)
                  case other                         =>
                    Result.fail(EventStoreError.StorageError(s"unknown index '$other' on '$store'"))
              indexMapResult.map { idxMap =>
                idxMap.view.flatMap { case (idxKey, pk) =>
                  events.get(pk).map(ev => (idxKey, IdbRecord.Event(ev)))
                }
              }

      entriesResult.map { entries =>
        val filtered = entries.iterator.filter { case (k, _) => range.contains(k) }.toVector
        val ordered = direction match
          case IdbCursorDirection.Next => filtered
          case IdbCursorDirection.Prev => filtered.reverse
        val limited = limitOpt match
          case Maybe.Present(n) => ordered.take(n)
          case Maybe.Absent     => ordered
        Chunk.from(limited.map(_._2))
      }

    def writeRecord(
        store: String,
        keyOpt: Maybe[IdbTxKey],
        value: IdbRecord,
        insertOnly: Boolean
    ): Result[EventStoreError, DbState] =
      store match
        case IdbSchemaConstants.eventsStoreName =>
          if keyOpt.isDefined then
            Result.fail(
              EventStoreError.StorageError(
                "eventing_events uses an inline keyPath and does not accept an explicit key"
              )
            )
          else
            value match
              case IdbRecord.Event(ev) =>
                val pk = IdbTxKey.Bin(IdbPayloadDto.cloneBytes(ev.globalPosKey))
                val svKey =
                  IdbTxKey.StrBin(ev.streamId, IdbPayloadDto.cloneBytes(ev.streamVersionKey))
                val eidKey = IdbTxKey.Str(ev.eventId)
                val stKeyOpt = ev.streamType.map(st =>
                  IdbTxKey.StrBin(st, IdbPayloadDto.cloneBytes(ev.globalPosKey))
                )
                val existingAtPk = events.get(pk)

                // Check unique event_id constraint first against any record (or other PK on Put).
                val duplicateEidConflict = byEventId.get(eidKey).exists { ownerPk =>
                  insertOnly || ownerPk != pk
                }
                if duplicateEidConflict then
                  (StreamId.parse(ev.streamId), EventId.parse(ev.eventId)) match
                    case (Result.Success(s), Result.Success(e)) =>
                      Result.fail(EventStoreError.DuplicateEventId(s, e))
                    case _ =>
                      Result.fail(
                        EventStoreError.StorageError(
                          s"duplicate event_id '${ev.eventId}' in eventing_events"
                        )
                      )
                else if insertOnly && existingAtPk.isDefined then
                  Result.fail(
                    EventStoreError.StorageError(
                      s"duplicate global_pos_key (${ev.globalPosition}) in eventing_events"
                    )
                  )
                else if byStreamVersion.get(svKey).exists(ownerPk => insertOnly || ownerPk != pk)
                then
                  Result.fail(
                    EventStoreError.StorageError(
                      s"duplicate (stream_id, stream_version) (${ev.streamId}, ${ev.streamVersion}) in eventing_events"
                    )
                  )
                else
                  val base = existingAtPk match
                    case Some(old) => removeEventIndexes(this, pk, old)
                    case None      => this
                  val nextStMap = stKeyOpt match
                    case Maybe.Present(stKey) => base.byStreamTypePos.updated(stKey, pk)
                    case Maybe.Absent         => base.byStreamTypePos
                  Result.succeed(
                    base.copy(
                      events = base.events.updated(pk, ev),
                      byStreamVersion = base.byStreamVersion.updated(svKey, pk),
                      byEventId = base.byEventId.updated(eidKey, pk),
                      byStreamTypePos = nextStMap
                    )
                  )
              case _ =>
                Result.fail(
                  EventStoreError.StorageError("eventing_events requires IdbRecord.Event")
                )

        case IdbSchemaConstants.metaStoreName =>
          requireOutOfLineKey(store, keyOpt).flatMap { key =>
            if insertOnly && meta.contains(key) then
              Result.fail(EventStoreError.StorageError(s"duplicate key in $store"))
            else Result.succeed(copy(meta = meta.updated(key, value)))
          }

        case IdbSchemaConstants.checkpointsStoreName =>
          requireOutOfLineKey(store, keyOpt).flatMap { key =>
            if insertOnly && checkpoints.contains(key) then
              Result.fail(EventStoreError.StorageError(s"duplicate key in $store"))
            else Result.succeed(copy(checkpoints = checkpoints.updated(key, value)))
          }

        case IdbSchemaConstants.snapshotsStoreName =>
          requireOutOfLineKey(store, keyOpt).flatMap { key =>
            if insertOnly && snapshots.contains(key) then
              Result.fail(EventStoreError.StorageError(s"duplicate key in $store"))
            else Result.succeed(copy(snapshots = snapshots.updated(key, value)))
          }

        case proj =>
          projections.get(proj) match
            case None =>
              Result.fail(EventStoreError.StorageError(s"unknown projection store '$proj'"))
            case Some(storeMap) =>
              requireOutOfLineKey(proj, keyOpt).flatMap { key =>
                if insertOnly && storeMap.contains(key) then
                  Result.fail(EventStoreError.StorageError(s"duplicate key in $proj"))
                else
                  value match
                    case IdbRecord.Projection(pv) =>
                      pv.canonicalize match
                        case Result.Failure(err) =>
                          Result.fail(
                            EventStoreError.StorageError(s"invalid projection value: $err")
                          )
                        case panic: Result.Panic   => panic
                        case Result.Success(canon) =>
                          Result.succeed(
                            copy(
                              projections = projections.updated(
                                proj,
                                storeMap.updated(key, IdbRecord.Projection(canon))
                              )
                            )
                          )
                    case _ =>
                      Result.fail(
                        EventStoreError.StorageError(
                          s"projection store '$proj' requires IdbRecord.Projection"
                        )
                      )
              }

    def deleteRecord(store: String, key: IdbTxKey): Result[EventStoreError, DbState] =
      store match
        case IdbSchemaConstants.eventsStoreName =>
          events.get(key) match
            case None      => Result.succeed(this)
            case Some(old) =>
              val cleaned = removeEventIndexes(this, key, old)
              Result.succeed(cleaned.copy(events = cleaned.events.removed(key)))
        case IdbSchemaConstants.metaStoreName =>
          Result.succeed(copy(meta = meta.removed(key)))
        case IdbSchemaConstants.checkpointsStoreName =>
          Result.succeed(copy(checkpoints = checkpoints.removed(key)))
        case IdbSchemaConstants.snapshotsStoreName =>
          Result.succeed(copy(snapshots = snapshots.removed(key)))
        case proj =>
          projections.get(proj) match
            case None =>
              Result.fail(EventStoreError.StorageError(s"unknown projection store '$proj'"))
            case Some(storeMap) =>
              Result.succeed(copy(projections = projections.updated(proj, storeMap.removed(key))))

    private def requireOutOfLineKey(
        store: String,
        keyOpt: Maybe[IdbTxKey]
    ): Result[EventStoreError, IdbTxKey] =
      keyOpt match
        case Maybe.Present(k) => Result.succeed(k)
        case Maybe.Absent     =>
          Result.fail(EventStoreError.StorageError(s"store '$store' requires an out-of-line key"))

    private def removeEventIndexes(
        state: DbState,
        pk: IdbTxKey,
        old: IdbEventRecord
    ): DbState =
      val oldSvKey = IdbTxKey.StrBin(old.streamId, old.streamVersionKey)
      val oldEidKey = IdbTxKey.Str(old.eventId)
      val nextSv =
        if state.byStreamVersion.get(oldSvKey).contains(pk) then
          state.byStreamVersion.removed(oldSvKey)
        else state.byStreamVersion
      val nextEid =
        if state.byEventId.get(oldEidKey).contains(pk) then state.byEventId.removed(oldEidKey)
        else state.byEventId
      val nextSt = old.streamType match
        case Maybe.Present(st) =>
          val oldStKey = IdbTxKey.StrBin(st, old.globalPosKey)
          if state.byStreamTypePos.get(oldStKey).contains(pk) then
            state.byStreamTypePos.removed(oldStKey)
          else state.byStreamTypePos
        case Maybe.Absent => state.byStreamTypePos
      state.copy(byStreamVersion = nextSv, byEventId = nextEid, byStreamTypePos = nextSt)
  end DbState

  /** Initializes a fresh deterministic `InMemoryIdbBackend` for `config`. */
  def init(config: IndexedDbConfig): InMemoryIdbBackend < Sync =
    val initialProjections: Map[String, TreeMap[IdbTxKey, IdbRecord]] =
      config.projectionStores.foldLeft(Map.empty[String, TreeMap[IdbTxKey, IdbRecord]]) {
        (acc, spec) =>
          acc.updated(spec.name.asString, TreeMap.empty[IdbTxKey, IdbRecord])
      }
    val initialDb = DbState(
      meta = TreeMap(
        IdbTxKey.Str(IdbSchemaConstants.schemaMetaKey) ->
          IdbRecord.SchemaMeta(IdbSchemaConstants.currentSchemaFormatVersion)
      ),
      events = TreeMap.empty,
      byStreamVersion = TreeMap.empty,
      byEventId = TreeMap.empty,
      byStreamTypePos = TreeMap.empty,
      checkpoints = TreeMap.empty,
      snapshots = TreeMap.empty,
      projections = initialProjections
    )
    for
      ref <- AtomicRef.init(BackendState(initialDb, Maybe.empty))
      gate <- Meter.initMutexUnscoped
    yield new InMemoryIdbBackend(config, ref, gate)
end InMemoryIdbBackend
