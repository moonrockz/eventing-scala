package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.AppendResult
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.CodecError
import moonrockz.eventing.EventStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.ReadAllOptions
import moonrockz.eventing.ReadDirection
import moonrockz.eventing.ReadStreamOptions
import moonrockz.eventing.Snapshot
import moonrockz.eventing.SnapshotStore
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import scala.annotation.tailrec

/** Pure cross-target IndexedDB storage engine coordinating `EventStore`, `CheckpointStore`,
  * `SnapshotStore`, sequential transactional inline projections, and post-commit listeners over any
  * `IdbBackend` (`InMemoryIdbBackend` on JVM/JS/Native or `BrowserIdbBackend` on Scala.js).
  */
final class IndexedDbEngine[B <: IdbBackend] private (
    val config: IndexedDbConfig,
    val backend: B,
    private val projections: Chunk[IndexedDbInlineProjection],
    private[indexeddb] val listeners: CommitListenerRegistry,
    private val afterLocalCommit: CommitNotification => Unit < Sync
):
  /** Returns whether the underlying backend handle is closed. */
  def isClosed: Boolean < Sync = backend.isClosed

  /** Returns the first close reason recorded for the underlying backend, or `Maybe.empty`. */
  def closeReason: Maybe[IndexedDbCloseReason] < Sync = backend.closeReason

  /** Closes the listener registry and underlying backend idempotently with
    * `IndexedDbCloseReason.Explicit`.
    */
  def close: Unit < Sync =
    listeners.close.andThen(backend.close)

  /** Returns a new immutable `IndexedDbEngine` with `projection` appended to the inline projection
    * pipeline, sharing `backend`, `config`, and the post-commit listener registry without mutating
    * this engine or any previously derived `EventStore` handle.
    */
  def withInlineProjection(projection: IndexedDbInlineProjection): IndexedDbEngine[B] =
    new IndexedDbEngine(
      config = config,
      backend = backend,
      projections = projections.append(projection),
      listeners = listeners,
      afterLocalCommit = afterLocalCommit
    )

  /** Reads a record from a declared custom projection object store inside a `readonly` transaction.
    */
  def readProjection(
      store: ObjectStoreName,
      key: String
  ): Maybe[IdbProjectionValue] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      _ <-
        if config.hasProjectionStore(store) then Sync.defer(())
        else
          Abort.fail(
            EventStoreError.StorageError(s"undeclared projection object store: ${store.asString}")
          )
      value <- backend.runTx(Chunk(store.asString), IdbTxMode.ReadOnly) { () =>
        IdbTxStep.Batch(
          Chunk(IdbTxRequest.Get(store.asString, IdbTxKey.Str(key))),
          resps =>
            resps.headOption match
              case Some(IdbTxResponse.Record(Maybe.Absent)) =>
                IdbTxStep.Complete(Maybe.empty[IdbProjectionValue])
              case Some(IdbTxResponse.Record(Maybe.Present(IdbRecord.Projection(pv)))) =>
                IdbTxStep.Complete(Maybe.Present(pv))
              case _ =>
                IdbTxStep.Abort(
                  EventStoreError.StorageError(
                    s"unexpected response reading projection store '${store.asString}'"
                  )
                )
        )
      }
    yield value

  /** Registers a post-commit listener invoked strictly after a non-empty newly committed `append`
    * transaction completes. Listeners are NOT invoked on idempotent retries, conflicts, or empty
    * batches.
    */
  def onCommit(listener: CommitNotification => Unit < Sync): IdbSubscription < Sync =
    listeners.subscribe(listener)

  /** Returns the `EventStore` view backed by this engine. */
  val eventStore: IndexedDbEventStore[B] = new IndexedDbEventStore(this)

  /** Returns the `CheckpointStore` view backed by this engine. */
  val checkpointStore: IndexedDbCheckpointStore[B] = new IndexedDbCheckpointStore(this)

  /** Returns the `SnapshotStore` view backed by this engine. */
  val snapshotStore: IndexedDbSnapshotStore[B] = new IndexedDbSnapshotStore(this)

  private[core] def ensureOpen: Unit < (Sync & Abort[EventStoreError]) =
    backend.isClosed.flatMap { closed =>
      if closed then Abort.fail(EventStoreError.StorageError("IndexedDB store is closed"))
      else ()
    }

  private def appendTxStores: Chunk[String] =
    if projections.isEmpty then Chunk(IdbSchemaConstants.eventsStoreName)
    else Chunk(IdbSchemaConstants.eventsStoreName) ++ config.projectionStores.map(_.name.asString)

  private[core] def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): AppendResult < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      _ <- Abort.get(checkIntraBatchDuplicateIds(streamId, events))
      outcome <- backend.runTx(appendTxStores, IdbTxMode.ReadWrite(config.durability)) { () =>
        buildAppendStartStep(streamId, expectedVersion, events, streamType)
      }
      _ <- outcome match
        case IndexedDbEngine.AppendOutcome.Committed(_, notification) =>
          listeners.dispatch(notification).andThen(afterLocalCommit(notification))
        case IndexedDbEngine.AppendOutcome.IdempotentRetry(_) |
            IndexedDbEngine.AppendOutcome.EmptyBatch(_) =>
          Sync.defer(())
    yield outcome.toAppendResult

  private[core] def readStream(
      streamId: StreamId,
      options: ReadStreamOptions
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      rangeResult = options.direction match
        case ReadDirection.Forward =>
          val loBytes = options.fromVersion.fold(IdbKeys.minInt64Key)(IdbKeys.streamVersionKey)
          IdbKeyRange.bound(
            IdbTxKey.StrBin(streamId.value, loBytes),
            IdbTxKey.StrBin(streamId.value, IdbKeys.maxInt64Key)
          )
        case ReadDirection.Backward =>
          val hiBytes = options.fromVersion.fold(IdbKeys.maxInt64Key)(IdbKeys.streamVersionKey)
          IdbKeyRange.bound(
            IdbTxKey.StrBin(streamId.value, IdbKeys.minInt64Key),
            IdbTxKey.StrBin(streamId.value, hiBytes)
          )
      range <- Abort.get(
        rangeResult.mapFailure(err =>
          EventStoreError.StorageError(s"invalid readStream range: $err")
        )
      )
      cursorDir = options.direction match
        case ReadDirection.Forward  => IdbCursorDirection.Next
        case ReadDirection.Backward => IdbCursorDirection.Prev
      limitOpt = options.batchSize.map(_.toInt)
      events <- backend.runTx(Chunk(IdbSchemaConstants.eventsStoreName), IdbTxMode.ReadOnly) { () =>
        IdbTxStep.Batch(
          Chunk(
            IdbTxRequest.ReadCursor(
              store = IdbSchemaConstants.eventsStoreName,
              index = Maybe.Present(IdbIndexNames.byStreamVersion),
              range = range,
              direction = cursorDir,
              limit = limitOpt
            )
          ),
          resps => decodeCursorEventsStep(resps, 0)
        )
      }
    yield events

  private[core] def readAll(
      options: ReadAllOptions
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    ensureOpen.flatMap { _ =>
      if options.afterPosition.exists(_.toLong == Long.MaxValue) then
        Chunk.empty[StoredEvent[Payload]]
      else
        val limitOpt = options.batchSize.map(_.toInt)
        val queryResult: Result[IndexedDbCodecError, (Maybe[String], IdbKeyRange)] =
          options.streamType match
            case Maybe.Absent =>
              val range: IdbKeyRange = options.afterPosition match
                case Maybe.Absent     => IdbKeyRange.All
                case Maybe.Present(p) =>
                  IdbKeyRange.LowerBound(IdbTxKey.Bin(IdbKeys.globalPositionKey(p)), open = true)
              Result.succeed((Maybe.empty, range))
            case Maybe.Present(st) =>
              options.afterPosition match
                case Maybe.Absent =>
                  IdbKeyRange
                    .bound(
                      IdbTxKey.StrBin(st.value, IdbKeys.minInt64Key),
                      IdbTxKey.StrBin(st.value, IdbKeys.maxInt64Key),
                      lowerOpen = false,
                      upperOpen = false
                    )
                    .map(r => (Maybe.Present(IdbIndexNames.byStreamTypePos), r))
                case Maybe.Present(p) =>
                  IdbKeyRange
                    .bound(
                      IdbTxKey.StrBin(st.value, IdbKeys.globalPositionKey(p)),
                      IdbTxKey.StrBin(st.value, IdbKeys.maxInt64Key),
                      lowerOpen = true,
                      upperOpen = false
                    )
                    .map(r => (Maybe.Present(IdbIndexNames.byStreamTypePos), r))
        Abort
          .get(
            queryResult
              .mapFailure(err => EventStoreError.StorageError(s"invalid readAll range: $err"))
          )
          .flatMap { case (indexOpt, range) =>
            backend.runTx(Chunk(IdbSchemaConstants.eventsStoreName), IdbTxMode.ReadOnly) { () =>
              IdbTxStep.Batch(
                Chunk(
                  IdbTxRequest.ReadCursor(
                    store = IdbSchemaConstants.eventsStoreName,
                    index = indexOpt,
                    range = range,
                    direction = IdbCursorDirection.Next,
                    limit = limitOpt
                  )
                ),
                resps => decodeCursorEventsStep(resps, 0)
              )
            }
          }
    }

  private[core] def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      range <- Abort.get(
        IdbKeyRange
          .bound(
            IdbTxKey.StrBin(streamId.value, IdbKeys.minInt64Key),
            IdbTxKey.StrBin(streamId.value, IdbKeys.maxInt64Key)
          )
          .mapFailure(err => EventStoreError.StorageError(s"invalid streamVersion range: $err"))
      )
      ver <- backend.runTx(Chunk(IdbSchemaConstants.eventsStoreName), IdbTxMode.ReadOnly) { () =>
        IdbTxStep.Batch(
          Chunk(
            IdbTxRequest.ReadCursor(
              store = IdbSchemaConstants.eventsStoreName,
              index = Maybe.Present(IdbIndexNames.byStreamVersion),
              range = range,
              direction = IdbCursorDirection.Prev,
              limit = Maybe.Present(1)
            )
          ),
          resps =>
            decodeCursorEvents(resps, 0) match
              case Result.Failure(err) => IdbTxStep.Abort(err)
              case panic: Result.Panic =>
                IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
              case Result.Success(evs) =>
                if evs.isEmpty then IdbTxStep.Complete(Maybe.empty[StreamVersion])
                else IdbTxStep.Complete(Maybe.Present(evs(0).streamVersion))
        )
      }
    yield ver

  private[core] def loadCheckpoint(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      pos <- backend.runTx(Chunk(IdbSchemaConstants.checkpointsStoreName), IdbTxMode.ReadOnly) {
        () =>
          IdbTxStep.Batch(
            Chunk(
              IdbTxRequest.Get(
                IdbSchemaConstants.checkpointsStoreName,
                IdbTxKey.Str(projection.value)
              )
            ),
            resps =>
              resps.headOption match
                case Some(IdbTxResponse.Record(Maybe.Absent)) =>
                  IdbTxStep.Complete(Maybe.empty[GlobalPosition])
                case Some(IdbTxResponse.Record(Maybe.Present(IdbRecord.Checkpoint(rec)))) =>
                  rec.toGlobalPosition match
                    case Result.Success(gp)  => IdbTxStep.Complete(Maybe.Present(gp))
                    case Result.Failure(err) =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(s"corrupt checkpoint record: $err")
                      )
                    case panic: Result.Panic =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(
                          s"corrupt checkpoint record: ${panicMessage(panic)}"
                        )
                      )
                case _ =>
                  IdbTxStep.Abort(
                    EventStoreError.StorageError("unexpected response reading checkpoint")
                  )
          )
      }
    yield pos

  private[core] def saveCheckpoint(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      _ <- Abort.get(
        IdbJsonCodec
          .checkNoLoneSurrogate("projection_name", projection.value)
          .mapFailure(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
      )
      _ <- backend.runTx(
        Chunk(IdbSchemaConstants.checkpointsStoreName),
        IdbTxMode.ReadWrite(config.durability)
      ) { () =>
        IdbTxStep.Batch(
          Chunk(
            IdbTxRequest.Put(
              store = IdbSchemaConstants.checkpointsStoreName,
              key = Maybe.Present(IdbTxKey.Str(projection.value)),
              value = IdbRecord.Checkpoint(IdbCheckpointRecord.fromGlobalPosition(position))
            )
          ),
          _ => IdbTxStep.Complete(())
        )
      }
    yield ()

  private[core] def loadSnapshot(
      streamId: StreamId
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      snap <- backend.runTx(Chunk(IdbSchemaConstants.snapshotsStoreName), IdbTxMode.ReadOnly) {
        () =>
          IdbTxStep.Batch(
            Chunk(
              IdbTxRequest.Get(
                IdbSchemaConstants.snapshotsStoreName,
                IdbTxKey.Str(streamId.value)
              )
            ),
            resps =>
              resps.headOption match
                case Some(IdbTxResponse.Record(Maybe.Absent)) =>
                  IdbTxStep.Complete(Maybe.empty[Snapshot])
                case Some(IdbTxResponse.Record(Maybe.Present(IdbRecord.Snapshot(rec)))) =>
                  rec.toSnapshot(streamId) match
                    case Result.Success(s)   => IdbTxStep.Complete(Maybe.Present(s))
                    case Result.Failure(err) =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(s"corrupt snapshot record: $err")
                      )
                    case panic: Result.Panic =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(
                          s"corrupt snapshot record: ${panicMessage(panic)}"
                        )
                      )
                case _ =>
                  IdbTxStep.Abort(
                    EventStoreError.StorageError("unexpected response reading snapshot")
                  )
          )
      }
    yield snap

  private[core] def saveSnapshot(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      rec <- Abort.get(
        IdbSnapshotRecord
          .fromSnapshot(snapshot)
          .mapFailure(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
      )
      _ <- backend.runTx(
        Chunk(IdbSchemaConstants.snapshotsStoreName),
        IdbTxMode.ReadWrite(config.durability)
      ) { () =>
        IdbTxStep.Batch(
          Chunk(
            IdbTxRequest.Put(
              store = IdbSchemaConstants.snapshotsStoreName,
              key = Maybe.Present(IdbTxKey.Str(snapshot.streamId.value)),
              value = IdbRecord.Snapshot(rec)
            )
          ),
          _ => IdbTxStep.Complete(())
        )
      }
    yield ()

  private def buildAppendStartStep(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    IdbKeyRange.bound(
      IdbTxKey.StrBin(streamId.value, IdbKeys.minInt64Key),
      IdbTxKey.StrBin(streamId.value, IdbKeys.maxInt64Key)
    ) match
      case Result.Failure(err) =>
        IdbTxStep.Abort(EventStoreError.StorageError(s"invalid stream head range: $err"))
      case panic: Result.Panic =>
        IdbTxStep.Abort(
          EventStoreError.StorageError(s"invalid stream head range: ${panicMessage(panic)}")
        )
      case Result.Success(streamRange) =>
        IdbTxStep.Batch(
          Chunk(
            IdbTxRequest.ReadCursor(
              store = IdbSchemaConstants.eventsStoreName,
              index = Maybe.Present(IdbIndexNames.byStreamVersion),
              range = streamRange,
              direction = IdbCursorDirection.Prev,
              limit = Maybe.Present(1)
            ),
            IdbTxRequest.ReadCursor(
              store = IdbSchemaConstants.eventsStoreName,
              index = Maybe.empty,
              range = IdbKeyRange.All,
              direction = IdbCursorDirection.Prev,
              limit = Maybe.Present(1)
            )
          ),
          resps => onHeadAndTailLoaded(streamId, expectedVersion, events, streamType, resps)
        )

  private def onHeadAndTailLoaded(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType],
      resps: Chunk[IdbTxResponse]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    val decodedHeadAndTail: Result[
      EventStoreError,
      (Chunk[StoredEvent[Payload]], Chunk[StoredEvent[Payload]])
    ] =
      for
        headEvs <- decodeCursorEvents(resps, 0)
        tailEvs <- decodeCursorEvents(resps, 1)
      yield (headEvs, tailEvs)
    decodedHeadAndTail match
      case Result.Failure(err) => IdbTxStep.Abort(err)
      case panic: Result.Panic =>
        IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
      case Result.Success((headEvs, tailEvs)) =>
        val actualVersion: Maybe[StreamVersion] =
          if headEvs.isEmpty then Maybe.empty else Maybe.Present(headEvs(0).streamVersion)
        val lastStreamPosition: Maybe[GlobalPosition] =
          if headEvs.isEmpty then Maybe.empty else Maybe.Present(headEvs(0).globalPosition)
        val existingType: Maybe[StreamType] =
          if headEvs.isEmpty then Maybe.empty else headEvs(0).streamType
        val maxGlobalPosition: Long =
          if tailEvs.isEmpty then 0L else tailEvs(0).globalPosition.toLong

        if !expectedVersion.matches(actualVersion) then
          val retryStartOpt: Option[Long] =
            if events.isEmpty then None
            else
              expectedVersion match
                case ExpectedVersion.NoStream                             => Some(1L)
                case ExpectedVersion.Exact(v) if v.toLong < Long.MaxValue =>
                  Some(v.toLong + 1L)
                case ExpectedVersion.Exact(_) | ExpectedVersion.Any |
                    ExpectedVersion.StreamExists =>
                  None
          (retryStartOpt, actualVersion) match
            case (Some(start), Maybe.Present(av))
                if start <= av.toLong && events.length.toLong <= av.toLong - start + 1L =>
              val end = start + (events.length.toLong - 1L)
              (IdbKeys.encodeInt64Key(start), IdbKeys.encodeInt64Key(end)) match
                case (Result.Success(startBytes), Result.Success(endBytes)) =>
                  IdbKeyRange.bound(
                    IdbTxKey.StrBin(streamId.value, startBytes),
                    IdbTxKey.StrBin(streamId.value, endBytes)
                  ) match
                    case Result.Failure(err) =>
                      IdbTxStep.Abort(EventStoreError.StorageError(s"invalid retry range: $err"))
                    case panic: Result.Panic =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(
                          s"invalid retry range: ${panicMessage(panic)}"
                        )
                      )
                    case Result.Success(retryRange) =>
                      IdbTxStep.Batch(
                        Chunk(
                          IdbTxRequest.ReadCursor(
                            store = IdbSchemaConstants.eventsStoreName,
                            index = Maybe.Present(IdbIndexNames.byStreamVersion),
                            range = retryRange,
                            direction = IdbCursorDirection.Next,
                            limit = Maybe.Present(events.length)
                          )
                        ),
                        retryResps =>
                          verifyPositionalRetry(
                            streamId,
                            expectedVersion,
                            actualVersion,
                            existingType,
                            streamType,
                            events,
                            retryResps
                          )
                      )
                case _ =>
                  IdbTxStep.Abort(
                    EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)
                  )
            case _ =>
              IdbTxStep.Abort(
                EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)
              )
        else
          resolveStreamType(streamId, actualVersion, existingType, streamType) match
            case Result.Failure(err) => IdbTxStep.Abort(err)
            case panic: Result.Panic =>
              IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
            case Result.Success(resolvedType) =>
              if events.isEmpty then
                IdbTxStep.Complete(
                  IndexedDbEngine.AppendOutcome.EmptyBatch(
                    AppendResult(
                      streamId = streamId,
                      nextExpectedVersion = actualVersion,
                      lastGlobalPosition = lastStreamPosition,
                      recordedEvents = Chunk.empty
                    )
                  )
                )
              else
                val idChecks = events.map { ev =>
                  IdbTxRequest.GetByIndex(
                    store = IdbSchemaConstants.eventsStoreName,
                    index = IdbIndexNames.byEventId,
                    key = IdbTxKey.Str(ev.eventId.value)
                  )
                }
                IdbTxStep.Batch(
                  idChecks,
                  idResps =>
                    onGlobalIdCheckComplete(
                      streamId = streamId,
                      actualVersion = actualVersion,
                      maxGlobalPosition = maxGlobalPosition,
                      resolvedType = resolvedType,
                      events = events,
                      idResps = idResps
                    )
                )

  private def verifyPositionalRetry(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      actualVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType],
      proposed: Chunk[ProposedEvent],
      retryResps: Chunk[IdbTxResponse]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    decodeCursorEvents(retryResps, 0) match
      case Result.Failure(err) => IdbTxStep.Abort(err)
      case panic: Result.Panic =>
        IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
      case Result.Success(slice) =>
        val idsMatch =
          slice.length == proposed.length && {
            @tailrec
            def loop(i: Int): Boolean =
              if i >= slice.length then true
              else if slice(i).eventId == proposed(i).eventId then loop(i + 1)
              else false
            loop(0)
          }
        if !idsMatch then
          IdbTxStep.Abort(
            EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actualVersion)
          )
        else
          resolveStreamType(streamId, actualVersion, existingType, suppliedType) match
            case Result.Failure(err) => IdbTxStep.Abort(err)
            case panic: Result.Panic =>
              IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
            case Result.Success(_) =>
              val lastEv = slice(slice.length - 1)
              IdbTxStep.Complete(
                IndexedDbEngine.AppendOutcome.IdempotentRetry(
                  AppendResult(
                    streamId = streamId,
                    nextExpectedVersion = Maybe.Present(lastEv.streamVersion),
                    lastGlobalPosition = Maybe.Present(lastEv.globalPosition),
                    recordedEvents = slice
                  )
                )
              )

  private def onGlobalIdCheckComplete(
      streamId: StreamId,
      actualVersion: Maybe[StreamVersion],
      maxGlobalPosition: Long,
      resolvedType: Maybe[StreamType],
      events: Chunk[ProposedEvent],
      idResps: Chunk[IdbTxResponse]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    if idResps.length != events.length then
      IdbTxStep.Abort(
        EventStoreError.StorageError(
          s"unexpected event_id lookup response count: expected ${events.length}, got ${idResps.length}"
        )
      )
    else
      @tailrec
      def inspectIdResponses(idx: Int): Result[EventStoreError, Unit] =
        if idx >= events.length then Result.unit
        else
          idResps(idx) match
            case IdbTxResponse.Record(opt) =>
              if opt.isDefined then
                Result.fail(EventStoreError.DuplicateEventId(streamId, events(idx).eventId))
              else inspectIdResponses(idx + 1)
            case IdbTxResponse.Records(_) | IdbTxResponse.Written =>
              Result.fail(
                EventStoreError.StorageError(
                  s"unexpected non-record response during event_id uniqueness check at index $idx"
                )
              )

      inspectIdResponses(0) match
        case Result.Failure(err) => IdbTxStep.Abort(err)
        case panic: Result.Panic =>
          IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
        case Result.Success(()) =>
          val baseSv = actualVersion.fold(0L)(_.toLong)
          val count = events.length.toLong
          if Long.MaxValue - baseSv < count then
            IdbTxStep.Abort(
              EventStoreError.StorageError(
                s"stream_version overflow on stream '${streamId.value}' (base=$baseSv, batch=$count)"
              )
            )
          else if Long.MaxValue - maxGlobalPosition < count then
            IdbTxStep.Abort(
              EventStoreError.StorageError(
                s"global_position overflow (base=$maxGlobalPosition, batch=$count)"
              )
            )
          else
            IdbTxStep.SampleClock(
              config.clock,
              recordedAt =>
                encodeAndWriteEvents(
                  streamId = streamId,
                  baseSv = baseSv,
                  baseGp = maxGlobalPosition,
                  resolvedType = resolvedType,
                  recordedAt = recordedAt,
                  events = events
                )
            )

  private def encodeAndWriteEvents(
      streamId: StreamId,
      baseSv: Long,
      baseGp: Long,
      resolvedType: Maybe[StreamType],
      recordedAt: moonrockz.eventing.Timestamp,
      events: Chunk[ProposedEvent]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    @tailrec
    def buildRecords(
        idx: Int,
        reqsRev: List[IdbTxRequest],
        storedRev: List[StoredEvent[Payload]]
    ): Result[EventStoreError, (Chunk[IdbTxRequest], Chunk[StoredEvent[Payload]])] =
      if idx >= events.length then
        Result.succeed((Chunk.from(reqsRev.reverse), Chunk.from(storedRev.reverse)))
      else
        val ev = events(idx)
        val svResult = StreamVersion
          .parse(baseSv + idx.toLong + 1L)
          .mapFailure(err => EventStoreError.StorageError(s"invalid next stream_version: $err"))
        val gpResult = GlobalPosition
          .parse(baseGp + idx.toLong + 1L)
          .mapFailure(err => EventStoreError.StorageError(s"invalid next global_position: $err"))
        val encoded = for
          sv <- svResult
          gp <- gpResult
          stored = StoredEvent[Payload](
            eventId = ev.eventId,
            streamId = streamId,
            streamType = resolvedType,
            streamVersion = sv,
            globalPosition = gp,
            eventType = ev.eventType,
            schemaVersion = ev.schemaVersion,
            recordedAt = recordedAt,
            metadata = ev.metadata,
            data = ev.payload
          )
          pair <- IdbEventRecord
            .fromStoredEventCanonical(stored)
            .mapFailure(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
        yield pair
        encoded match
          case Result.Failure(err)                        => Result.fail(err)
          case panic: Result.Panic                        => panic
          case Result.Success((wireRec, canonicalStored)) =>
            val addReq = IdbTxRequest.Add(
              store = IdbSchemaConstants.eventsStoreName,
              key = Maybe.empty,
              value = IdbRecord.Event(wireRec)
            )
            buildRecords(idx + 1, addReq :: reqsRev, canonicalStored :: storedRev)

    buildRecords(0, Nil, Nil) match
      case Result.Failure(err) => IdbTxStep.Abort(err)
      case panic: Result.Panic =>
        IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
      case Result.Success((addReqs, canonicalEvents)) =>
        val firstEv = canonicalEvents(0)
        val lastEv = canonicalEvents(canonicalEvents.length - 1)
        CommitNotification.parse(
          database = config.database,
          streamId = streamId,
          streamType = resolvedType,
          firstPosition = firstEv.globalPosition,
          lastPosition = lastEv.globalPosition,
          streamVersion = lastEv.streamVersion
        ) match
          case Result.Failure(err) =>
            IdbTxStep.Abort(EventStoreError.StorageError(s"invalid commit notification: $err"))
          case panic: Result.Panic =>
            IdbTxStep.Abort(
              EventStoreError.StorageError(s"invalid commit notification: ${panicMessage(panic)}")
            )
          case Result.Success(notification) =>
            val result = AppendResult(
              streamId = streamId,
              nextExpectedVersion = Maybe.Present(lastEv.streamVersion),
              lastGlobalPosition = Maybe.Present(lastEv.globalPosition),
              recordedEvents = canonicalEvents
            )
            val finishStep: IdbTxStep[IndexedDbEngine.AppendOutcome] =
              IdbTxStep.Complete(IndexedDbEngine.AppendOutcome.Committed(result, notification))
            IdbTxStep.Batch(
              addReqs,
              _ => runInlineProjections(0, canonicalEvents, finishStep)
            )

  /** Runs registered inline projections sequentially in registration order inside the same
    * `readwrite` transaction so later projections observe earlier `Put` and `Delete` mutations.
    */
  private def runInlineProjections(
      idx: Int,
      recordedEvents: Chunk[StoredEvent[Payload]],
      finishStep: IdbTxStep[IndexedDbEngine.AppendOutcome]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    if idx >= projections.length then finishStep
    else
      val proj = projections(idx)
      val keys = proj.keysToRead(recordedEvents)
      validateProjectionReadKeys(keys) match
        case Result.Failure(err) => IdbTxStep.Abort(err)
        case panic: Result.Panic =>
          IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
        case Result.Success(()) =>
          if keys.isEmpty then
            runProjectAndWrite(idx, proj, recordedEvents, IdbProjectionSnapshot.empty, finishStep)
          else
            val getReqs = keys.map(k => IdbTxRequest.Get(k.store.asString, IdbTxKey.Str(k.key)))
            IdbTxStep.Batch(
              getReqs,
              resps =>
                buildProjectionSnapshot(keys, resps) match
                  case Result.Failure(err) => IdbTxStep.Abort(err)
                  case panic: Result.Panic =>
                    IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
                  case Result.Success(snapshot) =>
                    runProjectAndWrite(idx, proj, recordedEvents, snapshot, finishStep)
            )

  private def runProjectAndWrite(
      idx: Int,
      proj: IndexedDbInlineProjection,
      recordedEvents: Chunk[StoredEvent[Payload]],
      snapshot: IdbProjectionSnapshot,
      finishStep: IdbTxStep[IndexedDbEngine.AppendOutcome]
  ): IdbTxStep[IndexedDbEngine.AppendOutcome] =
    proj.project(recordedEvents, snapshot) match
      case Result.Failure(err) =>
        // Preserve the projection's exact EventStoreError and abort the entire transaction.
        IdbTxStep.Abort(err)
      case panic: Result.Panic =>
        IdbTxStep.Abort(
          EventStoreError.StorageError(s"inline projection failed: ${panicMessage(panic)}")
        )
      case Result.Success(ops) =>
        encodeProjectionOps(ops) match
          case Result.Failure(err) => IdbTxStep.Abort(err)
          case panic: Result.Panic =>
            IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))
          case Result.Success(writeReqs) =>
            if writeReqs.isEmpty then runInlineProjections(idx + 1, recordedEvents, finishStep)
            else
              IdbTxStep.Batch(
                writeReqs,
                _ => runInlineProjections(idx + 1, recordedEvents, finishStep)
              )

  private def validateProjectionReadKeys(
      keys: Chunk[IdbProjectionKey]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(i: Int): Result[EventStoreError, Unit] =
      if i >= keys.length then Result.unit
      else
        val store = keys(i).store
        if !config.hasProjectionStore(store) then
          Result.fail(
            EventStoreError.StorageError(
              s"inline projection keysToRead referenced undeclared store '${store.asString}'"
            )
          )
        else loop(i + 1)
    loop(0)

  private def buildProjectionSnapshot(
      keys: Chunk[IdbProjectionKey],
      resps: Chunk[IdbTxResponse]
  ): Result[EventStoreError, IdbProjectionSnapshot] =
    if resps.length != keys.length then
      Result.fail(
        EventStoreError.StorageError(
          s"unexpected projection pre-fetch response count: expected ${keys.length}, got ${resps.length}"
        )
      )
    else
      @tailrec
      def loop(
          i: Int,
          accRev: List[(IdbProjectionKey, Maybe[IdbProjectionValue])]
      ): Result[EventStoreError, IdbProjectionSnapshot] =
        if i >= keys.length then
          Result.succeed(IdbProjectionSnapshot.fromEntries(Chunk.from(accRev.reverse)))
        else
          resps(i) match
            case IdbTxResponse.Record(opt) =>
              opt match
                case Maybe.Absent =>
                  loop(i + 1, (keys(i), Maybe.empty) :: accRev)
                case Maybe.Present(IdbRecord.Projection(pv)) =>
                  loop(i + 1, (keys(i), Maybe.Present(pv)) :: accRev)
                case Maybe.Present(_) =>
                  Result.fail(
                    EventStoreError.StorageError(
                      s"unexpected non-projection record in store '${keys(i).store.asString}'"
                    )
                  )
            case IdbTxResponse.Records(_) | IdbTxResponse.Written =>
              Result.fail(
                EventStoreError.StorageError(
                  s"unexpected non-record response reading projection key '${keys(i).key}'"
                )
              )
      loop(0, Nil)

  private def encodeProjectionOps(
      ops: Chunk[IdbProjectionOp]
  ): Result[EventStoreError, Chunk[IdbTxRequest]] =
    @tailrec
    def loop(
        i: Int,
        accRev: List[IdbTxRequest]
    ): Result[EventStoreError, Chunk[IdbTxRequest]] =
      if i >= ops.length then Result.succeed(Chunk.from(accRev.reverse))
      else
        ops(i) match
          case IdbProjectionOp.Put(store, key, value) =>
            if !config.hasProjectionStore(store) then
              Result.fail(
                EventStoreError.StorageError(
                  s"inline projection Put targeted undeclared store '${store.asString}'"
                )
              )
            else
              value.canonicalize match
                case Result.Failure(err) =>
                  Result.fail(EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
                case panic: Result.Panic       => panic
                case Result.Success(canonical) =>
                  val req = IdbTxRequest.Put(
                    store = store.asString,
                    key = Maybe.Present(IdbTxKey.Str(key)),
                    value = IdbRecord.Projection(canonical)
                  )
                  loop(i + 1, req :: accRev)
          case IdbProjectionOp.Delete(store, key) =>
            if !config.hasProjectionStore(store) then
              Result.fail(
                EventStoreError.StorageError(
                  s"inline projection Delete targeted undeclared store '${store.asString}'"
                )
              )
            else
              val req = IdbTxRequest.Delete(store = store.asString, key = IdbTxKey.Str(key))
              loop(i + 1, req :: accRev)
    loop(0, Nil)

  private def resolveStreamType(
      streamId: StreamId,
      actualVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType]
  ): Result[EventStoreError, Maybe[StreamType]] =
    actualVersion match
      case Maybe.Absent     => Result.succeed(suppliedType)
      case Maybe.Present(_) =>
        suppliedType match
          case Maybe.Absent            => Result.succeed(existingType)
          case Maybe.Present(supplied) =>
            existingType match
              case Maybe.Present(existing) if existing == supplied => Result.succeed(existingType)
              case Maybe.Present(existing)                         =>
                Result.fail(
                  EventStoreError.InvalidStream(
                    streamId,
                    s"stream_type mismatch: stream has '${existing.value}', cannot append with '${supplied.value}'"
                  )
                )
              case Maybe.Absent =>
                Result.fail(
                  EventStoreError.InvalidStream(
                    streamId,
                    s"stream_type mismatch: untyped stream cannot append with '${supplied.value}'"
                  )
                )

  private def checkIntraBatchDuplicateIds(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(idx: Int, seen: Set[String]): Result[EventStoreError, Unit] =
      if idx >= events.length then Result.unit
      else
        val eid = events(idx).eventId
        if seen.contains(eid.value) then
          Result.fail(EventStoreError.DuplicateEventId(streamId, eid))
        else loop(idx + 1, seen + eid.value)
    loop(0, Set.empty)

  private def decodeCursorEvents(
      resps: Chunk[IdbTxResponse],
      idx: Int
  ): Result[EventStoreError, Chunk[StoredEvent[Payload]]] =
    if idx < 0 || idx >= resps.length then
      Result.fail(EventStoreError.StorageError("missing cursor response in transaction batch"))
    else
      resps(idx) match
        case IdbTxResponse.Records(recs) =>
          @tailrec
          def loop(
              i: Int,
              accRev: List[StoredEvent[Payload]]
          ): Result[EventStoreError, Chunk[StoredEvent[Payload]]] =
            if i >= recs.length then Result.succeed(Chunk.from(accRev.reverse))
            else
              recs(i) match
                case IdbRecord.Event(evRec) =>
                  evRec.toStoredEvent match
                    case Result.Success(ev)  => loop(i + 1, ev :: accRev)
                    case Result.Failure(err) =>
                      Result.fail(EventStoreError.StorageError(s"corrupt event record: $err"))
                    case panic: Result.Panic => panic
                case _ =>
                  Result.fail(
                    EventStoreError.StorageError(
                      "unexpected non-event record in eventing_events cursor"
                    )
                  )
          loop(0, Nil)
        case _ =>
          Result.fail(
            EventStoreError.StorageError("unexpected non-cursor response in transaction batch")
          )

  private def decodeCursorEventsStep(
      resps: Chunk[IdbTxResponse],
      idx: Int
  ): IdbTxStep[Chunk[StoredEvent[Payload]]] =
    decodeCursorEvents(resps, idx) match
      case Result.Success(evs) => IdbTxStep.Complete(evs)
      case Result.Failure(err) => IdbTxStep.Abort(err)
      case panic: Result.Panic =>
        IdbTxStep.Abort(EventStoreError.StorageError(panicMessage(panic)))

  private def panicMessage(panic: Result.Panic): String =
    Option(panic.exception.getMessage).getOrElse(panic.exception.toString)
end IndexedDbEngine

object IndexedDbEngine:
  private[core] enum AppendOutcome:
    case Committed(result: AppendResult, notification: CommitNotification)
    case IdempotentRetry(result: AppendResult)
    case EmptyBatch(result: AppendResult)

    def toAppendResult: AppendResult =
      this match
        case AppendOutcome.Committed(r, _)    => r
        case AppendOutcome.IdempotentRetry(r) => r
        case AppendOutcome.EmptyBatch(r)      => r

  /** Initializes a new `IndexedDbEngine` backed by `backend`, `config`, and an empty post-commit
    * listener registry.
    */
  def init[B <: IdbBackend](config: IndexedDbConfig, backend: B): IndexedDbEngine[B] < Sync =
    CommitListenerRegistry.init(backend.isClosed).map { registry =>
      new IndexedDbEngine(
        config = config,
        backend = backend,
        projections = Chunk.empty,
        listeners = registry,
        afterLocalCommit = _ => ()
      )
    }

  /** Package-internal factory allowing `IndexedDbStore` to supply a shared `CommitListenerRegistry`
    * and post-local-dispatch `BroadcastChannel` hook.
    */
  private[indexeddb] def createWithRegistry[B <: IdbBackend](
      config: IndexedDbConfig,
      backend: B,
      listeners: CommitListenerRegistry,
      afterLocalCommit: CommitNotification => Unit < Sync
  ): IndexedDbEngine[B] =
    new IndexedDbEngine(
      config = config,
      backend = backend,
      projections = Chunk.empty,
      listeners = listeners,
      afterLocalCommit = afterLocalCommit
    )
end IndexedDbEngine

/** `EventStore` view backed by an `IndexedDbEngine`. */
final class IndexedDbEventStore[B <: IdbBackend] private[core] (
    private val engine: IndexedDbEngine[B]
) extends EventStore:
  override def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError]) =
    engine.append(streamId, expectedVersion, events, streamType)

  override def readStream(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    engine.readStream(streamId, options)

  override def readAll(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    engine.readAll(options)

  override def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    engine.streamVersion(streamId)
end IndexedDbEventStore

/** `CheckpointStore` view backed by an `IndexedDbEngine`. */
final class IndexedDbCheckpointStore[B <: IdbBackend] private[core] (
    private val engine: IndexedDbEngine[B]
) extends CheckpointStore:
  override def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    engine.loadCheckpoint(projection)

  override def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    engine.saveCheckpoint(projection, position)
end IndexedDbCheckpointStore

/** `SnapshotStore` view backed by an `IndexedDbEngine`. */
final class IndexedDbSnapshotStore[B <: IdbBackend] private[core] (
    private val engine: IndexedDbEngine[B]
) extends SnapshotStore:
  override def load(
      streamId: StreamId
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    engine.loadSnapshot(streamId)

  override def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    engine.saveSnapshot(snapshot)
end IndexedDbSnapshotStore
