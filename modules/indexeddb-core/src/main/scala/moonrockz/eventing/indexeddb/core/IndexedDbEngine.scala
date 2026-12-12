package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.AppendResult
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.CodecError
import moonrockz.eventing.EventId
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

/** Pure cross-target IndexedDB storage engine coordinating `EventStore`, `CheckpointStore`, and
  * `SnapshotStore` over any `IdbBackend` (`InMemoryIdbBackend` on JVM/JS/Native or
  * `BrowserIdbBackend` on Scala.js).
  */
final class IndexedDbEngine[B <: IdbBackend] private (
    val config: IndexedDbConfig,
    val backend: B
):
  /** Returns whether the underlying backend handle is closed. */
  def isClosed: Boolean < Sync = backend.isClosed

  /** Returns the first close reason recorded for the underlying backend, or `Maybe.empty`. */
  def closeReason: Maybe[IndexedDbCloseReason] < Sync = backend.closeReason

  /** Closes the underlying backend idempotently with `IndexedDbCloseReason.Explicit`. */
  def close: Unit < Sync = backend.close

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

  private[core] def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): AppendResult < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      _ <- Abort.get(checkIntraBatchDuplicateIds(streamId, events))
      outcome <- backend.runTx(
        Chunk(IdbSchemaConstants.eventsStoreName),
        IdbTxMode.ReadWrite(config.durability)
      ) { () =>
        buildAppendStartStep(streamId, expectedVersion, events, streamType)
      }
    yield outcome.toAppendResult

  private[core] def readStream(
      streamId: StreamId,
      options: ReadStreamOptions
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    for
      _ <- ensureOpen
      rangeEither = options.direction match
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
        rangeEither.left.map(err => EventStoreError.StorageError(s"invalid readStream range: $err"))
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
        val queryEither: Either[IndexedDbCodecError, (Maybe[String], IdbKeyRange)] =
          options.streamType match
            case Maybe.Absent =>
              val range: IdbKeyRange = options.afterPosition match
                case Maybe.Absent     => IdbKeyRange.All
                case Maybe.Present(p) =>
                  IdbKeyRange.LowerBound(IdbTxKey.Bin(IdbKeys.globalPositionKey(p)), open = true)
              Right((Maybe.empty, range))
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
            queryEither.left
              .map(err => EventStoreError.StorageError(s"invalid readAll range: $err"))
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
          .left
          .map(err => EventStoreError.StorageError(s"invalid streamVersion range: $err"))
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
              case Left(err)  => IdbTxStep.Abort(err)
              case Right(evs) =>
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
                    case Right(gp) => IdbTxStep.Complete(Maybe.Present(gp))
                    case Left(err) =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(s"corrupt checkpoint record: $err")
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
          .left
          .map(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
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
                    case Right(s)  => IdbTxStep.Complete(Maybe.Present(s))
                    case Left(err) =>
                      IdbTxStep.Abort(
                        EventStoreError.StorageError(s"corrupt snapshot record: $err")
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
          .left
          .map(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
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
      case Left(err) =>
        IdbTxStep.Abort(EventStoreError.StorageError(s"invalid stream head range: $err"))
      case Right(streamRange) =>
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
    (decodeCursorEvents(resps, 0), decodeCursorEvents(resps, 1)) match
      case (Left(err), _)                   => IdbTxStep.Abort(err)
      case (_, Left(err))                   => IdbTxStep.Abort(err)
      case (Right(headEvs), Right(tailEvs)) =>
        val actualVersion: Maybe[StreamVersion] =
          if headEvs.isEmpty then Maybe.empty else Maybe.Present(headEvs(0).streamVersion)
        val lastStreamPosition: Maybe[GlobalPosition] =
          if headEvs.isEmpty then Maybe.empty else Maybe.Present(headEvs(0).globalPosition)
        val existingType: Maybe[StreamType] =
          if headEvs.isEmpty then Maybe.empty else headEvs(0).streamType
        val maxGlobalPosition: Long =
          if tailEvs.isEmpty then 0L else tailEvs(0).globalPosition.toLong

        if !expectedVersion.matches(actualVersion) then
          // Case A: version mismatch. Only a non-empty NoStream or Exact(v) whose slice lies
          // within [1..actualVersion] is eligible for positional idempotent retry.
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
                case (Right(startBytes), Right(endBytes)) =>
                  IdbKeyRange.bound(
                    IdbTxKey.StrBin(streamId.value, startBytes),
                    IdbTxKey.StrBin(streamId.value, endBytes)
                  ) match
                    case Left(err) =>
                      IdbTxStep.Abort(EventStoreError.StorageError(s"invalid retry range: $err"))
                    case Right(retryRange) =>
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
          // Case B: expectedVersion matches actualVersion.
          resolveStreamType(streamId, actualVersion, existingType, streamType) match
            case Left(err)           => IdbTxStep.Abort(err)
            case Right(resolvedType) =>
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
      case Left(err)    => IdbTxStep.Abort(err)
      case Right(slice) =>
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
            case Left(err) => IdbTxStep.Abort(err)
            case Right(_)  =>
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
      def inspectIdResponses(idx: Int): Either[EventStoreError, Unit] =
        if idx >= events.length then Right(())
        else
          idResps(idx) match
            case IdbTxResponse.Record(opt) =>
              if opt.isDefined then
                Left(EventStoreError.DuplicateEventId(streamId, events(idx).eventId))
              else inspectIdResponses(idx + 1)
            case IdbTxResponse.Records(_) | IdbTxResponse.Written =>
              Left(
                EventStoreError.StorageError(
                  s"unexpected non-record response during event_id uniqueness check at index $idx"
                )
              )

      inspectIdResponses(0) match
        case Left(err) => IdbTxStep.Abort(err)
        case Right(()) =>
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
            // Admitted fresh non-empty append: sample clock ONCE inside transaction.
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
    ): Either[EventStoreError, (Chunk[IdbTxRequest], Chunk[StoredEvent[Payload]])] =
      if idx >= events.length then
        Right((Chunk.from(reqsRev.reverse), Chunk.from(storedRev.reverse)))
      else
        val ev = events(idx)
        val svEither = StreamVersion
          .parse(baseSv + idx.toLong + 1L)
          .left
          .map(err => EventStoreError.StorageError(s"invalid next stream_version: $err"))
        val gpEither = GlobalPosition
          .parse(baseGp + idx.toLong + 1L)
          .left
          .map(err => EventStoreError.StorageError(s"invalid next global_position: $err"))
        val encoded = for
          sv <- svEither
          gp <- gpEither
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
            .left
            .map(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
        yield pair
        encoded match
          case Left(err)                         => Left(err)
          case Right((wireRec, canonicalStored)) =>
            val addReq = IdbTxRequest.Add(
              store = IdbSchemaConstants.eventsStoreName,
              key = Maybe.empty,
              value = IdbRecord.Event(wireRec)
            )
            buildRecords(idx + 1, addReq :: reqsRev, canonicalStored :: storedRev)

    buildRecords(0, Nil, Nil) match
      case Left(err)                         => IdbTxStep.Abort(err)
      case Right((addReqs, canonicalEvents)) =>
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
          case Left(err) =>
            IdbTxStep.Abort(EventStoreError.StorageError(s"invalid commit notification: $err"))
          case Right(notification) =>
            val result = AppendResult(
              streamId = streamId,
              nextExpectedVersion = Maybe.Present(lastEv.streamVersion),
              lastGlobalPosition = Maybe.Present(lastEv.globalPosition),
              recordedEvents = canonicalEvents
            )
            IdbTxStep.Batch(
              addReqs,
              _ => IdbTxStep.Complete(IndexedDbEngine.AppendOutcome.Committed(result, notification))
            )

  private def resolveStreamType(
      streamId: StreamId,
      actualVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType]
  ): Either[EventStoreError, Maybe[StreamType]] =
    actualVersion match
      case Maybe.Absent     => Right(suppliedType)
      case Maybe.Present(_) =>
        suppliedType match
          case Maybe.Absent            => Right(existingType)
          case Maybe.Present(supplied) =>
            existingType match
              case Maybe.Present(existing) if existing == supplied => Right(existingType)
              case Maybe.Present(existing)                         =>
                Left(
                  EventStoreError.InvalidStream(
                    streamId,
                    s"stream_type mismatch: stream has '${existing.value}', cannot append with '${supplied.value}'"
                  )
                )
              case Maybe.Absent =>
                Left(
                  EventStoreError.InvalidStream(
                    streamId,
                    s"stream_type mismatch: untyped stream cannot append with '${supplied.value}'"
                  )
                )

  private def checkIntraBatchDuplicateIds(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Either[EventStoreError, Unit] =
    @tailrec
    def loop(idx: Int, seen: Set[String]): Either[EventStoreError, Unit] =
      if idx >= events.length then Right(())
      else
        val eid = events(idx).eventId
        if seen.contains(eid.value) then Left(EventStoreError.DuplicateEventId(streamId, eid))
        else loop(idx + 1, seen + eid.value)
    loop(0, Set.empty)

  private def decodeCursorEvents(
      resps: Chunk[IdbTxResponse],
      idx: Int
  ): Either[EventStoreError, Chunk[StoredEvent[Payload]]] =
    if idx < 0 || idx >= resps.length then
      Left(EventStoreError.StorageError("missing cursor response in transaction batch"))
    else
      resps(idx) match
        case IdbTxResponse.Records(recs) =>
          @tailrec
          def loop(
              i: Int,
              accRev: List[StoredEvent[Payload]]
          ): Either[EventStoreError, Chunk[StoredEvent[Payload]]] =
            if i >= recs.length then Right(Chunk.from(accRev.reverse))
            else
              recs(i) match
                case IdbRecord.Event(evRec) =>
                  evRec.toStoredEvent match
                    case Right(ev) => loop(i + 1, ev :: accRev)
                    case Left(err) =>
                      Left(EventStoreError.StorageError(s"corrupt event record: $err"))
                case _ =>
                  Left(
                    EventStoreError.StorageError(
                      "unexpected non-event record in eventing_events cursor"
                    )
                  )
          loop(0, Nil)
        case _ =>
          Left(EventStoreError.StorageError("unexpected non-cursor response in transaction batch"))

  private def decodeCursorEventsStep(
      resps: Chunk[IdbTxResponse],
      idx: Int
  ): IdbTxStep[Chunk[StoredEvent[Payload]]] =
    decodeCursorEvents(resps, idx) match
      case Right(evs) => IdbTxStep.Complete(evs)
      case Left(err)  => IdbTxStep.Abort(err)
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

  /** Creates a new `IndexedDbEngine` backed by `backend` and `config`. */
  def apply[B <: IdbBackend](config: IndexedDbConfig, backend: B): IndexedDbEngine[B] =
    new IndexedDbEngine(config, backend)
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
