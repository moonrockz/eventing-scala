package moonrockz.eventing.memory

import scala.annotation.tailrec

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.Structure
import moonrockz.eventing.*

private[memory] object PayloadIsolation:
  def isolateValue(value: Structure.Value): Structure.Value =
    value match
      case Structure.Value.Bytes(span) =>
        // `toArrayUnsafe` is safe here because `.clone()` immediately copies the backing array
        // before wrapping it in a fresh `Span`, so no mutable alias escapes. Replace if/when
        // `kyo.Span` exposes a safe deep-copy API.
        Structure.Value.Bytes(Span.from(span.toArrayUnsafe.clone()))
      case Structure.Value.Record(fields) =>
        Structure.Value.Record(fields.map { case (k, v) => (k, isolateValue(v)) })
      case Structure.Value.Sequence(elements) =>
        Structure.Value.Sequence(elements.map(isolateValue))
      case Structure.Value.MapEntries(entries) =>
        Structure.Value.MapEntries(
          entries.map { case (k, v) => (isolateValue(k), isolateValue(v)) }
        )
      case Structure.Value.VariantCase(name, inner) =>
        Structure.Value.VariantCase(name, isolateValue(inner))
      case leaf @ (Structure.Value.Null | Structure.Value.Bool(_) | Structure.Value.Integer(_) |
          Structure.Value.Decimal(_) | Structure.Value.BigNum(_) | Structure.Value.Str(_) |
          Structure.Value.Instant(_) | Structure.Value.Duration(_)) =>
        leaf

  def isolatePayload(payload: Payload): Payload =
    payload match
      case Payload.Json(value)        => Payload.Json(isolateValue(value))
      case bin @ Payload.Binary(_, _) => bin

  def isolateStoredEvent(event: StoredEvent[Payload]): StoredEvent[Payload] =
    event.copy(data = isolatePayload(event.data))

  def isolateSnapshot(snapshot: Snapshot): Snapshot =
    snapshot.copy(payload = isolatePayload(snapshot.payload))
end PayloadIsolation

private[memory] enum AppendPlan:
  case AlreadyDone(result: AppendResult)
  case Commit(
      effectiveStreamType: Maybe[StreamType],
      plannedVersions: Chunk[StreamVersion],
      plannedPositions: Chunk[GlobalPosition]
  )

private[memory] final case class InMemoryEventStoreState(
    streams: Map[StreamId, Vector[StoredEvent[Payload]]],
    streamTypes: Map[StreamId, Maybe[StreamType]],
    globalLog: Vector[StoredEvent[Payload]],
    knownEventIds: Set[EventId]
):
  def streamVersion(streamId: StreamId): Maybe[StreamVersion] =
    streams.get(streamId).flatMap(_.lastOption) match
      case Some(last) => Maybe.Present(last.streamVersion)
      case None       => Maybe.empty

  private def streamLastGlobalPosition(streamId: StreamId): Maybe[GlobalPosition] =
    streams.get(streamId).flatMap(_.lastOption) match
      case Some(last) => Maybe.Present(last.globalPosition)
      case None       => Maybe.empty

  private def lastGlobalPosition: Maybe[GlobalPosition] =
    globalLog.lastOption match
      case Some(last) => Maybe.Present(last.globalPosition)
      case None       => Maybe.empty

  /** Pure append preflight enforcing exact MoonBit validation order, 64-bit bounds safety,
    * positional slice idempotent retry, `StreamType` consistency, global `EventId` uniqueness, and
    * `StreamVersion`/`GlobalPosition` overflow checks before any `EventClock` read.
    */
  def validateAndPrepareAppend(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): Result[EventStoreError, AppendPlan] =
    for
      _ <- checkBatchUniqueIds(streamId, events)
      actual = streamVersion(streamId)
      plan <-
        if !expectedVersion.matches(actual) then
          matchIdempotentRetry(streamId, expectedVersion, events) match
            case Some(retryResult) =>
              val existingType = streamTypes.getOrElse(streamId, Maybe.empty)
              resolveExistingStreamType(streamId, existingType, streamType).map { _ =>
                AppendPlan.AlreadyDone(retryResult)
              }
            case None =>
              Result.fail(EventStoreError.ConcurrencyConflict(streamId, expectedVersion, actual))
        else
          val effectiveTypeResult: Result[EventStoreError, Maybe[StreamType]] =
            actual match
              case Maybe.Present(_) =>
                val existingType = streamTypes.getOrElse(streamId, Maybe.empty)
                resolveExistingStreamType(streamId, existingType, streamType)
              case Maybe.Absent =>
                Result.succeed(streamType)

          effectiveTypeResult.flatMap { effectiveStreamType =>
            if events.isEmpty then
              Result.succeed(
                AppendPlan.AlreadyDone(
                  AppendResult(
                    streamId = streamId,
                    nextExpectedVersion = actual,
                    lastGlobalPosition = streamLastGlobalPosition(streamId),
                    recordedEvents = Chunk.empty
                  )
                )
              )
            else
              for
                _ <- checkGlobalUniqueIds(streamId, events)
                coords <- preflightCoordinates(actual, lastGlobalPosition, events.size)
              yield
                val (plannedVersions, plannedPositions) = coords
                AppendPlan.Commit(
                  effectiveStreamType = effectiveStreamType,
                  plannedVersions = plannedVersions,
                  plannedPositions = plannedPositions
                )
          }
    yield plan

  /** Total state transition applying a validated `AppendPlan.Commit` at `recordedAt`, isolating
    * `Structure.Value.Bytes` leaves on both stored history and the returned `AppendResult`.
    */
  def commitAppend(
      streamId: StreamId,
      plan: AppendPlan.Commit,
      events: Chunk[ProposedEvent],
      recordedAt: Timestamp
  ): (InMemoryEventStoreState, AppendResult) =
    val storedForLog: Vector[StoredEvent[Payload]] =
      events.toVector
        .lazyZip(plan.plannedVersions.toVector)
        .lazyZip(plan.plannedPositions.toVector)
        .map { (proposed, ver, pos) =>
          StoredEvent(
            eventId = proposed.eventId,
            streamId = streamId,
            streamType = plan.effectiveStreamType,
            streamVersion = ver,
            globalPosition = pos,
            eventType = proposed.eventType,
            schemaVersion = proposed.schemaVersion,
            recordedAt = recordedAt,
            metadata = proposed.metadata,
            data = PayloadIsolation.isolatePayload(proposed.payload)
          )
        }

    val existingStream = streams.getOrElse(streamId, Vector.empty)
    val updatedStream = existingStream ++ storedForLog
    val updatedStreams = streams.updated(streamId, updatedStream)
    val updatedStreamTypes =
      if streamTypes.contains(streamId) then streamTypes
      else streamTypes.updated(streamId, plan.effectiveStreamType)
    val updatedGlobal = globalLog ++ storedForLog
    val updatedKnownIds = knownEventIds ++ storedForLog.map(_.eventId)

    val nextState = InMemoryEventStoreState(
      streams = updatedStreams,
      streamTypes = updatedStreamTypes,
      globalLog = updatedGlobal,
      knownEventIds = updatedKnownIds
    )

    val isolatedReceiptEvents =
      Chunk.from(storedForLog.map(PayloadIsolation.isolateStoredEvent))
    val result = AppendResult(
      streamId = streamId,
      nextExpectedVersion = Maybe.fromOption(plan.plannedVersions.lastOption),
      lastGlobalPosition = Maybe.fromOption(plan.plannedPositions.lastOption),
      recordedEvents = isolatedReceiptEvents
    )
    (nextState, result)

  /** Reads events from `streamId` with 64-bit bounds checking before `Int` indexing and full
    * `Payload` isolation on returned events.
    */
  def readStream(
      streamId: StreamId,
      options: ReadStreamOptions
  ): Chunk[StoredEvent[Payload]] =
    streams.get(streamId) match
      case None                           => Chunk.empty
      case Some(events) if events.isEmpty => Chunk.empty
      case Some(events)                   =>
        val len = events.length
        val len64 = len.toLong
        val limit = options.batchSize.fold(len)(_.toInt)
        options.direction match
          case ReadDirection.Forward =>
            val startIdxOpt: Option[Int] = options.fromVersion match
              case Maybe.Absent           => Some(0)
              case Maybe.Present(fromVer) =>
                val v64 = fromVer.toLong
                if v64 > len64 then None
                else Some((v64 - 1L).toInt)
            startIdxOpt match
              case None           => Chunk.empty
              case Some(startIdx) =>
                val count = math.min(limit, len - startIdx)
                Chunk.from(
                  events
                    .slice(startIdx, startIdx + count)
                    .map(PayloadIsolation.isolateStoredEvent)
                )
          case ReadDirection.Backward =>
            val startIdx = options.fromVersion match
              case Maybe.Absent           => len - 1
              case Maybe.Present(fromVer) =>
                val v64 = fromVer.toLong
                if v64 >= len64 then len - 1
                else (v64 - 1L).toInt
            val count = math.min(limit, startIdx + 1)
            val fromIdx = startIdx - count + 1
            Chunk.from(
              events
                .slice(fromIdx, startIdx + 1)
                .reverseIterator
                .map(PayloadIsolation.isolateStoredEvent)
                .toVector
            )

  /** Reads events from the global log in strictly increasing `GlobalPosition` order with 64-bit
    * bounds checks, applying `BatchSize` after `StreamType` filtering and isolating `Payload`s.
    */
  def readAll(options: ReadAllOptions): Chunk[StoredEvent[Payload]] =
    val len = globalLog.length
    if len == 0 then Chunk.empty
    else
      val len64 = len.toLong
      val startIdxOpt: Option[Int] = options.afterPosition match
        case Maybe.Absent       => Some(0)
        case Maybe.Present(pos) =>
          val pos64 = pos.toLong
          if pos64 >= len64 then None
          else Some(pos64.toInt)
      startIdxOpt match
        case None           => Chunk.empty
        case Some(startIdx) =>
          val tail = globalLog.view.slice(startIdx, len)
          val filtered = options.streamType match
            case Maybe.Absent            => tail
            case Maybe.Present(expected) =>
              tail.filter(_.streamType == Maybe.Present(expected))
          val limited = options.batchSize match
            case Maybe.Absent      => filtered
            case Maybe.Present(bs) => filtered.take(bs.toInt)
          Chunk.from(limited.map(PayloadIsolation.isolateStoredEvent).toVector)

  private def checkBatchUniqueIds(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(idx: Int, seen: Set[EventId]): Result[EventStoreError, Unit] =
      if idx >= events.size then Result.unit
      else
        val id = events(idx).eventId
        if seen.contains(id) then Result.fail(EventStoreError.DuplicateEventId(streamId, id))
        else loop(idx + 1, seen + id)
    loop(0, Set.empty)

  private def checkGlobalUniqueIds(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    events.find(e => knownEventIds.contains(e.eventId)) match
      case Some(dup) => Result.fail(EventStoreError.DuplicateEventId(streamId, dup.eventId))
      case None      => Result.unit

  private def resolveExistingStreamType(
      streamId: StreamId,
      existingType: Maybe[StreamType],
      suppliedType: Maybe[StreamType]
  ): Result[EventStoreError, Maybe[StreamType]] =
    suppliedType match
      case Maybe.Absent            => Result.succeed(existingType)
      case Maybe.Present(supplied) =>
        existingType match
          case Maybe.Present(existing) =>
            if existing == supplied then Result.succeed(Maybe.Present(existing))
            else
              Result.fail(
                EventStoreError.InvalidStream(
                  streamId,
                  "stream already exists with a different StreamType"
                )
              )
          case Maybe.Absent =>
            Result.fail(
              EventStoreError.InvalidStream(
                streamId,
                "stream already exists without a StreamType"
              )
            )

  private def matchIdempotentRetry(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      proposed: Chunk[ProposedEvent]
  ): Option[AppendResult] =
    if proposed.isEmpty then None
    else
      streams.get(streamId).flatMap { existing =>
        val start64Opt: Option[Long] = expectedVersion match
          case ExpectedVersion.NoStream     => Some(0L)
          case ExpectedVersion.Exact(ver)   => Some(ver.toLong)
          case ExpectedVersion.Any          => None
          case ExpectedVersion.StreamExists => None

        start64Opt.flatMap { start64 =>
          val existingLen64 = existing.length.toLong
          val proposedLen64 = proposed.length.toLong
          if start64 < 0L || start64 > existingLen64 || proposedLen64 > existingLen64 - start64 then
            None
          else
            val startIdx = start64.toInt
            val len = proposed.length
            val allMatch =
              (0 until len).forall(i => existing(startIdx + i).eventId == proposed(i).eventId)
            if !allMatch then None
            else
              val slice = existing
                .slice(startIdx, startIdx + len)
                .map(PayloadIsolation.isolateStoredEvent)
              slice.lastOption.map { last =>
                AppendResult(
                  streamId = streamId,
                  nextExpectedVersion = Maybe.Present(last.streamVersion),
                  lastGlobalPosition = Maybe.Present(last.globalPosition),
                  recordedEvents = Chunk.from(slice)
                )
              }
        }
      }

  private def preflightCoordinates(
      startVersion: Maybe[StreamVersion],
      startPosition: Maybe[GlobalPosition],
      count: Int
  ): Result[EventStoreError, (Chunk[StreamVersion], Chunk[GlobalPosition])] =
    @tailrec
    def loop(
        remaining: Int,
        curVer: Maybe[StreamVersion],
        curPos: Maybe[GlobalPosition],
        versAcc: Vector[StreamVersion],
        posAcc: Vector[GlobalPosition]
    ): Result[EventStoreError, (Chunk[StreamVersion], Chunk[GlobalPosition])] =
      if remaining <= 0 then Result.succeed((Chunk.from(versAcc), Chunk.from(posAcc)))
      else
        val nextVerResult: Result[EventStoreError, StreamVersion] = curVer match
          case Maybe.Absent     => Result.succeed(StreamVersion.first)
          case Maybe.Present(v) =>
            v.next.mapFailure(_ => EventStoreError.StorageError("stream version overflow"))
        nextVerResult match
          case Result.Failure(err)     => Result.fail(err)
          case panic: Result.Panic     => panic
          case Result.Success(nextVer) =>
            val nextPosResult: Result[EventStoreError, GlobalPosition] = curPos match
              case Maybe.Absent     => Result.succeed(GlobalPosition.first)
              case Maybe.Present(p) =>
                p.next.mapFailure(_ => EventStoreError.StorageError("global position overflow"))
            nextPosResult match
              case Result.Failure(err)     => Result.fail(err)
              case panic: Result.Panic     => panic
              case Result.Success(nextPos) =>
                loop(
                  remaining - 1,
                  Maybe.Present(nextVer),
                  Maybe.Present(nextPos),
                  versAcc :+ nextVer,
                  posAcc :+ nextPos
                )

    loop(count, startVersion, startPosition, Vector.empty, Vector.empty)
end InMemoryEventStoreState

private[memory] object InMemoryEventStoreState:
  val empty: InMemoryEventStoreState =
    InMemoryEventStoreState(
      streams = Map.empty,
      streamTypes = Map.empty,
      globalLog = Vector.empty,
      knownEventIds = Set.empty
    )
end InMemoryEventStoreState
