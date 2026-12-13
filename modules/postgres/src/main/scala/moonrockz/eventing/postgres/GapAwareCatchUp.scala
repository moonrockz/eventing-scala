package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.BatchSize
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.EventCodec
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionHandler
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamType
import scala.annotation.tailrec

/** Immutable progress summary returned by `GapAwareCatchUp.catchUpOnce` and `catchUpAll`. */
final case class GapCatchUpSummary(
    eventsProcessed: Int,
    lastCheckpoint: Maybe[GlobalPosition],
    status: CatchUpStatus
) derives CanEqual

/** MVCC sequence-gap-aware catch-up projection runner over `PgEventStore` and `CheckpointStore`.
  *
  * Executes a single MVCC-consistent CTE query capturing `pg_snapshot_xmin`/`pg_snapshot_xmax`
  * alongside unfiltered global-log rows (preventing false gaps from other stream types), reserves a
  * fresh reader XID fence (`SELECT pg_current_xact_id()::text`) whenever a new gap is observed so
  * reversed-XID writers are never skipped, filters by `streamType` only on handler delivery, and
  * serializes `load -> read -> handle -> save -> tracker publication` through `PgFifoGate`.
  *
  * If `checkpoints.save` fails after `handler.handle` succeeds, the handler may observe those
  * events again on retry (at-least-once delivery); callers requiring exactly-once state updates
  * should use idempotent handlers or commit handler state and checkpoint atomically via `PgTx`.
  */
final class GapAwareCatchUp[E] private (
    val store: PgEventStore,
    val checkpoints: CheckpointStore,
    val projectionName: ProjectionName,
    val batchSize: BatchSize,
    val codec: EventCodec[E],
    val handler: ProjectionHandler[E],
    val streamType: Maybe[StreamType],
    val policy: GapPolicy,
    private val gate: PgFifoGate,
    private val trackerRef: AtomicRef[SequenceGapTracker]
):

  /** Returns the current immutable `SequenceGapTracker` snapshot. */
  def currentTracker: SequenceGapTracker < Sync = trackerRef.get

  /** Processes at most one MVCC-consistent batch after the durable checkpoint. */
  def catchUpOnce: GapCatchUpSummary < (Async & Abort[EventStoreError]) =
    catchUpStep.map(_._1)

  private def catchUpStep: (GapCatchUpSummary, Boolean) < (Async & Abort[EventStoreError]) =
    gate.withPermit {
      for
        durableCp <- checkpoints.load(projectionName)
        prevTracker <- trackerRef.get
        alignedTracker =
          if prevTracker.lastCheckpoint == durableCp then prevTracker
          else SequenceGapTracker(policy = policy, lastCheckpoint = durableCp)
        effectiveLimit = math.min(batchSize.toInt, policy.maxGapSpan.toInt)
        readRes <- readAllWithSnapshot(alignedTracker.lastCheckpoint, effectiveLimit)
        (snapshot, rawBatch) = readRes
        fenceOpt <-
          if needsFreshFence(alignedTracker, rawBatch) then
            reserveReaderFenceXid.map(Maybe.Present(_))
          else (Maybe.empty: Maybe[PgXid8] < (Async & Abort[EventStoreError]))
        now <- store.config.clock.now
        step = alignedTracker.advance(rawBatch, snapshot, fenceOpt, now)
        deliveredCount <- deliverFiltered(step.deliverable)
        checkpointAdvanced = step.nextCheckpoint != alignedTracker.lastCheckpoint
        _ <- step.nextCheckpoint match
          case Maybe.Present(nextCp) if checkpointAdvanced =>
            checkpoints.save(projectionName, nextCp)
          case _ =>
            ((): Unit < (Async & Abort[EventStoreError]))
        _ <- trackerRef.set(step.tracker)
      yield (
        GapCatchUpSummary(
          eventsProcessed = deliveredCount,
          lastCheckpoint = step.nextCheckpoint,
          status = step.status
        ),
        checkpointAdvanced
      )
    }

  /** Repeatedly runs `catchUpOnce` until caught up (no further checkpoint advancement) or holding
    * an active gap, returning the cumulative count of delivered events and the final status.
    */
  def catchUpAll: GapCatchUpSummary < (Async & Abort[EventStoreError]) =
    def loop(totalProcessed: Int): GapCatchUpSummary < (Async & Abort[EventStoreError]) =
      catchUpStep.flatMap { (step, checkpointAdvanced) =>
        val updatedTotal = totalProcessed + step.eventsProcessed
        step.status match
          case CatchUpStatus.CaughtUp =>
            if checkpointAdvanced then loop(updatedTotal)
            else GapCatchUpSummary(updatedTotal, step.lastCheckpoint, step.status)
          case _: CatchUpStatus.AdvancedPastPermanentGap =>
            loop(updatedTotal)
          case _: CatchUpStatus.HoldingGap =>
            GapCatchUpSummary(updatedTotal, step.lastCheckpoint, step.status)
          case _: CatchUpStatus.WaitingForActiveWriters =>
            GapCatchUpSummary(updatedTotal, step.lastCheckpoint, step.status)
      }
    loop(0)

  /** Returns `true` when `rawBatch` exposes a gap that is not already tracked with an existing
    * `PendingGap` at that position, requiring a fresh reader `pg_current_xact_id()` fence.
    */
  private def needsFreshFence(
      tracker: SequenceGapTracker,
      rawBatch: Chunk[StoredEvent[Payload]]
  ): Boolean =
    val unread = tracker.lastCheckpoint match
      case Maybe.Absent     => rawBatch
      case Maybe.Present(p) => rawBatch.filter(_.globalPosition.toLong > p.toLong)
    if unread.isEmpty then false
    else
      tracker.expectedNextPosition match
        case Maybe.Absent            => false
        case Maybe.Present(expected) =>
          val firstPos = unread(0).globalPosition
          if firstPos != expected then
            tracker.pendingGap match
              case Maybe.Present(existing)
                  if existing.missingFrom == expected && existing.fenceXid.isDefined =>
                false
              case _ => true
          else hasInternalGap(unread)

  private def hasInternalGap(events: Chunk[StoredEvent[Payload]]): Boolean =
    val n = events.length
    @tailrec
    def loop(idx: Int): Boolean =
      if idx >= n then false
      else if events(idx).globalPosition.toLong != events(idx - 1).globalPosition.toLong + 1L then
        true
      else loop(idx + 1)
    loop(1)

  /** Reserves a fresh reader transaction ID strictly AFTER observing a gap so `xmin >= fenceXid`
    * proves every writer that had already allocated a missing `BIGSERIAL` slot has finished.
    */
  private def reserveReaderFenceXid: PgXid8 < (Async & Abort[EventStoreError]) =
    val q = PgQuery.sql("SELECT pg_current_xact_id()::text")
    store.pool.queryOne(q).flatMap {
      case Maybe.Absent =>
        Abort.fail(EventStoreError.StorageError("SELECT pg_current_xact_id() returned no row"))
      case Maybe.Present(row) =>
        PgCodec.readRequiredString(row, 0).flatMap(Abort.get).flatMap { raw =>
          Abort.get(
            PgXid8
              .parse(raw)
              .mapFailure(e =>
                EventStoreError.StorageError(s"corrupt pg_current_xact_id '$raw': $e")
              )
          )
        }
    }

  /** Fetches `(PgTxSnapshot, Chunk[StoredEvent[Payload]])` in ONE MVCC-consistent SQL CTE query
    * across ALL streams unfiltered.
    */
  private[postgres] def readAllWithSnapshot(
      afterPosition: Maybe[GlobalPosition],
      limit: Int
  ): (PgTxSnapshot, Chunk[StoredEvent[Payload]]) < (Async & Abort[EventStoreError]) =
    val afterLong = afterPosition.fold(0L)(_.toLong)
    val sql =
      "WITH snap AS (" +
        "SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS snap_xmin, " +
        "pg_snapshot_xmax(pg_current_snapshot())::text AS snap_xmax" +
        "), batch AS (" +
        "SELECT e.seq_id, e.event_id, e.stream_id, s.stream_type, e.stream_version, " +
        "e.event_type, e.schema_version, e.payload_kind, e.data::text AS data_text, e.data_binary, " +
        "e.content_type, e.correlation_id, e.causation_id, e.metadata::text AS meta_text, " +
        "e.metadata_raw, " + PgCodec.finiteEpochMillisSql("e.timestamp") + " AS ts_ms " +
        "FROM " + store.layout.eventsTable + " e JOIN " + store.layout.streamsTable +
        " s ON s.stream_id = e.stream_id " +
        "WHERE e.seq_id > $1 ORDER BY e.seq_id ASC LIMIT $2" +
        ") SELECT snap.snap_xmin, snap.snap_xmax, " +
        "b.seq_id, b.event_id, b.stream_id, b.stream_type, b.stream_version, " +
        "b.event_type, b.schema_version, b.payload_kind, b.data_text, b.data_binary, " +
        "b.content_type, b.correlation_id, b.causation_id, b.meta_text, b.metadata_raw, b.ts_ms " +
        "FROM snap LEFT JOIN batch b ON TRUE ORDER BY b.seq_id ASC"
    val q = PgQuery.raw(sql, Chunk(PgParam.Int64(afterLong), PgParam.Int32(limit)))
    for
      rows <- store.pool.query(q)
      _ <-
        if rows.isEmpty then
          Abort.fail(
            EventStoreError.StorageError("readAllWithSnapshot CTE returned no snapshot row")
          )
        else ((): Unit < (Async & Abort[EventStoreError]))
      first = rows(0)
      xminRaw <- PgCodec.readRequiredString(first, 0).flatMap(Abort.get)
      xmaxRaw <- PgCodec.readRequiredString(first, 1).flatMap(Abort.get)
      xmin <- Abort.get(
        PgXid8
          .parse(xminRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt pg_snapshot_xmin '$xminRaw': $e"))
      )
      xmax <- Abort.get(
        PgXid8
          .parse(xmaxRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt pg_snapshot_xmax '$xmaxRaw': $e"))
      )
      snapshot <- Abort.get(
        PgTxSnapshot
          .parse(xmin, xmax)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt PostgreSQL snapshot bounds: $e"))
      )
      firstSeqOpt <- PgCodec.readOptionalLong(first, 2).flatMap(Abort.get)
      events <- firstSeqOpt match
        case Maybe.Absent => (
          Chunk.empty: Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError])
        )
        case Maybe.Present(_) => store.decodeEventRows(rows, offset = 2)
    yield (snapshot, events)

  private def deliverFiltered(
      rawEvents: Chunk[StoredEvent[Payload]]
  ): Int < (Async & Abort[EventStoreError]) =
    val matching = streamType match
      case Maybe.Absent     => rawEvents
      case Maybe.Present(t) => rawEvents.filter(_.streamType == Maybe.Present(t))
    if matching.isEmpty then 0
    else
      for
        decoded <- decodeAll(matching)
        _ <- handler.handle(decoded)
      yield decoded.length

  private def decodeAll(
      rawEvents: Chunk[StoredEvent[Payload]]
  ): Chunk[StoredEvent[E]] < (Async & Abort[EventStoreError]) =
    val n = rawEvents.length
    @tailrec
    def loop(
        idx: Int,
        acc: List[StoredEvent[E]]
    ): Result[EventStoreError, Chunk[StoredEvent[E]]] =
      if idx >= n then Result.succeed(Chunk.from(acc.reverse))
      else
        val ev = rawEvents(idx)
        codec.decodeStored(ev) match
          case Result.Failure(err)         => Result.fail(EventStoreError.CodecError(err))
          case panic: Result.Panic         => panic
          case Result.Success(domainEvent) =>
            loop(idx + 1, domainEvent :: acc)

    Abort.get(loop(0, Nil))
end GapAwareCatchUp

object GapAwareCatchUp:
  /** Initializes a `GapAwareCatchUp` runner backed by `store` and `checkpoints`. */
  def init[E](
      store: PgEventStore,
      checkpoints: CheckpointStore,
      projectionName: ProjectionName,
      batchSize: BatchSize,
      codec: EventCodec[E],
      handler: ProjectionHandler[E],
      streamType: Maybe[StreamType] = Maybe.empty,
      policy: GapPolicy = GapPolicy.default
  ): GapAwareCatchUp[E] < Sync =
    for
      gate <- PgFifoGate.init
      trackerRef <- AtomicRef.init(SequenceGapTracker(policy = policy))
    yield new GapAwareCatchUp(
      store = store,
      checkpoints = checkpoints,
      projectionName = projectionName,
      batchSize = batchSize,
      codec = codec,
      handler = handler,
      streamType = streamType,
      policy = policy,
      gate = gate,
      trackerRef = trackerRef
    )
end GapAwareCatchUp
