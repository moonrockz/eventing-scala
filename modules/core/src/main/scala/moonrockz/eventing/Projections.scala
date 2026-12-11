package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe

/** Live stream projection workflows over pure `View[S, E]` folds. */
object Projections:
  /** Runs a Live projection by folding a pure `View[S, E]` over a single stream in `store`.
    *
    * Always folds from `view.initialState` across the stream (paginating by `batchSize` when
    * supplied), or restores a consistent `(state, streamVersion)` pair from `snapshots` and folds
    * only tail events after `snapshot.streamVersion`. Never reads or writes a position-only
    * `CheckpointStore`.
    */
  def projectStream[S, E](
      store: EventStore,
      streamId: StreamId,
      view: View[S, E],
      upcaster: Maybe[Upcaster] = Maybe.empty,
      batchSize: Maybe[BatchSize] = Maybe.empty,
      snapshots: Maybe[SnapshotSource[S]] = Maybe.empty[SnapshotSource[S]]
  )(using codec: EventCodec[E]): S < (Async & Abort[EventStoreError]) =
    val effectiveCodec = upcaster.fold(codec)(codec.withUpcaster)
    StreamFolding
      .foldStreamWithStore(
        store = store,
        streamId = streamId,
        initialState = view.initial,
        evolve = view.evolve,
        codec = effectiveCodec,
        batchSize = batchSize,
        snapshots = snapshots
      )
      .map(_._1)
end Projections

/** Explicit effectful handler owning durable read-model persistence for `CatchUpRunner`.
  *
  * Unlike a stateless in-memory `View[S, E]`, a `ProjectionHandler[E]` persists its own read-model
  * state across restarts and must handle replay of an uncommitted batch idempotently (for example,
  * by guarding on `GlobalPosition` or `EventId`) under at-least-once delivery.
  */
trait ProjectionHandler[E]:
  /** Processes a batch of decoded events in strictly ascending `GlobalPosition` order. */
  def handle(batch: Chunk[StoredEvent[E]]): Unit < (Async & Abort[EventStoreError])

object ProjectionHandler:
  /** Constructs a `ProjectionHandler[E]` from an explicit batch-handling function. */
  def apply[E](
      fn: Chunk[StoredEvent[E]] => Unit < (Async & Abort[EventStoreError])
  ): ProjectionHandler[E] =
    new ProjectionHandler[E]:
      def handle(batch: Chunk[StoredEvent[E]]): Unit < (Async & Abort[EventStoreError]) = fn(batch)
end ProjectionHandler

/** Immutable progress summary returned by `CatchUpRunner.catchUpOnce` and
  * `CatchUpRunner.catchUpAll`.
  */
final case class CatchUpSummary(
    eventsProcessed: Int,
    lastPosition: Maybe[GlobalPosition]
)

/** Checkpointed catch-up projection runner reading the global event log in ascending
  * `GlobalPosition` order, invoking an explicit durable `ProjectionHandler[E]`, and advancing
  * `CheckpointStore` only after each batch succeeds.
  */
final case class CatchUpRunner[E] private (
    store: EventStore,
    checkpoints: CheckpointStore,
    projectionName: ProjectionName,
    batchSize: BatchSize,
    codec: EventCodec[E],
    handler: ProjectionHandler[E],
    streamType: Maybe[StreamType]
):
  private def batchLastPosition(
      decodedBatch: Chunk[StoredEvent[E]]
  ): GlobalPosition < Abort[EventStoreError] =
    decodedBatch.lastOption match
      case Some(lastEvent) => lastEvent.globalPosition
      case None            =>
        Abort.fail(EventStoreError.StorageError("decoded batch unexpectedly empty"))

  /** Processes at most one batch of events strictly after the saved checkpoint in
    * `CheckpointStore`.
    *
    * Decodes the batch in `GlobalPosition` order, invokes `handler.handle`, and persists the
    * batch's last `GlobalPosition` only after the handler succeeds. If no new events exist, neither
    * `handler.handle` nor `checkpoints.save` is invoked.
    */
  def catchUpOnce: CatchUpSummary < (Async & Abort[EventStoreError]) =
    checkpoints.load(projectionName).flatMap { lastPos =>
      val options = ReadAllOptions.default
        .withAfterPosition(lastPos)
        .withStreamType(streamType)
        .withBatchSize(Maybe.Present(batchSize))
      store.readAll(options).flatMap { rawBatch =>
        if rawBatch.isEmpty then CatchUpSummary(eventsProcessed = 0, lastPosition = lastPos)
        else
          for
            decodedBatch <- StreamFolding.liftEither(
              StreamFolding.decodeEventBatch(codec, rawBatch)
            )
            _ <- handler.handle(decodedBatch)
            batchLastPos <- batchLastPosition(decodedBatch)
            _ <- checkpoints.save(projectionName, batchLastPos)
          yield CatchUpSummary(
            eventsProcessed = decodedBatch.size,
            lastPosition = Maybe.Present(batchLastPos)
          )
      }
    }

  /** Processes all currently available batches strictly after the saved checkpoint until the global
    * log returns fewer than `batchSize` events (or is empty).
    *
    * Persists the checkpoint after each successful batch. If decoding, `handler.handle`, or
    * `checkpoints.save` aborts on a batch, the checkpoint remains at the last previously committed
    * batch and the error propagates.
    */
  def catchUpAll: CatchUpSummary < (Async & Abort[EventStoreError]) =
    val pageLimit = batchSize.toInt

    def loop(
        lastPos: Maybe[GlobalPosition],
        totalProcessed: Int
    ): CatchUpSummary < (Async & Abort[EventStoreError]) =
      val options = ReadAllOptions.default
        .withAfterPosition(lastPos)
        .withStreamType(streamType)
        .withBatchSize(Maybe.Present(batchSize))
      store.readAll(options).flatMap { rawBatch =>
        if rawBatch.isEmpty then CatchUpSummary(totalProcessed, lastPos)
        else
          (for
            decodedBatch <- StreamFolding.liftEither(
              StreamFolding.decodeEventBatch(codec, rawBatch)
            )
            _ <- handler.handle(decodedBatch)
            batchLastPos <- batchLastPosition(decodedBatch)
            _ <- checkpoints.save(projectionName, batchLastPos)
          yield (decodedBatch.size, batchLastPos)).flatMap { case (count, batchLastPos) =>
            val nextPos = Maybe.Present(batchLastPos)
            val nextTotal = totalProcessed + count
            if rawBatch.size < pageLimit then CatchUpSummary(nextTotal, nextPos)
            else loop(nextPos, nextTotal)
          }
      }

    checkpoints.load(projectionName).flatMap(loop(_, 0))
end CatchUpRunner

object CatchUpRunner:
  /** Constructs a `CatchUpRunner[E]` reading from `store`, tracking progress under `projectionName`
    * in `checkpoints`, decoding events with `codec` (and optional `upcaster`), and delivering
    * ordered batches of up to `batchSize` events to `handler`.
    */
  def apply[E](
      store: EventStore,
      checkpoints: CheckpointStore,
      projectionName: ProjectionName,
      batchSize: BatchSize,
      handler: ProjectionHandler[E],
      upcaster: Maybe[Upcaster] = Maybe.empty,
      streamType: Maybe[StreamType] = Maybe.empty
  )(using codec: EventCodec[E]): CatchUpRunner[E] =
    val effectiveCodec = upcaster.fold(codec)(codec.withUpcaster)
    new CatchUpRunner(
      store = store,
      checkpoints = checkpoints,
      projectionName = projectionName,
      batchSize = batchSize,
      codec = effectiveCodec,
      handler = handler,
      streamType = streamType
    )
end CatchUpRunner
