package moonrockz.eventing.memory

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Sync
import moonrockz.eventing.*

/** Deterministic in-memory `EventStore` backed by an immutable `InMemoryEventStoreState` inside Kyo
  * `AtomicRef`.
  *
  * Direct `*Sync` methods require only Kyo `Sync` (no async fiber scheduler), while the
  * `EventStore` port methods delegate directly to them with identical semantics.
  */
final class InMemoryEventStore private[memory] (
    private val clock: EventClock,
    private[memory] val stateRef: AtomicRef[InMemoryEventStoreState]
) extends EventStore:

  /** Synchronously appends `events` to `streamId` using atomic compare-and-swap transitions.
    *
    * Sequential conflicts, empty batches, idempotent retries, invalid stream types, duplicate
    * `EventId`s, and coordinate overflows abort or return without reading `clock.now`. Across CAS
    * retries within a single invocation, `clock.now` is sampled at most once.
    */
  def appendSync(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Sync & Abort[EventStoreError]) =
    appendSyncWithHook(streamId, expectedVersion, events, streamType, () => ())

  private[memory] def appendSyncWithHook(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType],
      beforeCas: () => Unit < Sync
  ): AppendResult < (Sync & Abort[EventStoreError]) =
    def loop(cachedRecordedAt: Maybe[Timestamp]): AppendResult < (Sync & Abort[EventStoreError]) =
      stateRef.get.flatMap { current =>
        current.validateAndPrepareAppend(streamId, expectedVersion, events, streamType) match
          case Result.Failure(err)                            => Abort.fail(err)
          case Result.Panic(cause)                            => Abort.panic(cause)
          case Result.Success(AppendPlan.AlreadyDone(result)) => result
          case Result.Success(commit: AppendPlan.Commit)      =>
            val tsEffect: Timestamp < Sync = cachedRecordedAt match
              case Maybe.Present(ts) => ts
              case Maybe.Absent      => clock.now
            tsEffect.flatMap { recordedAt =>
              val (nextState, result) =
                current.commitAppend(streamId, commit, events, recordedAt)
              beforeCas().flatMap { _ =>
                stateRef.compareAndSet(current, nextState).flatMap { swapped =>
                  if swapped then result
                  else loop(Maybe.Present(recordedAt))
                }
              }
            }
      }

    loop(Maybe.empty)

  /** Synchronously reads events from `streamId` according to `options` with isolated `Payload`s. */
  def readStreamSync(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < Sync =
    stateRef.get.map(_.readStream(streamId, options))

  /** Synchronously reads events from the global log in strictly increasing `GlobalPosition` order
    * with isolated `Payload`s.
    */
  def readAllSync(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < Sync =
    stateRef.get.map(_.readAll(options))

  /** Synchronously returns the latest `StreamVersion` of `streamId`, or `Maybe.empty` if absent. */
  def streamVersionSync(streamId: StreamId): Maybe[StreamVersion] < Sync =
    stateRef.get.map(_.streamVersion(streamId))

  override def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType]
  ): AppendResult < (Async & Abort[EventStoreError]) =
    appendSync(streamId, expectedVersion, events, streamType)

  override def readStream(
      streamId: StreamId,
      options: ReadStreamOptions
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    readStreamSync(streamId, options)

  override def readAll(
      options: ReadAllOptions
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    readAllSync(options)

  override def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    streamVersionSync(streamId)
end InMemoryEventStore

object InMemoryEventStore:
  /** Initializes an empty `InMemoryEventStore` stamped with timestamps from `clock`. */
  def init(clock: EventClock): InMemoryEventStore < Sync =
    AtomicRef.init(InMemoryEventStoreState.empty).map(new InMemoryEventStore(clock, _))
end InMemoryEventStore
