package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe

/** Typed storage failure aborted by `EventStore`, `CheckpointStore`, `SnapshotStore`, and runner
  * implementations.
  */
enum EventStoreError:
  /** The stream version did not match the caller's `ExpectedVersion` precondition. */
  case ConcurrencyConflict(
      streamId: StreamId,
      expected: ExpectedVersion,
      actual: Maybe[StreamVersion]
  )

  /** An `EventId` was duplicated within a batch or reused inconsistently across events. */
  case DuplicateEventId(streamId: StreamId, eventId: EventId)

  /** An event or snapshot codec or upcaster failed while encoding, decoding, or upcasting. */
  case CodecError(error: moonrockz.eventing.CodecError)

  /** A stream identifier or stream operation violated store invariants. */
  case InvalidStream(streamId: StreamId, reason: String)

  /** An underlying storage failure occurred. */
  case StorageError(reason: String)

/** Immutable result returned when `EventStore.append` succeeds. */
final case class AppendResult(
    streamId: StreamId,
    nextExpectedVersion: Maybe[StreamVersion],
    lastGlobalPosition: Maybe[GlobalPosition],
    recordedEvents: Chunk[StoredEvent[Payload]]
)

/** Traversal direction used when reading a single stream via `EventStore.readStream`. */
enum ReadDirection:
  /** Reads events in ascending `StreamVersion` order. */
  case Forward

  /** Reads events in descending `StreamVersion` order. */
  case Backward

/** Immutable options controlling single-stream reads via `EventStore.readStream`.
  *
  * Defaults to `ReadDirection.Forward` with no version bound and no `BatchSize` limit. For
  * `Forward` reads, `fromVersion` is an inclusive lower bound (`streamVersion >= fromVersion`). For
  * `Backward` reads, `fromVersion` is an inclusive upper bound (`streamVersion <= fromVersion`).
  */
final case class ReadStreamOptions(
    fromVersion: Maybe[StreamVersion] = Maybe.empty,
    direction: ReadDirection = ReadDirection.Forward,
    batchSize: Maybe[BatchSize] = Maybe.empty
)

object ReadStreamOptions:
  /** Default `ReadStreamOptions` (`Forward`, unbounded start, unbounded batch size). */
  val default: ReadStreamOptions = ReadStreamOptions()

  extension (options: ReadStreamOptions)
    /** Returns new `ReadStreamOptions` with `fromVersion` replaced. */
    def withFromVersion(version: Maybe[StreamVersion]): ReadStreamOptions =
      options.copy(fromVersion = version)

    /** Returns new `ReadStreamOptions` with `direction` replaced. */
    def withDirection(nextDirection: ReadDirection): ReadStreamOptions =
      options.copy(direction = nextDirection)

    /** Returns new `ReadStreamOptions` with `batchSize` replaced. */
    def withBatchSize(size: Maybe[BatchSize]): ReadStreamOptions =
      options.copy(batchSize = size)
end ReadStreamOptions

/** Immutable options controlling global log reads via `EventStore.readAll`.
  *
  * `afterPosition` is an exclusive lower bound (`globalPosition > afterPosition`). When
  * `streamType` is `Maybe.Present(st)`, only events belonging to streams of that `StreamType` are
  * returned.
  */
final case class ReadAllOptions(
    afterPosition: Maybe[GlobalPosition] = Maybe.empty,
    streamType: Maybe[StreamType] = Maybe.empty,
    batchSize: Maybe[BatchSize] = Maybe.empty
)

object ReadAllOptions:
  /** Default `ReadAllOptions` (from the start of the global log, unfiltered, unbounded). */
  val default: ReadAllOptions = ReadAllOptions()

  extension (options: ReadAllOptions)
    /** Returns new `ReadAllOptions` with `afterPosition` replaced. */
    def withAfterPosition(position: Maybe[GlobalPosition]): ReadAllOptions =
      options.copy(afterPosition = position)

    /** Returns new `ReadAllOptions` with `streamType` replaced. */
    def withStreamType(category: Maybe[StreamType]): ReadAllOptions =
      options.copy(streamType = category)

    /** Returns new `ReadAllOptions` with `batchSize` replaced. */
    def withBatchSize(size: Maybe[BatchSize]): ReadAllOptions =
      options.copy(batchSize = size)
end ReadAllOptions

/** An immutable persisted state snapshot for a stream at an exact `StreamVersion`. */
final case class Snapshot(
    streamId: StreamId,
    streamVersion: StreamVersion,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    payload: Payload,
    recordedAt: Timestamp
)

/** Backend-agnostic Kyo-effectful event store contract. */
trait EventStore:
  /** Atomically appends `events` to `streamId` if `expectedVersion` matches. */
  def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError])

  /** Reads stored events in `streamId` according to `options`. */
  def readStream(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError])

  /** Reads stored events from the global log in strictly ascending `GlobalPosition` order. */
  def readAll(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError])

  /** Returns the latest `StreamVersion` of `streamId`, or `Maybe.empty` if absent. */
  def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError])
end EventStore

/** Backend-agnostic Kyo-effectful checkpoint persistence contract keyed by `ProjectionName`. */
trait CheckpointStore:
  /** Loads the last committed `GlobalPosition` for `projection`, or `Maybe.empty` if absent. */
  def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError])

  /** Persists or overwrites the committed `GlobalPosition` for `projection`. */
  def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError])
end CheckpointStore

/** Backend-agnostic Kyo-effectful snapshot persistence contract keyed by `StreamId`. */
trait SnapshotStore:
  /** Loads the latest `Snapshot` for `streamId`, or `Maybe.empty` if absent. */
  def load(
      streamId: StreamId
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError])

  /** Persists or overwrites the latest `Snapshot` keyed by `snapshot.streamId`. */
  def save(
      snapshot: Snapshot
  ): Unit < (Async & Abort[EventStoreError])
end SnapshotStore
