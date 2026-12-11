package moonrockz.eventing.memory

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Maybe
import kyo.Sync
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Snapshot
import moonrockz.eventing.SnapshotStore
import moonrockz.eventing.StreamId

/** Deterministic in-memory `SnapshotStore` backed by Kyo `AtomicRef`, keyed by `StreamId` with
  * `Structure.Value.Bytes` payload isolation on both save and load boundaries.
  */
final class InMemorySnapshotStore private (
    private val stateRef: AtomicRef[Map[StreamId, Snapshot]]
) extends SnapshotStore:

  /** Synchronously loads an isolated copy of the latest `Snapshot` for `streamId`, or
    * `Maybe.empty`.
    */
  def loadSync(streamId: StreamId): Maybe[Snapshot] < Sync =
    stateRef.get.map(m => Maybe.fromOption(m.get(streamId).map(PayloadIsolation.isolateSnapshot)))

  /** Synchronously persists or overwrites an isolated copy of `snapshot` keyed by
    * `snapshot.streamId`.
    */
  def saveSync(snapshot: Snapshot): Unit < Sync =
    val isolated = PayloadIsolation.isolateSnapshot(snapshot)
    stateRef.updateAndGet(_.updated(isolated.streamId, isolated)).unit

  override def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    loadSync(streamId)

  override def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    saveSync(snapshot)
end InMemorySnapshotStore

object InMemorySnapshotStore:
  /** Initializes an empty `InMemorySnapshotStore`. */
  def init: InMemorySnapshotStore < Sync =
    AtomicRef.init(Map.empty[StreamId, Snapshot]).map(new InMemorySnapshotStore(_))
end InMemorySnapshotStore
