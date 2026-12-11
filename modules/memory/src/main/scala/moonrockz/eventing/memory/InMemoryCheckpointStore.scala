package moonrockz.eventing.memory

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Maybe
import kyo.Sync
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.ProjectionName

/** Deterministic in-memory `CheckpointStore` backed by Kyo `AtomicRef`, keyed by `ProjectionName`.
  */
final class InMemoryCheckpointStore private (
    private val stateRef: AtomicRef[Map[ProjectionName, GlobalPosition]]
) extends CheckpointStore:

  /** Synchronously loads the committed `GlobalPosition` for `projection`, or `Maybe.empty`. */
  def loadSync(projection: ProjectionName): Maybe[GlobalPosition] < Sync =
    stateRef.get.map(m => Maybe.fromOption(m.get(projection)))

  /** Synchronously saves or overwrites the committed `GlobalPosition` for `projection`. */
  def saveSync(projection: ProjectionName, position: GlobalPosition): Unit < Sync =
    stateRef.updateAndGet(_.updated(projection, position)).unit

  override def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    loadSync(projection)

  override def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    saveSync(projection, position)
end InMemoryCheckpointStore

object InMemoryCheckpointStore:
  /** Initializes an empty `InMemoryCheckpointStore`. */
  def init: InMemoryCheckpointStore < Sync =
    AtomicRef.init(Map.empty[ProjectionName, GlobalPosition]).map(new InMemoryCheckpointStore(_))
end InMemoryCheckpointStore
