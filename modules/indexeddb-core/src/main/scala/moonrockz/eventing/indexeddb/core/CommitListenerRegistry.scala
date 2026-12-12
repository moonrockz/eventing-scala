package moonrockz.eventing.indexeddb.core

import kyo.Abort
import kyo.AtomicRef
import kyo.Chunk
import kyo.Sync
import kyo.`<`
import scala.annotation.tailrec

/** Handle representing an active post-commit or `BroadcastChannel` subscription.
  *
  * Calling `unsubscribe` is idempotent and may be invoked reentrantly from inside a notification
  * callback (`CommitNotification => Unit < Sync`).
  */
final class IdbSubscription private[core] (
    private val unsubscribeFn: () => Unit < Sync
):
  /** Removes this subscription idempotently so it receives no further commit notifications. */
  def unsubscribe: Unit < Sync = unsubscribeFn()
end IdbSubscription

/** Immutable `AtomicRef`-backed registry of post-commit `CommitNotification` listeners.
  *
  * Snapshots active listener IDs in registration order at dispatch start, rechecks active
  * membership before invoking each listener (so reentrant `unsubscribe` immediately skips later
  * listeners in the same dispatch), and isolates nonfatal callback failures per listener so one
  * failing callback never skips subsequent listeners, blocks broadcast delivery, or fails a
  * committed append.
  */
private[indexeddb] final class CommitListenerRegistry private (
    private val stateRef: AtomicRef[CommitListenerRegistry.State],
    private val externalClosedCheck: Boolean < Sync
):
  /** Registers `listener` and returns an idempotent `IdbSubscription`, or a no-op subscription if
    * this registry or its backing store is already closed.
    */
  def subscribe(listener: CommitNotification => Unit < Sync): IdbSubscription < Sync =
    externalClosedCheck.flatMap { extClosed =>
      if extClosed then close.andThen(Sync.defer(new IdbSubscription(() => Sync.defer(()))))
      else
        stateRef
          .updateAndGet { st =>
            if st.closed then st
            else
              val nextId = st.nextId
              CommitListenerRegistry.State(
                nextId = nextId + 1L,
                entries = st.entries.append(CommitListenerRegistry.Entry(nextId, listener)),
                closed = false
              )
          }
          .map { after =>
            if after.closed then new IdbSubscription(() => Sync.defer(()))
            else
              val assignedId = after.nextId - 1L
              new IdbSubscription(() => remove(assignedId))
          }
    }

  /** Delivers `notification` in registration order to all currently active listeners, rechecking
    * open state and active membership before each call and isolating nonfatal failures per
    * listener.
    */
  def dispatch(notification: CommitNotification): Unit < Sync =
    externalClosedCheck.flatMap { extClosed =>
      if extClosed then close
      else
        stateRef.get.flatMap { snap =>
          if snap.closed then ()
          else
            val ids = snap.entries.map(_.id)
            def loop(idx: Int): Unit < Sync =
              if idx >= ids.length then ()
              else
                externalClosedCheck.flatMap { nowExtClosed =>
                  if nowExtClosed then close
                  else
                    val targetId = ids(idx)
                    stateRef.get.flatMap { current =>
                      if current.closed then ()
                      else
                        findEntry(current.entries, targetId) match
                          case None =>
                            loop(idx + 1)
                          case Some(entry) =>
                            Abort
                              .run(entry.listener(notification))
                              .unit
                              .andThen(loop(idx + 1))
                    }
                }
            loop(0)
        }
    }

  /** Marks this registry closed and releases all registered listener closures idempotently. */
  def close: Unit < Sync =
    stateRef.updateAndGet(st => st.copy(entries = Chunk.empty, closed = true)).unit

  private def remove(id: Long): Unit < Sync =
    stateRef
      .updateAndGet(st => st.copy(entries = st.entries.filter(_.id != id)))
      .unit

  @tailrec
  private def findEntry(
      entries: Chunk[CommitListenerRegistry.Entry],
      id: Long,
      idx: Int = 0
  ): Option[CommitListenerRegistry.Entry] =
    if idx >= entries.length then None
    else if entries(idx).id == id then Some(entries(idx))
    else findEntry(entries, id, idx + 1)
end CommitListenerRegistry

private[indexeddb] object CommitListenerRegistry:
  final case class Entry(id: Long, listener: CommitNotification => Unit < Sync)
  final case class State(nextId: Long, entries: Chunk[Entry], closed: Boolean)

  /** Initializes an empty open `CommitListenerRegistry` with an optional external close probe. */
  def init(externalClosedCheck: Boolean < Sync = Sync.defer(false)): CommitListenerRegistry < Sync =
    AtomicRef
      .init(State(1L, Chunk.empty, closed = false))
      .map(new CommitListenerRegistry(_, externalClosedCheck))
end CommitListenerRegistry
