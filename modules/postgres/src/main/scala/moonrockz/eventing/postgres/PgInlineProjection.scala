package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.`<`
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StoredEvent

/** Transactional inline projection hook executed inside the exact same PostgreSQL transaction as an
  * event append.
  *
  * Registered via `PgEventStore.withInlineProjection` and invoked sequentially in registration
  * order only when new events are inserted (never on idempotent retries, empty batches, or
  * conflicts). Any `Abort[EventStoreError]`, panic, or interruption rolls back the entire
  * transaction (or `appendInTx` savepoint) atomically.
  */
trait PgInlineProjection:
  /** Unique projection identifier reported by `PgEventStore.inlineProjectionNames`. */
  def name: ProjectionName

  /** Applies newly appended `events` inside the active `PgTx` transaction. */
  def apply(
      tx: PgTx,
      events: Chunk[StoredEvent[Payload]]
  ): Unit < (Async & Abort[EventStoreError])
end PgInlineProjection

object PgInlineProjection:
  /** Constructs an immutable `PgInlineProjection` from a `ProjectionName` and handler function. */
  def apply(projectionName: ProjectionName)(
      fn: (PgTx, Chunk[StoredEvent[Payload]]) => Unit < (Async & Abort[EventStoreError])
  ): PgInlineProjection =
    val projName = projectionName
    val handler = fn
    new PgInlineProjection:
      override val name: ProjectionName = projName
      override def apply(
          tx: PgTx,
          events: Chunk[StoredEvent[Payload]]
      ): Unit < (Async & Abort[EventStoreError]) =
        handler(tx, events)
end PgInlineProjection
