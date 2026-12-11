package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Structure

/** Identifies the wire format family of a `Payload` without carrying its contents. */
enum PayloadKind:
  /** A structured JSON payload (`Payload.Json`). */
  case Json

  /** A typed binary payload (`Payload.Binary`). */
  case Binary

/** Serialized event payload carrying either a structured `kyo.Structure.Value` or immutable binary
  * bytes with a validated `ContentType`.
  */
enum Payload:
  /** A structured JSON payload represented as a `kyo.Structure.Value`. */
  case Json(value: Structure.Value)

  /** An immutable binary payload paired with its validated `ContentType`. */
  case Binary(bytes: Chunk[Byte], contentType: ContentType)

object Payload:
  extension (payload: Payload)
    /** Returns the `PayloadKind` of this payload. */
    def kind: PayloadKind = payload match
      case Payload.Json(_)      => PayloadKind.Json
      case Payload.Binary(_, _) => PayloadKind.Binary
end Payload

/** An unrecorded event proposed for append to an event store.
  *
  * Carries only caller-authored fields (`eventId`, `eventType`, `schemaVersion`, `payload`, and
  * `metadata`) and omits store-assigned coordinates (`streamId`, `streamType`, `streamVersion`,
  * `globalPosition`, and `recordedAt`).
  */
final case class ProposedEvent(
    eventId: EventId,
    eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    payload: Payload,
    metadata: EventMetadata = EventMetadata.empty
)

/** A persisted event envelope carrying store-assigned coordinates and event data `E`.
  *
  * `StoredEvent` holds `data` as given, so it is immutable only when `E` is immutable. Callers and
  * store adapters must supply an immutable `Payload` or immutable domain event type for `E`.
  */
final case class StoredEvent[+E](
    eventId: EventId,
    streamId: StreamId,
    streamType: Maybe[StreamType] = Maybe.empty,
    streamVersion: StreamVersion,
    globalPosition: GlobalPosition,
    eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    recordedAt: Timestamp,
    metadata: EventMetadata = EventMetadata.empty,
    data: E
)

object StoredEvent:
  extension [E](event: StoredEvent[E])
    /** Returns a new `StoredEvent[B]` with the same persistence coordinates and transformed `data`.
      */
    def map[B](f: E => B): StoredEvent[B] =
      event.copy(data = f(event.data))
end StoredEvent
