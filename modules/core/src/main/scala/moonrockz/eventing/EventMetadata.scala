package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import scala.collection.immutable.SortedMap

/** Immutable tracing identifiers and custom string attributes attached to an event.
  *
  * Custom keys and values are free-form text with no syntax restrictions. Keys are stored in a
  * `SortedMap` ordered by `SourceStringOrdering` (shorter UTF-16 length first, then UTF-16 code
  * units), and caller-owned maps are copied on construction.
  */
final case class EventMetadata private (
    correlationId: Maybe[CorrelationId],
    causationId: Maybe[CausationId],
    custom: SortedMap[String, String]
)

object EventMetadata:
  /** Empty metadata with no tracing identifiers and no custom attributes. */
  val empty: EventMetadata =
    new EventMetadata(
      Maybe.empty,
      Maybe.empty,
      SortedMap.empty[String, String](using SourceStringOrdering)
    )

  /** Constructs an immutable `EventMetadata` from optional tracing identifiers and custom
    * attributes.
    *
    * Copies all entries from `custom` into a `SortedMap` ordered by `SourceStringOrdering`, so
    * later mutation of a caller-owned map cannot alter the returned value.
    */
  def apply(
      correlationId: Maybe[CorrelationId] = Maybe.empty,
      causationId: Maybe[CausationId] = Maybe.empty,
      custom: collection.Map[String, String] = Map.empty
  ): EventMetadata =
    new EventMetadata(
      correlationId,
      causationId,
      SortedMap.from(custom)(using SourceStringOrdering)
    )

  extension (metadata: EventMetadata)
    /** Returns all custom `(key, value)` pairs in deterministic ascending key order (shorter key
      * first, then UTF-16 code units).
      */
    def entries: Chunk[(String, String)] = Chunk.from(metadata.custom)

    /** Returns the custom attribute value for `key`, or `Maybe.empty` when absent. */
    def get(key: String): Maybe[String] = Maybe.fromOption(metadata.custom.get(key))

    /** Reports whether this metadata contains a custom attribute for `key`. */
    def contains(key: String): Boolean = metadata.custom.contains(key)

    /** Returns a new `EventMetadata` with `correlationId` replaced, leaving this value unchanged.
      */
    def withCorrelationId(correlationId: Maybe[CorrelationId]): EventMetadata =
      new EventMetadata(correlationId, metadata.causationId, metadata.custom)

    /** Returns a new `EventMetadata` with `causationId` replaced, leaving this value unchanged. */
    def withCausationId(causationId: Maybe[CausationId]): EventMetadata =
      new EventMetadata(metadata.correlationId, causationId, metadata.custom)

    /** Returns a new `EventMetadata` with custom attribute `key` set to `value`, leaving this value
      * unchanged.
      */
    def withCustom(key: String, value: String): EventMetadata =
      new EventMetadata(
        metadata.correlationId,
        metadata.causationId,
        metadata.custom.updated(key, value)
      )

    /** Returns a new `EventMetadata` with custom attribute `key` removed, leaving this value
      * unchanged.
      */
    def withoutCustom(key: String): EventMetadata =
      new EventMetadata(
        metadata.correlationId,
        metadata.causationId,
        metadata.custom.removed(key)
      )
end EventMetadata
