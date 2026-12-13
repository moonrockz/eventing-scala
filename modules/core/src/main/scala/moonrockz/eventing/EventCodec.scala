package moonrockz.eventing

import kyo.Result

/** Serialized wire form of a domain event produced by `EventCodec.encode`.
  *
  * Holds the explicit wire `eventType`, `schemaVersion`, and `payload` without event identity,
  * metadata, or store coordinates.
  */
final case class EncodedEvent(
    eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    payload: Payload
)

object EncodedEvent:
  extension (encoded: EncodedEvent)
    /** Converts this `EncodedEvent` into a `ProposedEvent` by attaching an `eventId` and optional
      * `metadata` (`EventMetadata.empty` when omitted).
      */
    def toProposedEvent(
        eventId: EventId,
        metadata: EventMetadata = EventMetadata.empty
    ): ProposedEvent =
      ProposedEvent(
        eventId = eventId,
        eventType = encoded.eventType,
        schemaVersion = encoded.schemaVersion,
        payload = encoded.payload,
        metadata = metadata
      )
end EncodedEvent

/** Pure bidirectional type class that encodes domain events `E` into explicit wire `EventType`,
  * `SchemaVersion`, and `Payload` values and decodes them back into `E`, with no use of Scala class
  * names or reflection.
  *
  * Define one `given EventCodec[E]` in the companion object of `E`, and pass a codec with an
  * explicit `using` clause when selecting between multiple codecs matters.
  */
trait EventCodec[E]:
  /** Encodes a domain event `E` into an `EncodedEvent` carrying explicit `EventType`,
    * `SchemaVersion`, and `Payload`.
    */
  def encode(event: E): Result[CodecError, EncodedEvent]

  /** Decodes an explicit `(eventType, payload)` pair into a domain event `E`. */
  def decode(eventType: EventType, payload: Payload): Result[CodecError, E]

object EventCodec:
  /** Summons the `EventCodec[E]` instance in scope. */
  def apply[E](using codec: EventCodec[E]): EventCodec[E] = codec

  /** Constructs an `EventCodec[E]` from pure `encode` and `decode` functions. */
  def instance[E](
      encode: E => Result[CodecError, EncodedEvent],
      decode: (EventType, Payload) => Result[CodecError, E]
  ): EventCodec[E] =
    val encodeFn = encode
    val decodeFn = decode
    new EventCodec[E]:
      def encode(event: E): Result[CodecError, EncodedEvent] = encodeFn(event)
      def decode(eventType: EventType, payload: Payload): Result[CodecError, E] =
        decodeFn(eventType, payload)

  extension [E](codec: EventCodec[E])
    /** Decodes an `EncodedEvent` into a domain event `E`. */
    def decodeEncoded(encoded: EncodedEvent): Result[CodecError, E] =
      codec.decode(encoded.eventType, encoded.payload)

    /** Decodes a `StoredEvent[Payload]` into a `StoredEvent[E]`.
      *
      * The returned `StoredEvent[E]` keeps the stored `eventType`, `schemaVersion`, coordinates,
      * and metadata unchanged; only `data` becomes the decoded domain event.
      */
    def decodeStored(stored: StoredEvent[Payload]): Result[CodecError, StoredEvent[E]] =
      codec.decode(stored.eventType, stored.data).map(decoded => stored.map(_ => decoded))

    /** Returns a new `EventCodec[E]` that runs `upcaster` before decoding while keeping `encode`
      * unchanged.
      *
      * The round-trip property holds for the returned codec only when `upcaster` leaves every
      * current wire form produced by `encode` unchanged.
      */
    def withUpcaster(upcaster: Upcaster): EventCodec[E] =
      EventCodec.instance(
        encode = codec.encode,
        decode = (eventType, payload) =>
          for
            upgraded <- upcaster(eventType, payload)
            decoded <- codec.decode(upgraded._1, upgraded._2)
          yield decoded
      )
end EventCodec
