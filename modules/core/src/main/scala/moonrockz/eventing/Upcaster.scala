package moonrockz.eventing

import kyo.Chunk
import scala.annotation.tailrec

/** Typed failure returned during `EventCodec` encoding, decoding, or `Upcaster` schema evolution.
  *
  * `reason` fields hold free-form text for a person, with no structural syntax rules.
  */
enum CodecError:
  /** Decoding received an `EventType` that the codec does not know. */
  case UnknownEventType(eventType: EventType)

  /** Decoding or upcasting received a `Payload` case that does not match the expected format. */
  case PayloadMismatch(eventType: EventType, expected: PayloadKind, actual: PayloadKind)

  /** Decoding received a `Payload` with missing fields, an unexpected `ContentType`, or invalid
    * domain data.
    */
  case MalformedPayload(eventType: EventType, reason: String)

  /** Encoding a domain event into wire form failed. */
  case EncodeFailed(reason: String)

  /** An `Upcaster` step failed while transforming an event. */
  case UpcastFailed(eventType: EventType, reason: String)

/** Pure transformation step that upgrades an `(EventType, Payload)` pair or returns a `CodecError`.
  */
type Upcast = (EventType, Payload) => Either[CodecError, (EventType, Payload)]

/** Pure read-time event transformation that upgrades older `(EventType, Payload)` values to newer
  * schemas without changing stored events.
  *
  * Construct an `Upcaster` through `Upcaster.identity`, `Upcaster.apply`, `Upcaster.forEventType`,
  * `Upcaster.pipeline`, and `andThen`.
  */
final case class Upcaster private (steps: Chunk[Upcast])

object Upcaster:
  /** Returns an `Upcaster` that passes every `(EventType, Payload)` through unchanged. */
  val identity: Upcaster = new Upcaster(Chunk.empty)

  /** Constructs a single-step `Upcaster` from a pure `Upcast` function. */
  def apply(step: Upcast): Upcaster = new Upcaster(Chunk(step))

  /** Constructs an `Upcaster` that transforms events matching `target` and passes all other
    * `EventType` values through unchanged.
    */
  def forEventType(
      target: EventType,
      transform: Payload => Either[CodecError, (EventType, Payload)]
  ): Upcaster =
    Upcaster { (eventType, payload) =>
      if eventType == target then transform(payload)
      else Right((eventType, payload))
    }

  /** Composes an ordered `Chunk` of `Upcaster` values from left to right into one `Upcaster`.
    *
    * An empty `Chunk` acts as `Upcaster.identity`. Execution stops at the first `Left(CodecError)`.
    */
  def pipeline(upcasters: Chunk[Upcaster]): Upcaster =
    new Upcaster(upcasters.flatMap(_.steps))

  extension (self: Upcaster)
    /** Applies each step of this `Upcaster` in order using fixed stack depth.
      *
      * Stops at the first `Left(CodecError)` and does not run later steps.
      */
    def apply(
        eventType: EventType,
        payload: Payload
    ): Either[CodecError, (EventType, Payload)] =
      val total = self.steps.length

      @tailrec
      def loop(
          index: Int,
          currentType: EventType,
          currentPayload: Payload
      ): Either[CodecError, (EventType, Payload)] =
        if index >= total then Right((currentType, currentPayload))
        else
          self.steps(index)(currentType, currentPayload) match
            case left @ Left(_)                 => left
            case Right((nextType, nextPayload)) =>
              loop(index + 1, nextType, nextPayload)

      loop(0, eventType, payload)

    /** Composes two `Upcaster` values so `self` runs first and `next` runs on its output. */
    def andThen(next: Upcaster): Upcaster =
      new Upcaster(self.steps.concat(next.steps))
end Upcaster
