# Design

## Context

See [proposal.md](proposal.md) for the reason. The source file is `pkgs/eventing/codec.mbt`. In the
source, `EventCodec[E]` is a struct of two closures that `raise CodecError`, and `Upcaster` is a
struct of one closure.

Constraints from `CODING_STANDARDS.md`:

- When a capability depends on a type, such as the codec of an event type, it is a type class
  (`trait`, `given` instances, `using`), and no instance is found at run time by class or reflection
  (section 1, Functional Scala).
- Errors are values (`Either`), with a closed error type (sections 1 and 3).
- Behavior is a value; each combinator has laws (section 1).

All types are in the package `moonrockz.eventing`. The change uses the types of
`port-event-primitives`.

## Goals / Non-Goals

**Goals:**

- The same codec and upcaster behavior and error cases as the source.
- A codec that a caller gets with `using`, so a store can ask for `EventCodec[E]` for its event
  type.
- Laws for the round trip, the typed errors and the upcaster composition.

**Non-Goals:**

- Automatic derivation of a codec from a Scala type (`derives`). A later change can add it.
- JSON text parsing and printing (wave C).

## Decisions

The worked example is the bank account codec of the source acceptance suite. The event
`MoneyDeposited(500)` encodes as the `EventType` `"account.deposited.v2"` and a JSON payload with
an amount and a currency. The store has an old event with the `EventType` `"account.deposited.v1"`
and a payload with only an amount. An upcaster changes `v1` into `v2` with the currency `"USD"`.

### CODEC-1. `EventCodec[E]` is a type class

```scala
trait EventCodec[E]:
  def encode(event: E): Either[CodecError, EncodedEvent]
  def decode(eventType: EventType, payload: Payload): Either[CodecError, E]

object EventCodec:
  def apply[E](using codec: EventCodec[E]): EventCodec[E] = codec

  def instance[E](
      encode: E => Either[CodecError, EncodedEvent],
      decode: (EventType, Payload) => Either[CodecError, E]): EventCodec[E] = ...

  extension [E](codec: EventCodec[E])
    def decodeEncoded(encoded: EncodedEvent): Either[CodecError, E]
    def decodeStored(stored: StoredEvent[Payload]): Either[CodecError, StoredEvent[E]]
    def withUpcaster(upcaster: Upcaster): EventCodec[E]
```

A user writes `given EventCodec[BankEvent] = EventCodec.instance(encode, decode)`, and a store
asks for `(using EventCodec[E])`. The `EventType` of each case is an explicit value in the codec,
so a rename of a Scala type does not change the wire name.

`encode` gives an `Either`, as in the source (`EncodeFailed`): an encoder can fail, for example
when a domain value has no wire form.

Alternative: a `final case class EventCodec[E](encode, decode)` value that a caller passes by
hand, as in the source. The type class form lets a store get the codec of its event type with
`using`, and section 1 asks for a type class here. A user can still pass a codec by hand.

### CODEC-2. `EncodedEvent` and `CodecError`

```scala
final case class EncodedEvent(
    eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    payload: Payload):
  def toProposedEvent(eventId: EventId,
                      metadata: EventMetadata = EventMetadata.empty): ProposedEvent

enum CodecError:
  case UnknownEventType(eventType: EventType)
  case PayloadMismatch(eventType: EventType, expected: PayloadKind, actual: PayloadKind)
  case MalformedPayload(eventType: EventType, reason: String)
  case EncodeFailed(reason: String)
  case UpcastFailed(eventType: EventType, reason: String)
```

The `reason` text is free text for a person, with no structural rules, so it stays a `String`
(section 3). No caller matches on it.

### CODEC-3. `Upcaster` is a value with monoid composition

```scala
type Upcast = (EventType, Payload) => Either[CodecError, (EventType, Payload)]

final case class Upcaster(run: Upcast)

object Upcaster:
  val identity: Upcaster = Upcaster((t, p) => Right((t, p)))
  def forEventType(target: EventType,
                   transform: Payload => Either[CodecError, (EventType, Payload)]): Upcaster
  def pipeline(steps: Chunk[Upcaster]): Upcaster = steps.foldLeft(identity)(_ andThen _)

  extension (self: Upcaster)
    def apply(eventType: EventType, payload: Payload): Either[CodecError, (EventType, Payload)]
    def andThen(next: Upcaster): Upcaster  // a `for` over `Either`
```

`andThen` runs the first upcaster and then the second one on its result, with a `for` over
`Either`, so the first error stops the pipeline (the source `raise` does the same). `identity` and
`andThen` make a monoid, and `pipeline` of an empty `Chunk` is `identity`.

In the example, `forEventType(depositedV1, payload => ...)` gives `("account.deposited.v2",
payload with currency "USD")` for a `v1` event and returns each other event unchanged.

### CODEC-4. Read-time upcasting

`codec.withUpcaster(u)` gives a codec whose `decode` first applies `u` and then the original
`decode`, and whose `encode` is the original `encode`. `decodeStored(stored)` decodes the
`eventType` and the `data` of a `StoredEvent[Payload]` and returns `stored.map(_ => decoded)`.

So, as in the source, the returned `StoredEvent[E]` keeps the stored `EventType` and
`SchemaVersion` (`"account.deposited.v1"` in the example), and only its data is the current domain
event. The input `StoredEvent[Payload]` is an immutable value, so the decode cannot change it. The
store part of the source scenario (a raw read of the in-memory store after a decoded load) runs in
wave B.

## Differences from the source

| Source | Scala | Reason | Label |
| --- | --- | --- | --- |
| `EventCodec[E]` struct of closures | Type class `trait EventCodec[E]` with `instance` and `given` | Section 1 asks for a type class for a capability of a type (CODEC-1) | Call |
| `raise CodecError` | `Either[CodecError, A]` | Errors are values (section 1) | Call |
| `(EventType, Payload) -> (EventType, Payload) raise CodecError` | `Upcast` type alias over `Either` | Named function shape (section 3) | Call |
| `Upcaster::pipeline(ReadOnlyArray[Upcaster])` | `Upcaster.pipeline(Chunk[Upcaster])` | `Chunk` is the immutable sequence of the standards | Call |
| "without relying on MoonBit internal type names" | "with no use of Scala class names or reflection" | The same rule for Scala | Call |
| Acceptance scenario "Historical v1 event decodes as current domain event without mutating the store" | Wave A: decode of a `StoredEvent[Payload]` value; wave B: the in-memory store part | Wave A has no store (CODEC-4) | Call |
| Gherkin acceptance through `moonspec` | `kyo-test` acceptance suite with one leaf for each scenario | `kyo-test` is the only test framework (section 6) | Call |

## Laws and tests

| Source law (`tests/core-laws/codec_upcaster_laws_test.mbt`) | Scala (`CodecUpcasterLaws`) |
| --- | --- |
| JSON `EventCodec` round-trips domain events with explicit wire `EventType` names | Same law |
| Binary `EventCodec` round-trips arbitrary byte frames | Same law, with generated `Chunk[Byte]` |
| Unknown `EventType` and `PayloadKind` mismatch always give a typed `CodecError` | Same law |
| `Upcaster.identity` and an empty pipeline are left and right identities | Same law |
| Upcaster `pipeline` and `andThen` composition are associative | Same law |
| `withUpcaster` keeps `encode` and respects pipeline composition on decode | Same law |

The 9 scenarios of the source feature `event_codec_upcasting.feature` become leaves of
`EventCodecUpcastingAcceptance`, with the bank account codec of the source as a test fixture. The
unit tests of `codec_test.mbt` become a suite beside the code.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| A user has two `given` codecs for one event type in scope | The compiler reports an ambiguous `given`; the Scaladoc of `EventCodec` says to define one `given` in the companion of the event type |
| The `StoredEvent[E]` from `decodeStored` keeps the old `EventType`, which can surprise a reader | The Scaladoc states it, and a law checks it; it is the source behavior |
| A store needs a codec with an upcaster as its `given` | `withUpcaster` gives a value that the caller can make the `given`, or pass with `using` |

## Open Questions

None.
