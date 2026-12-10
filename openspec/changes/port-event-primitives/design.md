# Design

## Context

See [proposal.md](proposal.md) for the reason. The source package `pkgs/eventing` (files
`identifiers.mbt`, `versions.mbt`, `time.mbt`, `events.mbt`, `metadata.mbt`) defines these types as
MoonBit structs with private fields, custom constructors that `raise` a `suberror`, and `enum`
types. Its public interface is `pkgs/eventing/pkg.generated.mbti`.

Constraints:

- `eventing-core` is pure and can use only `kyo-data` at run time (`CODING_STANDARDS.md` section 1).
- The types are algebraic data types: simple types (`opaque type`), sum types (`enum`) and product
  types (`final case class`) (section 3).
- Functions are total and give errors as values (`Either`), with no `throw` (section 1, Functional
  Scala).
- The same code runs on the JVM, Scala.js and Scala Native (`CrossType.Pure`).

All types are in the package `moonrockz.eventing`, as in the flat source package.

## Goals / Non-Goals

**Goals:**

- One Scala type for each source type of the capability, with the same rules and error cases.
- Errors that name the kind, the input and the rule, as ADTs.
- The same results on the three targets, including the whitespace and length rules.

**Non-Goals:**

- JSON text parsing and printing (wave C).
- The `Clock` and `IdGenerator` services (wave B, in the shell).
- Conversion to `kyo.Instant` or to a JSON library type (the shell adds it when it needs it).

## Decisions

A worked example goes through the decisions: a caller parses the text `"account-42"` into a
`StreamId`, makes a `ProposedEvent` with a JSON payload, and a store (wave B) gives back a
`StoredEvent[Payload]`.

### PRIM-1. Simple types are opaque types with a `parse` function

```scala
opaque type StreamId = String

object StreamId:
  def parse(text: String): Either[IdentifierError, StreamId] =
    IdentifierText.check(IdentifierKind.StreamId, text)
  extension (id: StreamId) def value: String = id
  given Ordering[StreamId] = SourceStringOrdering
```

`SourceStringOrdering` is the order of the MoonBit `String` compare: the shorter text (in UTF-16
code units) comes first, and texts of equal length compare by UTF-16 code units. So `"z"` comes
before `"aa"`. `Ordering.String` puts `"aa"` first, so the code does not use it.

`StreamId.parse("account-42")` gives `Right(id)`, and `id.value == "account-42"`. The eight
identifiers share one private, total rule function `IdentifierText.check`. It checks the rules in
the source order (empty, surrounding whitespace, control character, length). `ContentType.parse`
then checks the format (one `/`, a non-empty type and subtype, no whitespace).

- Whitespace is the set of MoonBit `Char::is_whitespace` (U+0009 to U+000D, U+0020, U+0085, U+00A0,
  U+1680, U+2000 to U+200A, U+2028, U+2029, U+202F, U+205F, U+3000), written as one constant set.
  `Character.isWhitespace` is not the same set (it excludes U+00A0 and includes U+001C to U+001F), so
  the code does not use it.
- Length is `String.length` (UTF-16 code units), the same unit as the source. The limit is 256.
- The rule function iterates code points with a fold, so a surrogate pair is one character, as in
  the source.

Alternative: a `final case class StreamId private (value: String)`. An opaque type has no runtime
cost and no `copy`, so it is the simpler form for one wrapped value.

### PRIM-2. Parse errors are product types with a sum of rules

```scala
enum IdentifierKind:
  case StreamId, StreamType, EventId, EventType, CorrelationId, CausationId, ProjectionName,
    ContentType

enum IdentifierRule:
  case Empty
  case SurroundingWhitespace
  case ControlCharacter
  case TooLong(maxLength: Int, actualLength: Int)
  case InvalidContentTypeFormat

final case class IdentifierError private[eventing] (
    kind: IdentifierKind, input: String, rule: IdentifierRule)

enum NumericKind:
  case StreamVersion, GlobalPosition, SchemaVersion, SnapshotVersion, BatchSize

final case class NonPositiveError private[eventing] (kind: NumericKind, value: Long)
final case class OverflowError private[eventing] (kind: NumericKind)

enum TimestampError:
  case Negative(epochMillis: Long)
  case Overflow(baseMillis: Long, deltaMillis: Long)
```

The source has one `suberror` type for each identifier (`StreamIdError`, `EventIdError`, ...) with
the same four cases. One `IdentifierError` with a `kind` gives the same information with less code,
and a caller can still match on `kind` and `rule`. The constructors are private to the package, so
only a parser makes an error, and `InvalidContentTypeFormat` occurs only with the kind
`ContentType`.

Alternative: one error `enum` for each identifier, as in the source. It gives eight copies of the
same four cases, and the signature tells nothing more.

### PRIM-3. Numeric primitives and `Timestamp`


`StreamVersion`, `GlobalPosition` and `SnapshotVersion` are opaque types over `Long` (the source
`Int64`). `SchemaVersion` and `BatchSize` are opaque types over `Int` (the source `Int32`). Each
has `parse(raw): Either[NonPositiveError, T]`, a total `first`, `next: Either[OverflowError, T]`,
a value accessor (`toLong` or `toInt`), and a `given Ordering`.

`Timestamp` is an opaque type over `Long` epoch milliseconds, 0 or more, with
`parse(epochMillis): Either[TimestampError, Timestamp]`, a total `zero`, the accessor
`epochMillis`, a `given Ordering`, and `addMillis(delta): Either[TimestampError, Timestamp]`. The source uses epoch milliseconds, and
`kyo.Instant` uses a different precision, so a conversion goes in the shell.

### PRIM-4. `ExpectedVersion` is a sum type with a total `matches`

```scala
enum ExpectedVersion:
  case Any, NoStream, StreamExists
  case Exact(version: StreamVersion)

  def matches(current: Maybe[StreamVersion]): Boolean = this match
    case Any            => true
    case NoStream       => current.isEmpty
    case StreamExists   => current.isDefined
    case Exact(version) => current.contains(version)
```

An absent stream is `Maybe.empty`, as in the source `StreamVersion?`.

### PRIM-5. `Payload` and the recursive `JsonValue`

```scala
opaque type JsonNumber = String  // valid JSON number text (RFC 8259 grammar)

final case class JsonNumberError private[eventing] (input: String)  // not JSON number text

object JsonNumber:
  def parse(text: String): Either[JsonNumberError, JsonNumber]
  def fromLong(value: Long): JsonNumber
  def fromDouble(value: Double): Maybe[JsonNumber]  // empty for NaN and the infinities
  extension (number: JsonNumber)
    def text: String
    def toDouble: Double
    def toLong: Maybe[Long]

enum JsonValue:
  case Null
  case Bool(value: Boolean)
  case Number(value: JsonNumber)
  case Str(value: String)
  case Arr(items: Chunk[JsonValue])
  case Obj(fields: ListMap[String, JsonValue])

enum PayloadKind:
  case Json, Binary

enum Payload:
  case Json(value: JsonValue)
  case Binary(bytes: Chunk[Byte], contentType: ContentType)

  def kind: PayloadKind = this match
    case Json(_)      => PayloadKind.Json
    case Binary(_, _) => PayloadKind.Binary
```

The source uses `@json.Json` of the MoonBit core library. The Scala core cannot use a JSON library
(section 1), so it has its own recursive ADT. `kyo-schema-json` has `kyo.Json`, but it brings
`kyo-schema` and `kyo-system`, which are more than `kyo-data`.

- `Number` holds a `JsonNumber`: the JSON number text, checked against the JSON number grammar.
  It keeps each value exactly, has no range limit, and is the same on the three targets. The
  source keeps a `Double` and an optional text form (`Number(Double, repr~)`), and its equality
  compares the `Double`, so `9007199254740992` and `9007199254740993` are equal in the source.
  Here two numbers are equal only when their texts are equal. A `BigDecimal` was the alternative,
  but it cannot hold every exponent of a JSON number (`1e9999999999999999999999999` fails on the
  JVM, and `1e2147483648` fails on Scala.js and Scala Native), and its equality depends on scale.
- `Obj` holds a `ListMap`: one value for each key, insertion order kept for a printer in wave C,
  and equality that does not depend on order.
- `Binary` holds a `Chunk[Byte]`. A `Chunk` cannot change and has value equality. An
  `Array[Byte]` or `IArray[Byte]` has reference equality, so two equal payloads would not be equal.

The source `Payload::clone` makes a deep copy of the JSON arrays and objects, because a MoonBit
`Json` array or object can change; it keeps the same `Bytes`. The Scala `JsonValue` cannot change,
so there is no `clone`.

In the example, the caller makes `Payload.Json(JsonValue.Obj(ListMap("owner" -> JsonValue.Str("Ada"))))`.

### PRIM-6. `EventMetadata` is a record with a private constructor

```scala
final case class EventMetadata private (
    correlationId: Maybe[CorrelationId],
    causationId: Maybe[CausationId],
    custom: SortedMap[String, String])

object EventMetadata:
  val empty: EventMetadata = ...
  def apply(correlationId: Maybe[CorrelationId] = Maybe.empty,
            causationId: Maybe[CausationId] = Maybe.empty,
            custom: collection.Map[String, String] = Map.empty): EventMetadata = ...
```

The constructor copies the caller's map into an immutable `SortedMap` with `SourceStringOrdering`
(PRIM-1), so a later change to a
caller's mutable map has no effect, and `entries: Chunk[(String, String)]` is in key order (the
source uses a `SortedMap` too). `withCorrelationId`, `withCausationId`, `withCustom`,
`withoutCustom`, `get` and `contains` are total and give new values.

### PRIM-7. `ProposedEvent` and `StoredEvent[E]` are typestate records

```scala
final case class ProposedEvent(
    eventId: EventId, eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first,
    payload: Payload, metadata: EventMetadata = EventMetadata.empty)

final case class StoredEvent[+E](
    eventId: EventId, streamId: StreamId, streamType: Maybe[StreamType] = Maybe.empty,
    streamVersion: StreamVersion, globalPosition: GlobalPosition, eventType: EventType,
    schemaVersion: SchemaVersion = SchemaVersion.first, recordedAt: Timestamp,
    metadata: EventMetadata = EventMetadata.empty, data: E):
  def map[B](f: E => B): StoredEvent[B] = copy(data = f(data))
```

Each field is a parsed domain value, so there is no rule across fields and the constructors are
public. A `ProposedEvent` has no store coordinates, so a caller cannot make a recorded event by
mistake. The source `map_data` is `map`, so a `for` or a `map` over events reads well.

The defaults are those of the source constructor. `StoredEvent` holds `data` as given, so it is
immutable only when `E` is immutable. Scala cannot check that for a type parameter, so the Scaladoc
states it, the store adapters use `Payload` or immutable domain events, and the code review rejects
an `E` with a mutable part (for example `Array`).

`StoredEvent` is covariant in `E` because it only gives `data` out. This is the one variance
annotation of the change (`CODING_STANDARDS.md` section 5 allows it when the API needs it: a
`StoredEvent[AccountOpened]` is a `StoredEvent[AccountEvent]`).

### PRIM-8. No ambient time or identifiers in the core

The source has `Clock` (a `() -> Timestamp` closure) and `IdGenerator` (a `() -> EventId` closure)
in the core package. In Scala, a call of such a closure that reads the system clock is a hidden
side effect, which section 1 does not permit in the core. So:

- The core takes `Timestamp` and `EventId` values: a caller gives `eventId` to `ProposedEvent`, and
  a store gives `recordedAt` to `StoredEvent`.
- Wave B ports `Clock` and `IdGenerator` to the shell as Kyo services (`Clock` of Kyo for the time,
  and an `IdGenerator` with `next: EventId < Sync`). The testing kits of wave B port the fixed and
  sequential forms (`FakeClock`, `SequentialIdGenerator`), with the source law "injected Clock and
  IdGenerator produce deterministic identical sequences".

Alternative: port `Clock` and `IdGenerator` as closures in the core. It keeps the source shape, but
it hides a side effect in a pure module.

## Differences from the source

| Source | Scala | Reason | Label |
| --- | --- | --- | --- |
| `fn T::T(raw) -> T raise TError` | `T.parse(raw): Either[Error, T]` | Errors are values; no exceptions (section 1) | Call |
| One `suberror` for each identifier | One `IdentifierError(kind, input, rule)` | Same information, less code (PRIM-2) | Call |
| `OverflowError::MaxValueExceeded(type_name: String)` | `OverflowError(kind: NumericKind)` | A closed kind in place of a type name string | Call |
| `NonPositive(value)` in five error types | `NonPositiveError(kind, value: Long)` | Same information, one type | Call |
| `@json.Json` | `JsonValue` recursive ADT in the core | The core can use only `kyo-data` (PRIM-5) | Call |
| `Json::Number(Double, repr~)`, equality by `Double` | `JsonNumber` text, equality by text | Exact on the three targets, no range limit (PRIM-5) | Call |
| MoonBit `String` compare in `Compare` of identifiers and metadata keys | `SourceStringOrdering` (length, then UTF-16 code units) | Same order as the source; `Ordering.String` differs (PRIM-1) | Call |
| `Bytes` | `Chunk[Byte]` | Immutable, value equality | Call |
| `Payload::clone` | None | Scala payload values cannot change | Call |
| `T?` (MoonBit option) | `Maybe[T]` of `kyo-data` | `Maybe` is the optional type of the standards | Call |
| `ReadOnlyArray[T]` | `Chunk[T]` | Immutable sequence of the standards | Call |
| `Map[String, String]` in and out of `EventMetadata` | `collection.Map` in, `SortedMap` and `Chunk` out | Immutable values; a caller's map is copied | Call |
| `StoredEvent::map_data` | `StoredEvent.map` | Scala name of a functor map | Call |
| `Clock`, `IdGenerator` in the core | Wave B shell services; the core takes values | No hidden side effect in the core (PRIM-8) | Call |
| Law "injected Clock and IdGenerator produce deterministic identical sequences" | Wave B (`testing-kits`) | It tests the wave B services | Call |
| Four MoonBit targets (wasm, wasm-gc, js, native) | Three Scala targets (JVM, Scala.js, Scala Native) | Owner decision of 2026-12-10 (`PORTING.md`) | Owner |
| `#derive(Show)` text forms | `value` accessors; no `Show` type class | Scala has no `Show` in the standard library; `toString` is not an API | Call |

## Laws and tests

| Source test (`tests/core-laws/primitives_laws_test.mbt`) | Scala (`PrimitivesLaws`, `PropertyTest`) |
| --- | --- |
| All identifier parsers round-trip canonical text and preserve ordering | Same law, generated valid text for each kind |
| ContentType round-trips valid `type/subtype` and rejects surrounding whitespace | Same law |
| Identifier parsers reject surrounding whitespace, control characters and overlong inputs | Same law, with the full whitespace set |
| Positive Int64 primitives round-trip, step strictly and preserve order | Same law |
| Positive Int32 primitives round-trip, step strictly and preserve order | Same law |
| Non-positive integers are rejected by all positive numeric primitives | Same law |
| Timestamp addition is monotonic and invertible within bounds | Same law |
| ExpectedVersion matches stream states exhaustively | Same law |
| EventMetadata is immutable against external Map mutation and independent of insertion order | Same law, with a mutable `Map` from the caller |
| ProposedEvent isolates nested JSON payloads and StoredEvent `map_data` obeys functor laws | Payload equality law and `StoredEvent.map` functor laws |
| Injected Clock and IdGenerator produce deterministic identical sequences | Wave B (PRIM-8) |

The unit tests of the source package (`identifiers_test.mbt`, `versions_test.mbt`, `time_test.mbt`,
`events_test.mbt`, `metadata_test.mbt`) become `kyo-test` suites beside the code, one test for each
rule, with values on each side of each limit.

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| A JSON number text check differs between targets | The check is a pure function over the characters; the tracer bullet runs the same numbers on the three targets |
| A user puts mutable data in `StoredEvent[E]` | The Scaladoc states the rule; the code review checks it (PRIM-7) |
| A whitespace or length rule differs between targets | The rule uses one explicit set and `String.length`; a law runs the full set on each target |
| A shared `IdentifierError` lets a reader think that `InvalidContentTypeFormat` can occur for each kind | The constructor is private to the package; the Scaladoc says the rule occurs only for `ContentType` |
| Wave B needs `Clock` and `IdGenerator` in a module that can use Kyo effects | Wave B decides the module; `PORTING.md` records the gap until then |

## Open Questions

None.
