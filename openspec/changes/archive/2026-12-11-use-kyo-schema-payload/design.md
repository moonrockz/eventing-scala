# Design

## Context

See [proposal.md](proposal.md). In Wave A (`port-event-primitives`), `Payload.Json` used a custom
`JsonValue` / `JsonNumber` AST only to avoid adding `kyo-schema` to `eventing-core`. Under the
2026-12-11 Owner decision, all Kyo modules of the pinned release (`1.0.0-RC7`) are standard and
available as needed, and we do not reimplement Kyo functionality.

`kyo-schema` depends only on `kyo-data` at run time (and builds for JVM, Scala.js, and Scala
Native). It provides `kyo.Structure.Value`, Kyo's immutable dynamic value ADT:

- `Structure.Value.Null`
- `Structure.Value.Bool(value: Boolean)`
- `Structure.Value.Integer(value: Long)`
- `Structure.Value.Decimal(value: Double)`
- `Structure.Value.BigNum(value: BigDecimal)`
- `Structure.Value.Str(value: String)`
- `Structure.Value.Sequence(elements: Chunk[Structure.Value])`
- `Structure.Value.Record(fields: Chunk[(String, Structure.Value)])`
- plus `MapEntries`, `VariantCase`, `Bytes`, `Instant`, `Duration`

`Structure.Value` provides a `given Schema[Structure.Value]` (`Structure.Value.valueSchema`), so
`kyo.Json.encode` and `kyo.Json.decode[Structure.Value]` from `kyo-schema-json` serialize and parse
structured payloads directly without a custom JSON library.

## Goals / Non-Goals

**Goals:**

- Replace `JsonValue`, `JsonNumber`, and `JsonNumberError` with `kyo.Structure.Value`.
- Keep `eventing-core` runtime dependencies minimal (`kyo-data` and `kyo-schema` for now;
  `kyo-core` added in Wave B when `event-store-contract` lands).
- Verify `Payload.Json` equality, immutability, and `kyo.Json` text round-tripping on JVM,
  Scala.js, and Scala Native.

**Non-Goals:**

- Adding `EventStore` or Kyo effects to `eventing-core` (that belongs to Wave B).
- Adding automatic `Schema[E]` -> `EventCodec[E]` derivation helpers (can be proposed separately if
  needed).

## Decisions

### KYO-1. `Payload.Json` carries `kyo.Structure.Value` (Owner)

```scala
enum Payload:
  case Json(value: Structure.Value)
  case Binary(bytes: Chunk[Byte], contentType: ContentType)
```

- `Payload.Json` holds Kyo's immutable `Structure.Value` directly.
- `JsonValue`, `JsonNumber`, and `JsonNumberError` are removed so the repository maintains no
  duplicate JSON AST.
- `kyo("kyo-schema")` is added to `eventing-core` compile scope (brings only `kyo-data` at run
  time). `kyo("kyo-schema-json") % Test` is added to test scope to verify JSON serialization round
  trips on all three targets without pulling `kyo-system` into `eventing-core` runtime before it is
  needed.

### KYO-2. Value equality semantics follow `kyo.Structure.Value` (Call)

`Structure.Value` defines structural `equals` and `hashCode`:
- `Structure.Value.Record` holds ordered `Chunk[(String, Structure.Value)]` fields (preserving
  declaration order), so two `Record` values compare equal when their field sequences are equal.
- `Structure.Value.Integer(Long)` keeps exact 64-bit integers (`9007199254740992L !=
  9007199254740993L`), `Structure.Value.Decimal(Double)` holds IEEE 754 floating-point values, and
  `Structure.Value.BigNum(BigDecimal)` holds arbitrary-precision decimals.

## Differences from the source

| Source | Scala | Reason | Label |
| --- | --- | --- | --- |
| `@json.Json` | `kyo.Structure.Value` (`kyo-schema`) | Use Kyo's standard structured value ADT instead of reimplementing JSON (Owner decision, 2026-12-11) | Owner |
| `Json::Object(Map)` unordered equality | `Structure.Value.Record(Chunk[(String, Value)])` ordered fields | Follows `kyo.Structure.Value` directly (KYO-2) | Call |
| `Json::Number(Double)` (and Wave A's temporary `JsonNumber` exact-text wrapper) | `Structure.Value.Integer(Long)`, `Decimal(Double)`, and `BigNum(BigDecimal)` | Keeps exact 64-bit integer and arbitrary-precision decimal values using Kyo's types without maintaining a custom raw-text number type (`JsonNumber` and `JsonNumberError` removed) | Owner |
| Strict JSON-only sum type (`@json.Json`) | `Structure.Value` superset (`MapEntries`, `VariantCase`, `Bytes`, `Instant`, `Duration` also exist) | `Payload.Json` adopts Kyo's standard `Structure.Value` directly rather than wrapping a narrowed JSON-only subset | Call |

## Risks / Trade-offs

| Risk | Mitigation |
| --- | --- |
| `Structure.Value.Record` compares field order, unlike a `Map` | Documented in the differences table; codecs emit fields in canonical order |
| `kyo-schema` or `kyo-schema-json` could pull JMH transitively | Both are added via `kyo(...)` and checked by `checkKyoDependencies` in `mise run lint` |

## Open Questions

None.
