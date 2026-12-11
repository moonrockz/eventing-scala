# Spec Delta

## Purpose

Updates `event-primitives` so `Payload.Json` carries `kyo.Structure.Value` from `kyo-schema`
instead of a custom `JsonValue` / `JsonNumber` AST (Owner decision, 2026-12-11).

## MODIFIED Requirements

### Requirement: Typed event payloads
The system SHALL represent a serialized event payload as the sum type `Payload` with the cases `Json` (an immutable `kyo.Structure.Value` from `kyo-schema`) and `Binary` (immutable bytes and a `ContentType`), and SHALL give the `PayloadKind` of each payload.

#### Scenario: Binary payload always carries a validated ContentType
- **WHEN** a caller makes a binary `Payload`
- **THEN** the caller gives a parsed `ContentType`, so a binary payload with no type cannot be represented

#### Scenario: JSON payload preserves structured JSON data
- **WHEN** a caller makes a `Payload.Json(value)` from a `kyo.Structure.Value` (null, boolean, integer, decimal, big number, string, sequence or record) and reads it back
- **THEN** the payload gives the exact structured `Structure.Value`, and `kyo.Json` encodes and decodes it on the JVM, Scala.js and Scala Native

#### Scenario: JSON numbers keep their exact text
- **WHEN** a caller stores exact integer or arbitrary-precision decimal values in `Payload.Json` using `Structure.Value.Integer` or `Structure.Value.BigNum` (for example `9007199254740992L` and `9007199254740993L`)
- **THEN** the numeric values stay distinct without `Double` precision loss on the JVM, Scala.js and Scala Native

#### Scenario: Payload cannot change after construction
- **WHEN** a caller makes a payload from bytes or nested `kyo.Structure.Value` trees
- **THEN** no operation can change the payload, and two payloads with equal contents are equal
