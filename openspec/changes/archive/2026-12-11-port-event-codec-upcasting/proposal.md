# Proposal

## Why

A store keeps events as an `EventType` and a `Payload`, and a user works with typed domain events.
The codec translates between the two forms with stable wire names, and an upcaster changes old
stored forms into the current form when the store loads them, so the schema can change while the
stored events stay the same. Each store adapter of waves B to D uses these two parts.

This change ports the source capability `event-codec-upcasting` of
[moonrockz/eventing](https://github.com/moonrockz/eventing) at commit
`1b9a565a75929469951b1a0e41ad7e5273023b37` (tag `v0.5.0`, see [PORTING.md](../../../PORTING.md)).

## What Changes

- Add the type class `EventCodec[E]` with `encode` and `decode`, an `instance` constructor for
  `given` instances, and the operations `decodeEncoded`, `decodeStored` and `withUpcaster`.
- Add `EncodedEvent` (an `EventType`, a `SchemaVersion` and a `Payload`) with `toProposedEvent`.
- Add the sum type `CodecError` with the cases `UnknownEventType`, `PayloadMismatch`,
  `MalformedPayload`, `EncodeFailed` and `UpcastFailed`.
- Add `Upcaster` with `identity`, `andThen`, `pipeline` and `forEventType`.

Out of scope: a JSON codec derivation, and JSON text parsing and printing (wave C). The store part
of the scenario "Historical v1 event decodes as current domain event without mutating the store"
needs the in-memory store, so wave B runs it in the `in-memory-event-store` acceptance suite.

## Capabilities

### New Capabilities

- `event-codec-upcasting`: the `EventCodec` type class, `CodecError`, `Upcaster` pipelines and
  read-time upcasting. Source capability: `openspec/specs/event-codec-upcasting` at the pinned
  commit.

### Modified Capabilities

None.

## Tracking

- Bead: `eventing-scala-9gj.1.3` (wave A epic `eventing-scala-9gj.1`, campaign epic
  `eventing-scala-9gj`). It depends on `eventing-scala-9gj.1.1` (`port-event-primitives`).

## Impact

- Module: `eventing-core` (`modules/core`), a cross project for the JVM, Scala.js and Scala Native.
- `eventing-core` stays pure: no I/O, no Kyo effect, and no runtime dependency other than
  `kyo-data`.
- It uses `EventType`, `SchemaVersion`, `Payload`, `EventId`, `EventMetadata`, `ProposedEvent` and
  `StoredEvent` of `port-event-primitives`.
- `PORTING.md`: the row `event-codec-upcasting` changes to `in progress`.
