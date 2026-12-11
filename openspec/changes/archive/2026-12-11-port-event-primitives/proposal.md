# Proposal

## Why

Each later capability of the port (the Decider, the codec, the store contract and the adapters) uses
the domain value types of the source: identifiers, versions, positions, payloads, metadata and the
event typestate. These types must exist first, with the same rules as the source, so that a store
or a codec cannot get a value that breaks a rule.

This change ports the source capability `event-primitives` of
[moonrockz/eventing](https://github.com/moonrockz/eventing) at commit
`1b9a565a75929469951b1a0e41ad7e5273023b37` (tag `v0.5.0`, see [PORTING.md](../../../PORTING.md)).

## What Changes

- Add the identifier types `StreamId`, `StreamType`, `EventId`, `EventType`, `CorrelationId`,
  `CausationId`, `ProjectionName` and `ContentType` as opaque types with smart constructors and a
  typed parse error.
- Add the numeric types `StreamVersion`, `GlobalPosition`, `SchemaVersion`, `SnapshotVersion` and
  `BatchSize` (1 or more), and `Timestamp` (0 or more epoch milliseconds), with total constructors
  for the first value and a typed error on overflow.
- Add the sum types `ExpectedVersion`, `Payload`, `PayloadKind` and `JsonValue` (a recursive JSON
  value, because the core cannot use a JSON library), and `JsonNumber`, which keeps the exact JSON
  number text.
- Add `EventMetadata`, `ProposedEvent` and `StoredEvent[E]` as immutable product types.
- The core reads no clock and makes no identifiers. Each core operation that needs a time or an
  event identifier takes a `Timestamp` or an `EventId` from its caller. The `Clock` and
  `IdGenerator` services of the source move to the imperative shell in wave B.

Out of scope: the `EventStore` contract, `StoreError`, read options, `RetryPolicy`, snapshots,
checkpoints, projections, runners, the `Clock` and `IdGenerator` services and the testing kits. Wave
B ports them. JSON text parsing and printing are out of scope; wave C (JSONL) needs them.

## Capabilities

### New Capabilities

- `event-primitives`: the immutable domain value types of the core, their smart constructors and
  typed errors, the event payload, the metadata and the event typestate. Source capability:
  `openspec/specs/event-primitives` at the pinned commit.

### Modified Capabilities

None.

## Tracking

- Bead: `eventing-scala-9gj.1.1` (wave A epic `eventing-scala-9gj.1`, campaign epic
  `eventing-scala-9gj`).

## Impact

- Module: `eventing-core` (`modules/core`), a cross project for the JVM, Scala.js and Scala Native.
- `eventing-core` stays pure: no I/O, no Kyo effect, and no runtime dependency other than
  `kyo-data` (`Maybe`, `Chunk`). This change adds `kyo-data` to `eventing-core` with `kyo("kyo-data")`, which excludes the JMH that Kyo RC7 publishes (PR #3).
- `CONTEXT.md` gets the terms Payload, Proposed Event and Stored Event.
- `PORTING.md`: the row `event-primitives` changes to `in progress`.
