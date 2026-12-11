# event-codec-upcasting Specification

## Purpose

Defines the two-way `EventCodec`, which uses stable wire names and not Scala type names, and pure
`Upcaster` pipelines that change old event forms into current forms when events load, without a
change to the stored events. Ported from `event-codec-upcasting` of moonrockz/eventing at the commit
pinned in `PORTING.md`.

## Requirements

### Requirement: Explicit bidirectional EventCodec contract
The system SHALL provide an `EventCodec[E]` that encodes a domain event `E` into an explicit `EventType`, `SchemaVersion` and `Payload`, and decodes an explicit `EventType` and `Payload` back into `E`, with no use of Scala class names or reflection.

#### Scenario: Encoded event round-trips through decode
- **WHEN** an `EventCodec[E]` with no upcaster encodes a domain event `e` and then decodes the resulting `EventType` and `Payload`
- **THEN** the decode succeeds and returns a domain event equal to `e`

#### Scenario: Round trip through a codec with an upcaster
- **WHEN** a codec is paired with an upcaster that leaves each current wire form unchanged, and decodes both a freshly encoded current event and a historical event
- **THEN** the current event decodes to an equal domain event, and the historical event decodes to its current domain event

#### Scenario: Renamed internal type retains wire compatibility
- **WHEN** a codec encodes an opened event for `"Ada"` with the explicit stable `EventType` text `"account.opened.v1"`, and a second codec for a renamed Scala type decodes that encoded value
- **THEN** the encode gives that exact `EventType`, whatever the Scala package or type name is, and the second codec decodes the event with the holder `"Ada"`

#### Scenario: Encoded event becomes a proposed event
- **WHEN** a caller converts an encoded event to a `ProposedEvent` with an `EventId` and optional `EventMetadata`
- **THEN** the `ProposedEvent` has the `EventId`, the `EventType`, the `SchemaVersion`, the `Payload` and the metadata (empty metadata when the caller gives none)

### Requirement: Typed CodecError failures on invalid wire data
When a decode gets an unknown `EventType`, an incompatible `Payload` case, or malformed payload data, `EventCodec[E]` SHALL return a typed `CodecError` and SHALL NOT throw an exception.

#### Scenario: Unknown event type fails with typed error
- **WHEN** `decode` gets an `EventType` that the codec does not know
- **THEN** it returns a typed `CodecError` that names the unknown `EventType`

#### Scenario: Incompatible payload variant fails with typed error
- **WHEN** `decode` gets a `Payload` of a kind (JSON or binary) that the codec does not expect for the `EventType`
- **THEN** it returns a typed `CodecError` that names the `EventType`, the expected `PayloadKind` and the actual `PayloadKind`

#### Scenario: Malformed payload fails with typed error
- **WHEN** `decode` gets a `Payload` with a missing required field or a value that is not a valid domain value
- **THEN** it returns a typed `CodecError` that names the `EventType` and describes the decode failure

### Requirement: Pure Upcaster transformation and sequential pipeline
The system SHALL provide a pure `Upcaster` that changes an `EventType` and `Payload` pair into a new pair or a typed `CodecError`, with composition that applies upcasters in the order of registration.

#### Scenario: Unmatched event passes through unchanged
- **WHEN** an `Upcaster` for one `EventType` gets an `EventType` and `Payload` that it does not target
- **THEN** it returns the same `EventType` and `Payload`

#### Scenario: Multi-step schema evolution chains in order
- **WHEN** a pipeline of a `v1 -> v2` upcaster and then a `v2 -> v3` upcaster processes a `v1` event
- **THEN** the `v1` event changes to `v2` and then to `v3` in one read pass

#### Scenario: Empty upcaster pipeline acts as identity
- **WHEN** an empty `Upcaster` pipeline processes an `EventType` and `Payload`
- **THEN** it returns the same `EventType` and `Payload`

#### Scenario: A failed step stops the pipeline
- **WHEN** a step of a pipeline returns a `CodecError`
- **THEN** the pipeline returns that error, and the steps after it do not run

#### Scenario: Long pipelines run without stack failure
- **WHEN** a pipeline of 50,000 steps processes an `EventType` and `Payload`
- **THEN** it returns the result of the steps in order, on each target, with no stack overflow

#### Scenario: Upcaster composition is associative
- **WHEN** three upcasters `a`, `b` and `c` are composed as `a.andThen(b).andThen(c)` and as `a.andThen(b.andThen(c))`
- **THEN** both give the same result for each `EventType` and `Payload`, and the identity upcaster is a left and a right identity

### Requirement: Read-time upcasting preserves stored history
When an `Upcaster` pipeline is paired with an `EventCodec[E]` for event loading, the system SHALL apply the pipeline to each loaded `EventType` and `Payload` before the decode into `E`, and SHALL NOT change the persisted events.

#### Scenario: Historical v1 event decodes as current domain event
- **WHEN** a stored `v1` event is decoded through a codec paired with a `v1 -> v2` upcaster and a `v2` decoder
- **THEN** the caller receives the decoded `v2` domain event, and the stored event value still has the original `v1` `EventType` and `Payload`

#### Scenario: Encode is not changed by an upcaster
- **WHEN** a codec is paired with an upcaster and encodes a domain event
- **THEN** the result equals the encode of the codec without the upcaster
