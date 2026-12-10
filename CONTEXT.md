# Eventing Domain Glossary

These terms name the parts of the `moonrockz/eventing-scala` model. They are the same terms as in
the source of the port, `moonrockz/eventing`. Use them consistently in code,
OpenSpec artifacts, tests, and documentation.

## Language

**Decider**:
A pure functional decision unit that defines command handling and state folding for one domain
concept: `initialState`, `decide(command, state) -> events` (or rejection), `evolve(state, event) -> state`,
and `isTerminal(state)`. A Decider does no I/O.
_Avoid_: Aggregate root (when describing the pure functional unit), Command handler

**View**:
A pure read-side fold that transforms a sequence of events into a queryable state through
`initialState` and `evolve(state, event) -> state`. A View has no side effects and does not issue
commands.
_Avoid_: Read model updater (use View for the pure fold, Projection for the stateful runner)

**Reactor**:
A pure event-driven policy or process manager that observes events and produces zero or more
follow-up commands (or actions) to execute in the imperative shell. A Reactor reacts to facts; it
does not mutate a stream directly.
_Avoid_: Saga (unless naming a long-running compensating workflow built on top of a Reactor), Trigger

**Stream**:
An ordered, append-only sequence of events identified by a validated stream identifier (for example
`category-id` or typed stream key). A stream is the unit of transactional consistency and optimistic
concurrency.
_Avoid_: Topic, Queue, Log (use Global log or All-stream for the cross-stream sequence)

**Stream Version**:
The monotonically increasing sequence number of an event within a single stream (starting at the
first appended event; an empty stream has no events yet). Every event in a stream has a unique
Stream Version.
_Avoid_: Revision (unless referring to an external protocol field), Sequence (ambiguous with Global Position)

**Expected Version**:
An algebraic precondition supplied on an append operation to enforce optimistic concurrency: for
example `NoStream` (stream must not exist), `Any` (no version check), `StreamExists` (stream must
already contain at least one event), or `Exact(StreamVersion)` (stream must currently be at that
exact version).
_Avoid_: ETag, Lock version

**Global Position**:
A monotonically increasing position across the entire event store that orders events appended to
all streams. Subscriptions and catch-up projections use Global Position to resume deterministically.
_Avoid_: Offset (ambiguous with stream-local index), Cursor (when naming the store-wide coordinate)

**Event Envelope**:
The immutable wrapper around a domain event (or serialized payload) that carries store and tracing
metadata: event identifier, event type name, schema version, stream identifier, Stream Version,
Global Position, recorded timestamp, correlation identifier, causation identifier, and optional custom
metadata.
_Avoid_: Record, Wrapper, Message (use Event Envelope when metadata and payload are paired)

**Event Codec**:
A bidirectional boundary translator that encodes domain events into serialized wire or storage
representations (such as JSON or bytes with explicit event type names) and decodes stored
representations back into typed domain events, failing with a typed error on unknown or invalid data.
_Avoid_: Serializer (when only one direction is implied), Mapper

**Upcaster**:
A pure transformation applied during event loading that upgrades an older stored event payload or
schema version into a newer representation before decoding into the current domain event type.
Upcasters allow schema evolution without rewriting immutable historical events.
_Avoid_: Migrator (reserve migration for database schema DDL)

**Projection**:
A durable or live process that reads events from one or more streams (or the global log), applies a
View (or projection handler) to build or update read state, and records progress with a Checkpoint.
_Avoid_: Query (a query reads the output of a Projection)

**Checkpoint**:
The persisted progress marker (typically a Global Position or stream position) recording the last
event processed by a Projection or subscription, enabling idempotent restart and catch-up.
_Avoid_: Bookmark, Watermark

**Snapshot**:
A point-in-time serialized capture of folded Decider state paired with the exact Stream Version it
reflects. Loading a Snapshot lets a store fold only events after that Stream Version as a pure
performance optimization; Snapshots are never the source of truth.
_Avoid_: Cache, Backup

## Names in Scala and in the source

The Scala API uses camelCase names for the same parts: `initialState` for `initial_state` and
`isTerminal` for `is_terminal`. Keep each other name of a domain term the same as in
`moonrockz/eventing`, so that the parity table in [PORTING.md](PORTING.md) can map each part.
