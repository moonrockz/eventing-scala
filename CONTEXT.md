# Eventing Domain Glossary

These terms name the parts of the `moonrockz/eventing-scala` model. They are the same terms as in
the source of the port, `moonrockz/eventing`. Use them in the same way in code, OpenSpec artifacts,
tests and documentation.

## Language

**Decider**:
A pure unit that decides what occurs for one domain concept. It has four parts: `initialState`,
`decide(command, state)` (gives events or a rejection), `evolve(state, event)` (gives the next
state) and `isTerminal(state)`. A Decider does no I/O.
_Avoid_: Aggregate root (for the pure unit), Command handler

**View**:
A pure read-side fold. It changes a sequence of events into a state that a query can read, with
`initialState` and `evolve(state, event)`. A View has no side effects and sends no commands.
_Avoid_: Read model updater (use View for the pure fold, and Projection for the process that runs it)

**Reactor**:
A pure policy that reads events and gives zero or more commands (or actions) for the imperative
shell to do. A Reactor reacts to facts. It does not change a stream directly.
_Avoid_: Saga (except for a long workflow with compensation that is built on a Reactor), Trigger

**Stream**:
A sequence of events, in order, to which you can only add events at the end. A parsed stream
identifier names it (for example `category-id`). A stream is the unit of transactional consistency
and optimistic concurrency.
_Avoid_: Topic, Queue, Log (use Global log for the sequence of all streams)

**Stream Version**:
The sequence number of an event in one stream. Each new event in a stream gets a number that is one
more than the number of the event before it. An empty stream has no events. Each event in a stream
has a different Stream Version.
_Avoid_: Revision (except for a field of an external protocol), Sequence (it can mean Global Position)

**Expected Version**:
A condition on an append that enforces optimistic concurrency. It has these cases: `NoStream` (the
stream must not exist), `Any` (no version check), `StreamExists` (the stream must have at least one
event), and `Exact(StreamVersion)` (the stream must be at that version now).
_Avoid_: ETag, Lock version

**Global Position**:
The position of an event in the sequence of all events of the store. Each new event gets a position
that is more than the position of each event before it. Subscriptions and catch-up projections use
the Global Position to continue from the same point each time.
_Avoid_: Offset (it can mean a position in one stream), Cursor (for the position in the whole store)

**Event Envelope**:
The value that cannot change and that holds a domain event (or its serialized payload) with its
store and tracing data: event identifier, event type name, schema version, stream identifier,
Stream Version, Global Position, recorded time, correlation identifier, causation identifier, and
optional custom metadata.
_Avoid_: Record, Wrapper, Message (use Event Envelope when the payload and its data are together)

**Payload**:
The serialized data of one event: a structured JSON value, or bytes with a content type. A store
keeps the Payload with the event type name and does not read it.
_Avoid_: Body, Blob (use Payload for the data and Event Envelope for the data with its coordinates)

**Proposed Event**:
An event that the caller wrote and that a store did not record yet. It has an event identifier, an
event type name, a schema version, a Payload and metadata, and no Stream Version or Global
Position.
_Avoid_: New event, Pending event (use Proposed Event for the type)

**Stored Event**:
An event that a store recorded, with the coordinates that the store gave it: stream identifier,
Stream Version, Global Position and recorded time. Its data is a Payload or a decoded domain event.
_Avoid_: Persisted event, Recorded event (use Stored Event for the type)

**Event Codec**:
A translator at the boundary that works in two directions. It encodes domain events into a wire or
storage form (such as JSON, or bytes with an explicit event type name). It decodes a stored form
back into a typed domain event, and gives a typed error when the data is unknown or not correct.
_Avoid_: Serializer (when it works in one direction only), Mapper

**Upcaster**:
A pure function that the store applies when it loads events. It changes an older stored payload or
schema version into a newer form, before the codec decodes it into the current domain event type.
With Upcasters, the schema can change and the stored events stay the same.
_Avoid_: Migrator (use migration only for a change to a database schema)

**Projection**:
A process that reads events from one or more streams (or from the global log), applies a View (or a
projection handler) to make or update a read state, and records its progress with a Checkpoint. It
can be durable or live.
_Avoid_: Query (a query reads the result of a Projection)

**Checkpoint**:
The stored progress of a Projection or a subscription: the position (usually a Global Position) of
the last event that it processed. With a Checkpoint, a Projection can start again without a second
effect, and it can catch up.
_Avoid_: Bookmark, Watermark

**Snapshot**:
A stored copy of the folded state of a Decider at one point, with the exact Stream Version that it
shows. When the store loads a Snapshot, it folds only the events after that Stream Version. A
Snapshot is only for performance. It is never the source of truth.
_Avoid_: Cache, Backup

**Journal** is a set of streams with separate orders. An offline receipt confirms local
acceptance of a batch. Publication confirms its placement on a dedicated Git branch.

**Prefix** identifies the events through a Stream Version by count and digest. A journal
cursor stores one published prefix per stream at a complete batch boundary.

**Stream archive** binds a report summary and its schema to a complete stream prefix and
a retained source. It supports queries and verification. A writer still needs events or a Snapshot.

## Names in Scala and in the source

The Scala API uses camelCase names for the same parts: `initialState` for `initial_state` and
`isTerminal` for `is_terminal`. Keep each other name of a domain term the same as in
`moonrockz/eventing`, so that the parity table in [PORTING.md](PORTING.md) can map each part.
