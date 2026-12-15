---
title: Getting Started
---

# Getting Started

`moonrockz/eventing-scala` targets **Scala 3.9+** and **Kyo `1.0.0-RC7`**, cross-compiled for the JVM, Scala.js, and Scala Native.

## Adding Dependencies

Add `eventing-core` and only the storage adapters or test kits that your module needs:

```scala sc:nocompile
val eventingVersion = "0.7.0"

libraryDependencies ++= Seq(
  "io.github.moonrockz" %% "eventing-core"    % eventingVersion,
  "io.github.moonrockz" %% "eventing-memory"  % eventingVersion,
  "io.github.moonrockz" %% "eventing-testkit" % eventingVersion % Test
)
```

For cross-projects (`sbt-crossproject`), use `%%%` in sbt 1 or `%%` in sbt 2.

For an [offline journal](storage-adapters.html), add the Git adapter. It includes
`eventing-git-core` and requires Git on PATH. Scala.js applications need Node.js.

```scala sc:nocompile
libraryDependencies += "io.github.moonrockz" %% "eventing-git" % eventingVersion
```

For browser applications or archive verification without Git, depend on
`eventing-git-core` alone.

## Your First Decider

Model commands, state, events, and domain rejections as closed Scala 3 ADTs (`enum` / `final case class`), then wire them into a pure [[moonrockz.eventing.Decider]]:

```scala
import kyo.Chunk
import kyo.Result
import moonrockz.eventing.Decider

enum CounterCommand:
  case Increment(delta: Int)
  case Reset

enum CounterEvent:
  case Incremented(delta: Int)
  case ResetPerformed

enum CounterRejection:
  case NonPositiveDelta(delta: Int)

val counterDecider: Decider[CounterCommand, Int, CounterEvent, CounterRejection] =
  Decider(
    initial = 0,
    decide = (command, balance) =>
      command match
        case CounterCommand.Increment(delta) if delta <= 0 =>
          Result.fail(CounterRejection.NonPositiveDelta(delta))
        case CounterCommand.Increment(delta) =>
          Result.succeed(Chunk(CounterEvent.Incremented(delta)))
        case CounterCommand.Reset if balance == 0 =>
          Result.succeed(Chunk.empty)
        case CounterCommand.Reset =>
          Result.succeed(Chunk(CounterEvent.ResetPerformed)),
    evolve = (balance, event) =>
      event match
        case CounterEvent.Incremented(delta) => balance + delta
        case CounterEvent.ResetPerformed     => 0
  )
```

## Testing Without I/O

Use `eventing-testkit`'s [[moonrockz.eventing.testing.Given]] helper to verify decisions purely with zero store setup:

```scala
import kyo.Chunk
import kyo.Result
import moonrockz.eventing.Decider
import moonrockz.eventing.testing.Given

enum DoorCmd:
  case Open
  case Close

enum DoorEvent:
  case Opened
  case Closed

enum DoorState:
  case Open
  case Closed

enum DoorRejection:
  case AlreadyClosed

val doorDecider: Decider[DoorCmd, DoorState, DoorEvent, DoorRejection] =
  Decider(
    initial = DoorState.Closed,
    decide = (cmd, state) =>
      (cmd, state) match
        case (DoorCmd.Open, DoorState.Closed)  => Result.succeed(Chunk(DoorEvent.Opened))
        case (DoorCmd.Open, DoorState.Open)    => Result.succeed(Chunk.empty)
        case (DoorCmd.Close, DoorState.Open)   => Result.succeed(Chunk(DoorEvent.Closed))
        case (DoorCmd.Close, DoorState.Closed) => Result.fail(DoorRejection.AlreadyClosed),
    evolve = (_, event) =>
      event match
        case DoorEvent.Opened => DoorState.Open
        case DoorEvent.Closed => DoorState.Closed
  )

val checkOpened = Given(doorDecider, Chunk.empty)
  .when(DoorCmd.Open)
  .thenEvents(Chunk(DoorEvent.Opened))

val checkNoOp = Given(doorDecider, Chunk(DoorEvent.Opened))
  .when(DoorCmd.Open)
  .thenNoEvents
```

## Running Against an EventStore

Use [[moonrockz.eventing.memory.InMemoryEventStore]] and [[moonrockz.eventing.EventClock]] inside Kyo effects:

```scala
import kyo.<
import kyo.Abort
import kyo.Chunk
import kyo.Structure
import kyo.Sync
import moonrockz.eventing.*
import moonrockz.eventing.memory.InMemoryEventStore

def appendFirstEvent: AppendResult < (Sync & Abort[EventStoreError]) =
  for
    streamId <- Abort.get(StreamId.parse("order-1").mapFailure(e => EventStoreError.StorageError(e.toString)))
    eventId <- Abort.get(EventId.parse("evt-1").mapFailure(e => EventStoreError.StorageError(e.toString)))
    eventType <- Abort.get(EventType.parse("order.created").mapFailure(e => EventStoreError.StorageError(e.toString)))
    store <- InMemoryEventStore.init(EventClock.fixed(Timestamp.zero))
    proposed = ProposedEvent(
      eventId = eventId,
      eventType = eventType,
      schemaVersion = SchemaVersion.first,
      payload = Payload.Json(Structure.Value.Null),
      metadata = EventMetadata.empty
    )
    result <- store.appendSync(streamId, ExpectedVersion.NoStream, Chunk(proposed))
  yield result
```

Next: read [Primitives & Errors](primitives-and-errors.html) to learn how boundary parsing, optimistic concurrency, and Kyo effect rows fit together.
