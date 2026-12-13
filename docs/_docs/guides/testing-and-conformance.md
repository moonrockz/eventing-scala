---
title: Testing & Conformance
---

# Testing & Conformance

Every suite in `moonrockz/eventing-scala` uses `kyo-test` (`Test` and `PropertyTest`) across JVM, Scala.js, and Scala Native.

## Pure BDD `Decider` Specifications (`eventing-testkit`)

[[moonrockz.eventing.testing.Given]] folds prior history through a [[moonrockz.eventing.Decider]], evaluates one command, and checks emitted events (`thenEvents`), idempotent no-ops (`thenNoEvents`), domain rejections (`thenRejected`), or resulting state (`stateAfter`, `isTerminal`) without any I/O:

```scala
import kyo.Chunk
import kyo.Result
import moonrockz.eventing.Decider
import moonrockz.eventing.testing.{BddAssertionError, Given}

enum LightCmd:
  case Toggle

enum LightEvent:
  case TurnedOn
  case TurnedOff

val lightDecider: Decider[LightCmd, Boolean, LightEvent, Nothing] =
  Decider(
    initial = false,
    decide = (_, isOn) =>
      if isOn then Result.succeed(Chunk(LightEvent.TurnedOff))
      else Result.succeed(Chunk(LightEvent.TurnedOn)),
    evolve = (_, event) =>
      event match
        case LightEvent.TurnedOn  => true
        case LightEvent.TurnedOff => false
  )

val bddResult: Result[BddAssertionError, Unit] =
  Given(lightDecider, Chunk(LightEvent.TurnedOn))
    .when(LightCmd.Toggle)
    .thenEvents(Chunk(LightEvent.TurnedOff))
    .map(_ => ())
```

`eventing-testkit` also supplies deterministic test doubles for imperative shell tests:

- [[moonrockz.eventing.testing.FakeClock]] — Strictly monotonic `EventClock` test double exposing `now`, `advance(millis)`, and `clock`.
- [[moonrockz.eventing.testing.SequentialIdGenerator]] — Deterministic `IdGenerator` producing sequential `EventId` values (`"evt-1"`, `"evt-2"`, ...).

## Backend Conformance (`eventing-conformance`)

When building a new `EventStore`, `CheckpointStore`, or `SnapshotStore` adapter, implement [[moonrockz.eventing.conformance.ConformanceHarness]] and execute [[moonrockz.eventing.conformance.ConformanceChecks]] to verify:

- Stream append ordering, `ExpectedVersion` optimistic concurrency, and idempotent retries.
- Stream-type consistency and duplicate `EventId` detection.
- Forward/backward stream reads, batching, and global log (`readAll`) filtering.
- Checkpoint persistence, overwrite/advancement, and `CatchUpRunner` resume semantics.
- Snapshot save/load overwrite and version ordering semantics.
