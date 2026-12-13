---
title: Decider, View & Reactor
---

# Decider, View & Reactor

`eventing-core` separates pure business logic into three composable algebraic values:

- [[moonrockz.eventing.Decider]] — `(C, S) => kyo.Result[R, Chunk[E]]` + `(S, E) => S` for command handling.
- [[moonrockz.eventing.View]] — `(S, E) => S` for read-side projections.
- [[moonrockz.eventing.Reactor]] — `E => Chunk[C]` for pure event-driven policies that derive follow-up commands.

## Composing Deciders, Views, and Reactors

Every primitive is an immutable value with lawful combinators (`mapCommand`, `mapEvent`, `mapRejection`, `combine`):

```scala
import kyo.Chunk
import moonrockz.eventing.{Reactor, View}

enum AccountEvent:
  case Deposited(amount: Long)
  case Withdrawn(amount: Long)

val balanceView: View[Long, AccountEvent] =
  View(
    initial = 0L,
    evolve = (balance, event) =>
      event match
        case AccountEvent.Deposited(amount) => balance + amount
        case AccountEvent.Withdrawn(amount) => balance - amount
  )

val countView: View[Int, AccountEvent] =
  View(initial = 0, evolve = (count, _) => count + 1)

val combinedView: View[(Long, Int), AccountEvent] =
  balanceView.combine(countView)

val summary: (Long, Int) = combinedView.fold(
  Chunk(AccountEvent.Deposited(100L), AccountEvent.Withdrawn(35L))
)

val auditReactor: Reactor[AccountEvent, String] =
  Reactor {
    case AccountEvent.Withdrawn(amount) if amount >= 1000L => Chunk(s"flag-large-withdrawal:$amount")
    case _                                               => Chunk.empty
  }
```

## Executing Commands with `DeciderRunner`

[[moonrockz.eventing.DeciderRunner]] connects a pure `Decider` to any [[moonrockz.eventing.EventStore]], handling stream folding, optional snapshotting ([[moonrockz.eventing.SnapshotPolicy]]), bounded optimistic-concurrency retries ([[moonrockz.eventing.RetryPolicy]]), and explicit [[moonrockz.eventing.CommandOutcome]] results (`Accepted`, `NoOp`, `Rejected`):

- `CommandOutcome.Accepted(state, events)` — Non-empty batch committed to the `EventStore`.
- `CommandOutcome.NoOp(state)` — `decide` returned `Result.Success(Chunk.empty)`; `EventStore.append` is skipped.
- `CommandOutcome.Rejected(rejection)` — Domain rule rejected the command without touching the store.

## Read Models and Catch-Up Subscriptions

- [[moonrockz.eventing.Projections]] folds a single stream into any `View` via `Projections.projectStream` (with optional [[moonrockz.eventing.SnapshotSource]] restoration).
- [[moonrockz.eventing.CatchUpRunner]] reads ordered batches from `EventStore.readAll` after a persisted checkpoint in [[moonrockz.eventing.CheckpointStore]], delivers each batch to an idempotent [[moonrockz.eventing.ProjectionHandler]], and saves the updated checkpoint after the handler succeeds (at-least-once delivery).
