# Proposal

## Why

The Decider, the View and the Reactor are the pure units with which a user models a domain: a
Decider decides which events a command gives, a View folds events into a read model, and a Reactor
gives follow-up commands for an event. The runners, projections and stores of later waves run them.
They must exist as pure values, with the combinators and laws of the source, before the shell can
run them.

This change ports the source capability `decider-view-reactor` of
[moonrockz/eventing](https://github.com/moonrockz/eventing) at commit
`1b9a565a75929469951b1a0e41ad7e5273023b37` (tag `v0.5.0`, see [PORTING.md](../../../PORTING.md)).

## What Changes

- Add `Decider[C, S, E, R]`: an immutable value with `initial`, `decide`, `evolve` and
  `isTerminal`, and the operations `fold`, `foldFrom`, `decideFrom`, `mapCommand`, `mapEvent`,
  `mapRejection` and `combine`.
- Add `View[S, E]` with `initial`, `evolve`, `fold`, `foldFrom`, `mapEvent` and `combine`.
- Add `Reactor[E, C]` with `react`, `empty`, `combine`, `mapEvent` and `mapCommand`.
- `decide` gives `Either[R, Chunk[E]]`: a rejection, the events, or an empty `Chunk` for an accepted
  idempotent no-op.
- The source `Either[L, R]` type is not ported: the combinators use `scala.util.Either`.

Out of scope: `DeciderRunner`, `CommandOutcome`, projections, snapshots and the BDD testing kit.
They need the `EventStore` contract, and wave B ports them.

## Capabilities

### New Capabilities

- `decider-view-reactor`: the pure Decider, View and Reactor values, their folds and their
  combinators. Source capability: `openspec/specs/decider-view-reactor` at the pinned commit.

### Modified Capabilities

None.

## Tracking

- Bead: `eventing-scala-9gj.1.2` (wave A epic `eventing-scala-9gj.1`, campaign epic
  `eventing-scala-9gj`).

## Impact

- Module: `eventing-core` (`modules/core`), a cross project for the JVM, Scala.js and Scala Native.
- `eventing-core` stays pure: no I/O, no Kyo effect, and no runtime dependency other than
  `kyo-data` (`Chunk`, `Maybe`). This change does not depend on the types of
  `port-event-primitives`.
- `PORTING.md`: the row `decider-view-reactor` changes to `in progress`.
