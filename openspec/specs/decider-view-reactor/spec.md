# decider-view-reactor Specification

## Purpose

Defines the pure Decider, View and Reactor values of `eventing-core` and their combinators, with
which a user models commands, state transitions, read-side folds and reactions without I/O. Ported
from `decider-view-reactor` of moonrockz/eventing at the commit pinned in `PORTING.md`.

## Requirements

### Requirement: Pure value-first Decider primitive
The system SHALL provide an immutable `Decider[C, S, E, R]` made of `initial: S`, `decide: (C, S) => Result[R, Chunk[E]]`, `evolve: (S, E) => S` and `isTerminal: S => Boolean` (false for each state when the caller gives none), which does no I/O and gives immutable event sequences.

#### Scenario: Decider accepts a command and emits events
- **WHEN** `decide(command, state)` evaluates a valid business command against the current state
- **THEN** it returns `Result.Success(events)` as an immutable `Chunk[E]`, and the input state does not change

#### Scenario: Decider rejects an invalid command with a domain rejection
- **WHEN** `decide(command, state)` breaks a domain invariant
- **THEN** it returns `Result.Failure(rejection)` with the typed domain rejection `R`, and gives no events

#### Scenario: Decider reports terminal state
- **WHEN** `isTerminal(state)` is evaluated on a state
- **THEN** it returns `true` for a state whose lifecycle has ended, and `false` otherwise

### Requirement: Accepted idempotent no-op outcome
When a `Decider` accepts a command that needs no state change, `decide` SHALL return `Result.Success(Chunk.empty)` as an accepted idempotent no-op, not a rejection.

#### Scenario: Idempotent command produces empty event list
- **WHEN** a command for a state transition that already occurred is decided against a prior state, for example a close command for an account that is already closed
- **THEN** the Decider accepts the command, `decide` returns `Result.Success(Chunk.empty)`, and `foldFrom(priorState, events)` gives a state equal to the prior state

### Requirement: Deterministic Decider folding and decision from history
The system SHALL provide `fold`, `foldFrom` and `decideFrom` on `Decider[C, S, E, R]`, which fold events from left to right with `evolve` (from `initial`, or from a given state) and evaluate a command against the result.

#### Scenario: Folding an empty event history returns initial state
- **WHEN** `decider.fold(Chunk.empty)` is evaluated
- **THEN** the result equals `decider.initial`

#### Scenario: Folding concatenated histories is associative
- **WHEN** `decider.fold(xs ++ ys)` is compared with `decider.foldFrom(decider.fold(xs), ys)`
- **THEN** both give equal states

#### Scenario: Deciding from history evaluates against folded state
- **WHEN** `decider.decideFrom(history, command)` is called
- **THEN** it returns a result equal to `decider.decide(command, decider.fold(history))`

### Requirement: Decider mapping and combination combinators
The system SHALL provide `mapCommand`, `mapEvent`, `mapRejection` and `combine` on `Decider`, which change or compose Deciders, keep them pure, keep the terminal check, and obey the functor laws.

#### Scenario: Mapping with identity preserves Decider behavior
- **WHEN** `mapCommand` or `mapRejection` is applied with the identity function, or `mapEvent` is applied with the identity function and `e => Maybe.Present(e)`
- **THEN** the new `Decider` gives the same folded states and decision results as the original

#### Scenario: Mapping composes
- **WHEN** a `Decider` is mapped with `f` and then with `g`
- **THEN** the result gives the same folded states and decision results as one map with the composition of `f` and `g`

#### Scenario: Mapping events ignores outer events that do not map back
- **WHEN** a `Decider` mapped with `mapEvent(toOuter, fromOuter)` evolves with an outer event for which `fromOuter` gives no inner event
- **THEN** the state does not change

#### Scenario: Combining two Deciders routes commands and evolves product state
- **WHEN** two deciders `d1` and `d2` are composed with `combine`
- **THEN** a `Left` command decides only against the state of `d1`, gives the events of `d1` tagged `Left` or its rejection tagged `Left`, and a `Left` event evolves only the state of `d1`; a `Right` command and a `Right` event do the same for `d2`; an accepted empty result of either side stays an accepted empty result; and `isTerminal` is true exactly when both states are terminal

### Requirement: Pure View primitive and combination
The system SHALL provide an immutable `View[S, E]` made of `initial: S` and `evolve: (S, E) => S`, with `fold`, `foldFrom`, `mapEvent` and `combine`, to build read-side state with no commands and no side effects.

#### Scenario: View folds events deterministically
- **WHEN** `view.fold(events)` runs over an ordered sequence of events
- **THEN** it starts from `view.initial` and applies `view.evolve` in the order of the events

#### Scenario: Combining two Views folds both read models in one pass
- **WHEN** two views `v1` and `v2` are composed with `combine` and folded over a sequence of events
- **THEN** the combined state equals `(v1.fold(events), v2.fold(events))`

#### Scenario: Mapping View events obeys the functor laws
- **WHEN** a `View` is mapped with `mapEvent` and a function that gives the inner event for each outer event, or with the composition of two such functions
- **THEN** the identity map gives the same folds as the original, and two maps give the same folds as one map with the composed function

### Requirement: Pure Reactor primitive
The system SHALL provide an immutable `Reactor[E, C]` made of `react: E => Chunk[C]`, with `empty`, `combine`, `mapEvent` and `mapCommand`, which gives zero or more follow-up commands for an observed event, with no I/O and no change to a stream.

#### Scenario: Reactor emits zero or more follow-up commands for an event
- **WHEN** `reactor.react(event)` evaluates a domain event
- **THEN** it returns an immutable `Chunk[C]` with each follow-up command for that event, or an empty `Chunk` when no reaction applies

#### Scenario: Combining two Reactors concatenates emitted commands
- **WHEN** two reactors `r1` and `r2` are composed with `combine`
- **THEN** a reaction to an event returns each command of `r1` and then each command of `r2`

#### Scenario: Reactors form a monoid
- **WHEN** reactors are combined with `combine` and `empty`
- **THEN** `empty` is a left and a right identity, and `combine` is associative, for each event
