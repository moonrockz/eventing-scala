# Spec Delta

## MODIFIED Requirements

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
