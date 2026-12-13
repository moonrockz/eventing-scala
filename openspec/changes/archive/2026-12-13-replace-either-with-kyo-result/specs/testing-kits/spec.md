# Spec Delta

## MODIFIED Requirements

### Requirement: Pure BDD Given-When-Then Decider specification kit
The system SHALL provide a pure Given-When-Then specification kit (`Given` -> `when` -> `thenEvents`, `thenNoEvents`, `thenRejected`) in `eventing-testkit` with no Kyo effects and no side effects that executes any `Decider[C, S, E, R]` purely and exposes inspectable outcomes usable with `kyo-test` assertions.

#### Scenario: then_events succeeds when emitted events match expected sequence
- **WHEN** a test runs `Given(decider, history).when(command).thenEvents(expected)` and `decide` emits events equal to `expected`
- **THEN** the specification returns `Result.Success(result)` without error

#### Scenario: then_no_events distinguishes accepted no-op from rejection
- **WHEN** a test calls `thenNoEvents` after a command returns `Result.Success(Chunk.empty)`
- **THEN** the specification returns `Result.Success(result)`, whereas returning `Result.Failure(rejection)` or non-empty `Result.Success(events)` returns `Result.Failure(BddAssertionError)` with a diagnostic mismatch error

#### Scenario: then_rejected verifies exact typed domain rejection
- **WHEN** a test calls `thenRejected(expectedRejection)` after `decide` returns `Result.Failure(actual)`
- **THEN** the specification returns `Result.Success(result)` only when `actual == expectedRejection` and returns `Result.Failure(BddAssertionError)` carrying both expected and actual outcomes otherwise
