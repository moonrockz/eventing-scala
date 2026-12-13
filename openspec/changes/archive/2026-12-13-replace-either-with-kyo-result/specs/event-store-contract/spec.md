# Spec Delta

## MODIFIED Requirements

### Requirement: DeciderRunner command execution and conflict retry
The system SHALL provide a `DeciderRunner` that loads stream history (optionally starting from a `Snapshot` and folding only tail events after the snapshot version), applies upcasters and `EventCodec`, folds state, evaluates `Decider.decide`, appends emitted events using optimistic concurrency and explicit `IdGenerator` identifiers, and retries on `EventStoreError.ConcurrencyConflict` up to a validated `RetryPolicy`.

#### Scenario: Accepted idempotent no-op skips store append
- **WHEN** `Decider.decide` returns `Result.Success(Chunk.empty)` during `DeciderRunner.execute`
- **THEN** `DeciderRunner` returns `CommandOutcome.NoOp(state)` and does not call `EventStore.append`

#### Scenario: Domain rejection skips store append
- **WHEN** `Decider.decide` returns `Result.Failure(rejection)` during `DeciderRunner.execute`
- **THEN** `DeciderRunner` returns `CommandOutcome.Rejected(rejection)` and leaves the event store unchanged

#### Scenario: Concurrency conflict retries up to configured limit
- **WHEN** `EventStore.append` aborts with `EventStoreError.ConcurrencyConflict` on the first attempt and `RetryPolicy` allows retries
- **THEN** `DeciderRunner` reloads the latest stream events, re-runs `decide`, and succeeds if the retry appends cleanly or aborts with `EventStoreError.ConcurrencyConflict` once retries are exhausted

#### Scenario: Snapshot accelerates reload without changing folded state
- **WHEN** a `Snapshot` exists at version `5` and the stream holds events `1..8`
- **THEN** `DeciderRunner` loads the snapshot and reads only events `6..8` to produce the exact state equivalent to folding events `1..8` from `initialState`
