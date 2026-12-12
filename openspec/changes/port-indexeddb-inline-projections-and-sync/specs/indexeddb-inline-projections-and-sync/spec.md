## ADDED Requirements

### Requirement: Sequential declarative transactional inline projections during append
When `IndexedDbInlineProjection` handlers are registered and `append` commits a non-empty batch of new events, the system SHALL execute each handler sequentially in registration order inside the same `readwrite` `IDBTransaction` (`keysToRead` pre-fetch, pure synchronous `project(events, snapshot)` returning `Either[EventStoreError, Chunk[IdbProjectionOp]]`, then immediate writes) so later projections observe earlier writes and all writes commit or roll back atomically with the events.

#### Scenario: Inline read-model writes commit atomically and later projections observe earlier writes
- **WHEN** projection A updates key `"account-42"` in `"account_balances"` and projection B reads `"account-42"` from `"account_balances"` to write a derived summary in `"account_summaries"` during one `append`
- **THEN** projection B observes projection A's updated value inside the same transaction, and both read-model records commit atomically with the appended events

#### Scenario: Projection error or undeclared target store rolls back events and earlier projection writes
- **WHEN** projection A writes a record and projection B returns `Left(err: EventStoreError)` or emits an op targeting a store not declared in `IndexedDbConfig`
- **THEN** the `readwrite` transaction aborts, zero events and zero read-model writes persist, and `append` aborts with projection B's exact `EventStoreError` (or `EventStoreError.StorageError` for an undeclared store)

### Requirement: Exactly-once inline projection invocation across retries, conflicts, and empty batches
When `append` handles an idempotent retry of an already-committed `EventId` batch, a concurrency conflict, or an empty `events` batch, the system SHALL NOT invoke registered inline projection handlers or modify projection object stores, and newly added projections via `withInlineProjection` SHALL process only events committed after registration without mutating prior store handles.

#### Scenario: Idempotent append retry and empty batches skip inline projections
- **WHEN** batch `[e1, e2]` commits once (incrementing `"account_balances"` to `500`), the identical `append` is retried at its original `ExpectedVersion`, and an empty batch `Chunk.empty` is appended
- **THEN** neither call invokes any inline projection handler and `"account_balances"` remains `500`

### Requirement: Optional BroadcastChannel same-tab and cross-tab commit notifications
When `BroadcastChannelName` is configured and `append` commits a non-empty batch of new events, the system SHALL deliver a `CommitNotification` (`database`, `streamId`, optional `streamType`, `firstPosition`, `lastPosition`, `streamVersion`) after `tx.oncomplete` to both local subscribers on the same store and cross-tab `BroadcastChannel` subscribers, SHALL parse incoming messages as untrusted input filtering by `database`, and SHALL expose `isBroadcastAvailable`.

#### Scenario: Committed append wakes same-tab and cross-tab subscribers while filtering untrusted messages
- **WHEN** tab A commits a non-empty batch on database `"app-ledger"`, another tab posts a notification for `"other-db"` and a malformed payload on the same channel, and both tab A and tab B subscribe on `"app-ledger"`
- **THEN** both tab A and tab B receive the `"app-ledger"` `CommitNotification` after transaction commit, ignore `"other-db"` and malformed messages without error, and stop receiving after `unsubscribe`

#### Scenario: Failed, rolled-back, or idempotent appends publish zero notifications
- **WHEN** an `append` fails with `ConcurrencyConflict`, rolls back on inline projection error, or resolves as an idempotent retry
- **THEN** zero `CommitNotification` messages are delivered locally or posted to `BroadcastChannel`

### Requirement: Real Chromium Playwright browser verification
The repository SHALL provide an automated Playwright Chromium verification runner (`mise run test:indexeddb:browser`) that builds the Scala.js browser harness (`modules/indexeddb-browser-harness`) and verifies native browser `indexedDB` persistence across page reloads, sequential inline projection commits and rollbacks, two-tab `BroadcastChannel` wakeups, genuine concurrent cross-tab `ConcurrencyConflict`, and cross-tab `versionchange` shutdown.

#### Scenario: Real Chromium browser test verifies reload durability and two-tab sync
- **WHEN** `mise run test:indexeddb:browser` executes locally and in CI (`ci-ok`)
- **THEN** Chromium commits JSON/binary events and inline projections in page A, receives the `BroadcastChannel` notification in page B, observes cross-tab optimistic concurrency on conflicting appends, reloads page A to verify durable recovery from native browser `indexedDB`, triggers a `versionchange` upgrade closing page B with `IndexedDbCloseReason.VersionChange`, and exits with zero errors
