# indexeddb-inline-projections-and-sync Specification

## Purpose

Define sequential transactional inline projections inside IndexedDB `append`, post-commit `CommitListenerRegistry` subscriptions, optional `BroadcastChannel` cross-tab wakeups with untrusted message filtering, and real headless Chromium Playwright end-to-end verification.

## Requirements

### Requirement: Sequential declarative transactional inline projections during append
When `IndexedDbInlineProjection` handlers are registered and `append` commits a non-empty batch of new events, the system SHALL run each handler sequentially inside the same `readwrite` transaction (`keysToRead` pre-fetch, synchronous `project` returning `Result[EventStoreError, Chunk[IdbProjectionOp]]`, then immediate `Put`/`Delete` writes) so later projections observe earlier mutations and all writes commit or roll back atomically.

#### Scenario: Inline read-model writes commit atomically and later projections observe earlier Put and Delete mutations
- **WHEN** projection A updates key `"account-42"` and deletes key `"obsolete-key"` in `"account_balances"` and projection B reads both keys from `"account_balances"` to write a derived summary in `"account_summaries"` during one `append`
- **THEN** projection B observes projection A's updated value and observes `"obsolete-key"` as absent inside the same transaction, and all read-model mutations commit atomically with the appended events

#### Scenario: Projection error or undeclared target store rolls back events and earlier projection writes
- **WHEN** projection A writes a record and projection B returns `Result.Failure(err: EventStoreError)` (including non-`StorageError` variants such as `InvalidStream`), returns `Result.Panic(cause)` (normalized into `EventStoreError.StorageError` for W3C IndexedDB callback parity), or emits an undeclared `keysToRead`, `Put`, or `Delete`
- **THEN** the `readwrite` transaction aborts, zero events and zero read-model writes persist, and `append` aborts with projection B's exact `EventStoreError` (or `EventStoreError.StorageError` for a panic or an undeclared store)

### Requirement: Exactly-once inline projection invocation across retries, conflicts, and empty batches
When `append` handles an idempotent retry of an already-committed `EventId` batch, a concurrency conflict, or an empty `events` batch, the system SHALL NOT invoke registered inline projection handlers or modify projection object stores, and newly added projections via `withInlineProjection` SHALL process only events committed after registration without mutating prior store handles.

#### Scenario: Idempotent append retry, conflict, and empty batches skip inline projections
- **WHEN** batch `[e1, e2]` commits once (incrementing `"account_balances"` to `500`), then the identical `append` is retried, a stale conflicting `append` fails, and an empty batch `Chunk.empty` is appended
- **THEN** none of the three follow-up calls invokes `keysToRead` or `project`, and `"account_balances"` remains `500`

### Requirement: Optional BroadcastChannel same-tab and cross-tab commit notifications
When `BroadcastChannelName` is configured and `append` commits new events, the system SHALL deliver a `CommitNotification` after `tx.oncomplete` to each active local subscriber (`CommitNotification => Unit < Sync`) with reentrant unsubscribe and per-callback nonfatal isolation, SHALL post best-effort on `BroadcastChannel` to other open handles, SHALL filter untrusted messages by `database`, and SHALL expose `isBroadcastAvailable`.

#### Scenario: Committed append delivers per active subscription, isolates callback failures, and filters untrusted messages
- **WHEN** store A commits a new batch on `"app-ledger"` with listeners A (which unsubscribes B and throws) and C registered, a second handle on `"app-ledger"` and a remote tab also subscribe, and untrusted malformed or `"other-db"` messages arrive on the channel
- **THEN** the append succeeds, listener B is skipped after A unsubscribes it, listener C runs, the other handles receive the valid `"app-ledger"` `CommitNotification`, malformed and `"other-db"` messages are ignored, and unsubscribed listeners stop receiving

#### Scenario: Failed, rolled-back, or idempotent appends publish zero notifications
- **WHEN** an `append` fails with `ConcurrencyConflict`, rolls back on inline projection error, or resolves as an idempotent retry
- **THEN** zero `CommitNotification` messages are delivered locally or posted to `BroadcastChannel`

### Requirement: Real Chromium Playwright browser verification
The repository SHALL provide a Scala-orchestrated Playwright Chromium runner (`mise run test:indexeddb:browser`) that links and imports the Scala.js ES module harness (`modules/indexeddb-browser-harness`), proves writer-lock overlap in a two-tab `ConcurrencyConflict` race, verifies reload durability, MoonBit/Scala schema interoperability, inline projections, `BroadcastChannel` sync, and `versionchange` shutdown, and runs in CI (`ci-ok`).

#### Scenario: Real Chromium browser test verifies reload durability, proven concurrent overlap, and two-tab sync
- **WHEN** `mise run test:indexeddb:browser` executes locally and in CI (`ci-ok`) with `EVENTING_REQUIRE_BROWSER=true`
- **THEN** Chromium imports `/harness.js` with zero console/page errors, commits JSON/binary events and inline projections in page A, receives the `BroadcastChannel` notification in page B, proves simultaneous in-flight overlap behind a writer lock in the two-tab `Exact(2)` race, reloads page A to verify durable recovery and MoonBit v0.5.0 schema interoperability, triggers a `versionchange` upgrade closing page B with `IndexedDbCloseReason.VersionChange`, and exits with zero errors
