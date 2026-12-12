# Proposal: Port `indexeddb-inline-projections-and-sync` to `eventing-indexeddb-core`, `eventing-indexeddb`, and Chromium Playwright verification

## Why

To complete Wave E parity with `moonrockz/eventing` `v0.5.0`
(`1b9a565a75929469951b1a0e41ad7e5273023b37`), `eventing-indexeddb` needs:
1. Sequential declarative transactional inline projections running inside the same `readwrite`
   `IDBTransaction` as `append` (observing earlier projection `Put` and `Delete` writes, rolling
   back atomically on error or undeclared target store while preserving non-`StorageError`
   failures, and skipping idempotent retries, conflicts, and empty batches).
2. Optional `BroadcastChannel` per-active-subscription local and cross-tab post-commit
   notifications (`CommitNotification => Unit < Sync` callbacks supporting reentrant unsubscribe
   and per-callback nonfatal exception isolation, delivered strictly after `tx.oncomplete`,
   untrusted message parsing and database filtering, idempotent `IdbSubscription.unsubscribe`, and
   `isBroadcastAvailable`).
3. All 6 Gherkin acceptance scenarios (`IndexedDbAcceptanceTest`) against `fake-indexeddb`, plus an
   automated real headless Chromium Playwright verification suite (`mise run test:indexeddb:browser`)
   with Scala-owned HTTP/assertion orchestration (`project/IndexedDbBrowserPlugin.scala`), writer-lock
   overlap proof for two-tab concurrency, bidirectional MoonBit/Scala fixture checks, and CI
   enforcement (`test-indexeddb-browser` in `ci-ok`).

## What Changes

- Port all 4 source requirements of `indexeddb-inline-projections-and-sync` from `moonrockz/eventing`
  `v0.5.0` (`1b9a565a`):
  1. Sequential declarative transactional inline projections (`withInlineProjection`,
     `readProjection`, `IndexedDbInlineProjection`, `IdbProjectionKey`, `IdbProjectionSnapshot`,
     `IdbProjectionOp.Put`/`Delete`) executing inside the `append` `readwrite` transaction in
     registration order.
  2. Exactly-once inline projection invocation across retries, conflicts, and empty batches, plus
     immutable handle isolation (`withInlineProjection` returns a new handle without mutating
     existing handles).
  3. Optional `BroadcastChannel` per-active-subscription local and cross-tab `CommitNotification`
     delivery (`BroadcastNotifier`, `IdbSubscription`, `IndexedDbStore.subscribe`,
     `isBroadcastAvailable`, `IndexedDbEngine.onCommit`) using `CommitNotification => Unit < Sync`
     with snapshotted active-membership checks and per-callback nonfatal failure isolation,
     delivering strictly after `tx.oncomplete` and closing cleanly on explicit `close` or external
     `versionchange`/`Abnormal` close.
  4. Real headless Chromium Playwright browser verification: private unaggregated Scala.js ESModule
     harness (`modules/indexeddb-browser-harness` exporting named `createEventingHarness`), Scala
     sbt plugin (`project/IndexedDbBrowserPlugin.scala`, owning `fastLinkJS`, local HTTP server,
     HTML module bootstrap importing `createEventingHarness` onto `globalThis.__eventingHarness`,
     missing-browser skip/fail gate, and structured assertion verification per
     `CODING_STANDARDS.md` §5), minimal Node Playwright binding glue
     (`modules/indexeddb-browser-harness/playwright/run-playwright.mjs`), pinned
     `"playwright": "1.64.1"` in `package.json`, `mise run test:indexeddb:browser`, and CI job
     `test-indexeddb-browser` added to `needs` of `ci-ok`.
- Port all 6 Gherkin acceptance scenarios in
  `modules/indexeddb/src/test/scala/moonrockz/eventing/indexeddb/IndexedDbAcceptanceTest.scala`
  against `fake-indexeddb`.
- Keep `modules/core` (`eventing-core`) untouched.

## Capabilities

### New Capabilities

- `indexeddb-inline-projections-and-sync`: Sequential declarative transactional inline projections,
  exactly-once invocation semantics, optional `BroadcastChannel` per-subscription commit
  notifications with reentrant unsubscribe and error isolation, and automated real Chromium
  Playwright browser E2E verification.

### Modified Capabilities

None.

## Out of Scope

- Changes to `modules/core`, `modules/jsonl`, `modules/sqlite`, or `modules/postgres`.
- Cross-repo `contracts/` golden vector wiring (scheduled separately once `moonrockz/eventing`
  publishes `contracts/jsonl/v1/`).

## Impact

- Extends `IndexedDbEngine.scala` (`modules/indexeddb-core`) with sequential inline projections,
  `withInlineProjection`, `readProjection`, and post-commit `onCommit` listener registry.
- Adds `BroadcastNotifier.scala` and wires `subscribe`, `isBroadcastAvailable`,
  `withInlineProjection`, and `readProjection` in `IndexedDbStore.scala` (`modules/indexeddb`).
- Adds `modules/indexeddb-browser-harness` (private ESModule, unaggregated from `root` like
  `modules/postgres-it`), `project/IndexedDbBrowserPlugin.scala`, `"playwright": "1.64.1"` in
  `package.json`, `mise run test:indexeddb:browser`, and `test-indexeddb-browser` job in
  `.github/workflows/ci.yml` (`ci-ok`).
- Updates `PORTING.md` and `README.md` upon Wave E completion.
