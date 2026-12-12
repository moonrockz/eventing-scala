# Tasks: `port-indexeddb-inline-projections-and-sync`

Bead: eventing-scala-9gj.7.3

## 1. Sequential inline projections and post-commit listeners (`modules/indexeddb-core`)

- [ ] 1.1 Extend `IndexedDbEngine` in `modules/indexeddb-core` with `withInlineProjection`, `readProjection`, `onCommit` (backed by immutable `AtomicRef[CommitListenerState]`), and sequential `runInlineProjections` inside `append`'s `readwrite` transaction (validating declared stores for both `keysToRead` and emitted `Put`/`Delete`, skipping retries/conflicts/empty batches, and firing `onCommit` only after `Committed`).
- [ ] 1.2 Port inline projection, atomic rollback, undeclared-store failure, idempotent-retry skip, empty-batch skip, handle immutability, and `onCommit` unit tests in `modules/indexeddb-core/src/test/scala/`.

## 2. `BroadcastChannel` pub/sub and `IndexedDbStore` integration (`modules/indexeddb`)

- [ ] 2.1 Implement `BroadcastNotifier.scala` and `IdbSubscription` in `modules/indexeddb` (minimal W3C `BroadcastChannel` facade, `ch.unref()` for Node test exit safety, untrusted `CommitNotification.parseUntrusted` + database filter, same-tab + cross-tab delivery, idempotent `unsubscribe`, close on explicit or external `versionchange`/`Abnormal` close).
- [ ] 2.2 Wire `BroadcastNotifier`, `subscribe`, `isBroadcastAvailable`, `withInlineProjection`, and `readProjection` into `IndexedDbStore.scala`.
- [ ] 2.3 Port all 6 Gherkin acceptance scenarios in `modules/indexeddb/src/test/scala/moonrockz/eventing/indexeddb/IndexedDbAcceptanceTest.scala` against `fake-indexeddb` (reopen durability, all 7 open guards, sequential inline projections + rollback, idempotent retry + empty batch skip, BroadcastChannel same-tab/cross-tab + untrusted filtering, explicit + `VersionChange` close lifecycle).

## 3. Real headless Chromium Playwright browser verification

- [ ] 3.1 Add private unaggregated JS ESModule `modules/indexeddb-browser-harness` in `build.sbt` (wired into `mise run format`, `lint:scala`, and `build`), implementing `IndexedDbBrowserHarness.scala` (`@JSExportTopLevel` `globalThis.__eventingHarness` covering all 6 browser E2E phases) and `modules/indexeddb-browser-harness/playwright/run-playwright.mjs`.
- [ ] 3.2 Pin `"playwright": "1.64.1"` in `package.json` / `package-lock.json`, implement `project/IndexedDbBrowserPlugin.scala` (`testIndexedDbBrowser` sbt command with `--require-browser` gate), add `mise run test:indexeddb:browser` in `.config/mise/config.toml`, and add `test-indexeddb-browser` (with `EVENTING_REQUIRE_BROWSER: 'true'` and Playwright cache) to `.github/workflows/ci.yml` (`needs` of `ci-ok`).
- [ ] 3.3 Run `mise run test:indexeddb:browser` locally against real headless Chromium and verify all 6 phases pass with zero console/page errors, plus verify `EVENTING_REQUIRE_BROWSER=true` and missing-browser gating.
- [ ] 3.4 Run Code Review on Change 3, fix all findings, merge into `campaign/wave-e-indexeddb`, archive all 3 Wave E OpenSpec changes, update `PORTING.md` and `README.md`, and run `Strict` (`mise run check` + `mise run test:indexeddb:browser`).
