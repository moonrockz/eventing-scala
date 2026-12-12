# Design: `port-indexeddb-inline-projections-and-sync`

## Context

Completes Wave E by adding transactional sequential inline projections inside `append`,
post-commit same-tab and cross-tab `BroadcastChannel` wakeups, the 6 Gherkin acceptance scenarios
against `fake-indexeddb`, and automated real headless Chromium Playwright verification wired into
`ci-ok`.

## Architecture

### Sequential Declarative Inline Projections (`modules/indexeddb-core`)

1. **Immutable pipeline registration**:
   - `IndexedDbEngine.withInlineProjection(projection: IndexedDbInlineProjection): IndexedDbEngine[B]`
     returns a new `IndexedDbEngine[B]` with `projections :+ projection`, sharing `backend`,
     `config`, and `commitListeners` without mutating existing engines or derived `EventStore`
     handles.
   - `IndexedDbEngine.readProjection(store: ObjectStoreName, key: String): Maybe[IdbProjectionValue] < (Async & Abort[EventStoreError])`
     verifies the store is open and declared in `config.projectionStores`, then executes a single
     `ReadOnly` `Get` transaction.
2. **Transaction scope & sequential execution**:
   - `appendTxStores` includes `eventsStoreName` plus all declared `config.projectionStores` names
     whenever `projections.nonEmpty`.
   - Inside `append`'s `readwrite` transaction, ONLY after new events are written via `Put`,
     `runInlineProjections(index = 0, recordedEvents, finish)` runs recursively:
     - Calls `projection.keysToRead(recordedEvents)` and verifies every requested `key.store` is
       declared in `config.projectionStores` (aborting with `EventStoreError.StorageError` if not).
     - If `keys.nonEmpty`, issues one `Batch` of `IdbTxRequest.Get` requests and builds an
       immutable `IdbProjectionSnapshot` from the responses.
     - Calls `projection.project(recordedEvents, snapshot): Either[EventStoreError, Chunk[IdbProjectionOp]]`
       synchronously (no async suspension, no throwing). On `Left(err)`, returns
       `IdbTxStep.Abort(err)` so the entire `IDBTransaction` rolls back events and all prior
       projection writes atomically.
     - Validates every emitted `IdbProjectionOp.Put` / `Delete` targets a declared projection store
       (returning `IdbTxStep.Abort(StorageError(...))` if not).
     - Issues all writes in one `Batch` before recursing to `index + 1` so projection `index + 1`'s
       `Get` pre-fetch reads projection `index`'s newly written records inside the same transaction!
   - On `IdempotentRetry`, `EmptyBatch`, or any `Abort` (`ConcurrencyConflict`, `DuplicateEventId`,
     `InvalidStream`), inline projections are NOT invoked.

### Post-Commit Listeners & `BroadcastChannel` (`modules/indexeddb-core` & `modules/indexeddb`)

1. **Engine-level post-commit registry (`modules/indexeddb-core`)**:
   - `CommitListenerRegistry` backed by Kyo `AtomicRef[CommitListenerState]` (immutable
     `Chunk[ListenerEntry]` with monotonic `Long` IDs — zero `var`).
   - `IndexedDbEngine.onCommit(listener: CommitNotification => Unit): (Unit < Sync) < Sync`
     (returning an idempotent unsubscribe effect, or `IdbSubscription` handle) fires strictly AFTER
     `backend.runTx` completes with `AppendOutcome.Committed(result, notification)`.
   - Never fires on `IdempotentRetry`, `EmptyBatch`, or any aborted transaction.
   - Exceptions thrown by an individual user callback are caught/isolated? Wait: in Scala functional
     core, callbacks are pure `CommitNotification => Unit`; on `BroadcastNotifier` (JS shell), wrap
     `onmessage` / `postMessage` / `close` boundary calls defensively so untrusted channel errors
     never crash the browser event loop.
2. **Browser `BroadcastNotifier` (`modules/indexeddb`)**:
   - Minimal private `scala.scalajs.js` facade for `globalThis.BroadcastChannel` (zero external
     DOM library).
   - Opens `new BroadcastChannel(name)` only when `config.broadcastChannel` is `Present(name)` and
     `js.typeOf(js.Dynamic.global.BroadcastChannel) == "function"`.
   - Calls `ch.unref()` when present (Node.js `BroadcastChannel`) so Node test processes exit
     cleanly without hanging the event loop.
   - Incoming `onmessage`: accepts only string `event.data`, parses via
     `CommitNotification.parseUntrusted`, ignores malformed messages and messages whose `database != config.database`, and delivers matching notifications to active subscribers.
   - `publish(notification)`: delivers to local same-tab subscribers first, then posts
     `notification.toJsonString` to `BroadcastChannel` (note: per W3C spec, `BroadcastChannel`
     does not echo `postMessage` back to the sending channel instance, so local delivery +
     `postMessage` guarantees each tab receives each commit notification exactly once).
   - External close hook: `IndexedDbStore.open` passes `onExternalClose` to `BrowserIdbBackend.open`
     so `versionchange` or `Abnormal` close immediately closes `BroadcastNotifier` and marks
     `isBroadcastAvailable` as `false`.
   - `IndexedDbStore.withInlineProjection` shares the same `BroadcastNotifier` and
     `CommitListenerRegistry` while returning a new immutable `IndexedDbStore`.

### Real Chromium Playwright Verification (`modules/indexeddb-browser-harness` + `project/IndexedDbBrowserPlugin.scala`)

- **`modules/indexeddb-browser-harness`**:
  - Private (`publish / skip := true`), unaggregated JS-only ESModule sbt project
    (`ModuleKind.ESModule`, `fastLinkJS`) depending on `indexeddb`.
  - Explicitly formatted, checked (`scalafmtCheckAll`, `checkKyoDependencies`), and compiled in
    `mise run format`, `mise run lint:scala`, and `mise run build` (matching the unaggregated
    `modules/postgres-it` pattern in `PORTING.md`).
  - Exports `globalThis.__eventingHarness` with async JS-Promise entrypoints matching MoonBit's
    6-phase Chromium E2E flow:
    1. Tab B opens store and subscribes on `BroadcastChannel`.
    2. Tab A writes JSON + binary events with sequential inline projections A & B, verifies atomic
       rollback on projection B cap error, saves checkpoint + binary snapshot, closes.
    3. Tab B verifies receipt of exactly 1 cross-tab `CommitNotification`.
    4. Tab A & Tab B run a genuine concurrent `Promise.all` race at `Exact(2)` -> exactly one wins,
       one gets `ConcurrencyConflict`.
    5. Tab A reloads the browser page (`pageA.reload()`) and verifies native Chromium `indexedDB`
       durability across reload (3 events, binary bytes, metadata, winning race event, checkpoint,
       snapshot, both inline projections).
    6. Tab A opens schema version 2 while Tab B holds version 1 -> Tab B closes automatically with
       `IndexedDbCloseReason.VersionChange` and `isBroadcastAvailable == false`.
- **`project/IndexedDbBrowserPlugin.scala`** (`CODING_STANDARDS.md` §5 — automation in Scala):
  - Defines sbt command `testIndexedDbBrowser` (accepting `"--require-browser=..."` so warm sbt
    servers never read stale env vars, mirroring `PostgresDockerPlugin.scala`).
  - Runs `indexeddbBrowserHarness/Compile/fastLinkJS`, locates the generated ESM `main.js`, checks
    Playwright + Chromium availability (clean `SKIP` when Chromium is unavailable and
    `EVENTING_REQUIRE_BROWSER != true`; hard failure when `EVENTING_REQUIRE_BROWSER=true`), and
    invokes `node modules/indexeddb-browser-harness/playwright/run-playwright.mjs <bundlePath>`
    propagating stdout/stderr and exit code cleanly.
- **CI & Mise**:
  - Pin `"playwright": "1.64.1"` in root `package.json` / `package-lock.json` (matches the local
    Chromium cache and `moonrockz/eventing`).
  - Add `[tasks."test:indexeddb:browser"]` in `.config/mise/config.toml`.
  - Add `test-indexeddb-browser` job to `.github/workflows/ci.yml` installing Chromium
    (`npx playwright install --with-deps chromium`), setting `EVENTING_REQUIRE_BROWSER: 'true'`,
    running `mise run test:indexeddb:browser`, and adding `test-indexeddb-browser` to `needs` of
    `ci-ok`.

## Differences from the Source

| Area | MoonBit `v0.5.0` (`1b9a565a`) | Scala 3 + Kyo (`eventing-scala`) | Label |
| --- | --- | --- | --- |
| Inline projection error signature | `fn project(...) -> ReadOnlyArray[IdbProjectionOp] raise EventStoreError` | `def project(events: Chunk[StoredEvent[Payload]], snapshot: IdbProjectionSnapshot): Either[EventStoreError, Chunk[IdbProjectionOp]]` | `Owner` — total pure function returning `Either` per `CODING_STANDARDS.md` §1 |
| Functional inline projection constructor | Struct `IndexedDbInlineProjectionFn(keys_to_read~, project~)` | Companion factory `IndexedDbInlineProjection(keysToRead = ..., project = ...)` returning an `IndexedDbInlineProjection` | `Call` — idiomatic Scala 3 factory with default `keysToRead = _ => Chunk.empty` |
| Subscription & listener effects | Synchronous `subscribe(...) -> IdbSubscription`, `unsubscribe() -> Unit`, `is_broadcast_available() -> Bool` | Kyo `Sync`-effectful `subscribe(...): IdbSubscription < Sync`, `unsubscribe: Unit < Sync`, `isBroadcastAvailable: Boolean < Sync` (backed by `AtomicRef`) | `Call` — pure Kyo effect tracking without hidden mutable state |
| Browser harness build & runner | MoonBit `scripts/test-indexeddb-browser.mbtx` + `apps/site/node_modules/playwright` | Scala sbt plugin `project/IndexedDbBrowserPlugin.scala` (`testIndexedDbBrowser`) + root `package.json` `"playwright": "1.64.1"` + minimal `run-playwright.mjs` | `Owner` — matches `CODING_STANDARDS.md` §5 (Scala automation) and repo `package.json` layout |
| Unaggregated browser harness module | `tests/indexeddb-browser-harness/` | `modules/indexeddb-browser-harness` (unaggregated from `root`, explicitly formatted/checked/compiled in `mise run format`/`lint`/`build`) | `Call` — keeps default `mise run check` independent of Chromium binaries while still strictly compiling & linting the harness |

## Risks & Mitigations

- **Scala.js ESModule bundle loading in Chromium**: `ModuleKind.ESModule` emitted by Scala.js 1.x
  must have zero Node-only imports (`require`, `node:fs`, `process`) so Chromium loads `/harness.js`
  cleanly as native ES module. Mitigation: `modules/indexeddb` and `modules/indexeddb-browser-harness`
  contain zero Node.js imports (only `fake-indexeddb` in `modules/indexeddb/src/test/` uses Node
  `require`), and `run-playwright.mjs` asserts `consoleErrors.length === 0`.
- **Node `BroadcastChannel` handle keeping `sbt indexeddbJS/testFull` alive**: Mitigation: call
  `ch.unref()` when `js.typeOf(ch.unref) == "function"`, and close all stores via `Scope` /
  explicit `close` in every test.
- **Playwright Chromium install time in CI**: Mitigation: cache `~/.cache/ms-playwright` in
  `.github/workflows/ci.yml`'s `test-indexeddb-browser` job keyed on `package-lock.json`.
