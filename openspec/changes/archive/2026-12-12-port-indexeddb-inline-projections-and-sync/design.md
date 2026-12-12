# Design: `port-indexeddb-inline-projections-and-sync`

## Context

Completes Wave E by adding transactional sequential inline projections inside `append`,
post-commit local and cross-tab `BroadcastChannel` wakeups with safe Kyo callback execution, all 6
Gherkin acceptance scenarios against `fake-indexeddb`, and automated real headless Chromium
Playwright verification wired into `ci-ok`.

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
   - Inside `append`'s `readwrite` transaction, ONLY after new events are inserted via `Add`,
     `runInlineProjections(index = 0, recordedEvents, finish)` runs recursively inside synchronous
     `IDBRequest.onsuccess` callbacks (resuming Kyo only on `tx.oncomplete` / `tx.onabort`):
     - Calls `projection.keysToRead(recordedEvents)` and verifies every requested `key.store` is
       declared in `config.projectionStores` (aborting with `EventStoreError.StorageError` if not).
     - If `keys.nonEmpty`, issues one sequential `Batch` of `IdbTxRequest.Get` requests and builds
       an immutable `IdbProjectionSnapshot` from the responses.
     - Calls `projection.project(recordedEvents, snapshot): Either[EventStoreError, Chunk[IdbProjectionOp]]`
       synchronously (no async suspension, no throwing). On `Left(err)`, returns
       `IdbTxStep.Abort(err)` so the entire `IDBTransaction` rolls back events and all prior
       projection writes atomically while preserving the projection's exact `EventStoreError`
       (including non-`StorageError` variants such as `InvalidStream`).
     - Validates every emitted `IdbProjectionOp.Put` / `Delete` targets a declared projection store
       (returning `IdbTxStep.Abort(StorageError(...))` if not).
     - Canonicalizes JSON `IdbProjectionValue.Json` values via `IdbJsonCodec` before writing.
     - Issues all writes in one sequential `Batch` before recursing to `index + 1` so projection
       `index + 1`'s `Get` pre-fetch observes both projection `index`'s `Put` values and `Delete`
       removals inside the same transaction.
   - On `IdempotentRetry`, `EmptyBatch`, or any `Abort` (`ConcurrencyConflict`, `DuplicateEventId`,
     `InvalidStream`), inline projections are NOT invoked.

### Post-Commit Listeners & `BroadcastChannel` (`modules/indexeddb-core` & `modules/indexeddb`)

1. **Engine-level post-commit registry (`modules/indexeddb-core`)**:
   - `CommitListenerRegistry` backed by Kyo `AtomicRef[CommitListenerState]` (immutable
     `Chunk[ListenerEntry]` with monotonic `Long` IDs — zero `var`, zero `AllowUnsafe`).
   - Listener signature: `CommitNotification => Unit < Sync`, allowing callbacks to execute
     `IdbSubscription.unsubscribe: Unit < Sync` during dispatch.
   - `IndexedDbEngine.onCommit(listener: CommitNotification => Unit < Sync): IdbSubscription < Sync`
     registers an active listener and fires strictly AFTER `backend.runTx` completes with
     `AppendOutcome.Committed(result, notification)`. Never fires on `IdempotentRetry`,
     `EmptyBatch`, or any aborted transaction.
   - **Snapshotted membership & per-callback nonfatal isolation**:
     - `dispatch(notification: CommitNotification): Unit < Sync` snapshots the current registered
       listener IDs in registration order.
     - Before invoking each snapshotted ID, it rechecks current active membership in `AtomicRef`
       so a listener unsubscribed by an earlier callback during the same dispatch is skipped.
     - Each individual listener invocation runs inside isolated nonfatal failure capture
       (`Abort.run` / `NonFatal` catch). A failing listener cannot change the committed
       `AppendResult`, skip subsequent listeners, prevent `BroadcastChannel.postMessage`, or crash
       the Node/browser event loop.
2. **Browser `BroadcastNotifier` (`modules/indexeddb`)**:
   - Minimal private `scala.scalajs.js` facade for `globalThis.BroadcastChannel` (zero external
     DOM library).
   - Opens `new BroadcastChannel(name)` only when `config.broadcastChannel` is `Present(name)` and
     `js.typeOf(js.Dynamic.global.BroadcastChannel) == "function"`.
   - Calls `ch.unref()` when `js.typeOf(ch.unref) == "function"` (Node.js `BroadcastChannel`) so
     `sbt indexeddb/testFull` exits cleanly without hanging the Node event loop.
   - **Per-active-subscription delivery semantics**:
     - Per W3C HTML Web Messaging, `BroadcastChannel.postMessage` delivers to all OTHER open
       `BroadcastChannel` instances on the same origin and channel name (including another open
       `IndexedDbStore` handle in the same page or a handle in another tab), and never echoes back
       to the sending channel instance.
     - `publish(notification): Unit < Sync` delivers once locally to each active subscriber on the
       publishing store's `CommitListenerRegistry`, then performs a best-effort `ch.postMessage(
       notification.toJsonString)` (catching any post error defensively so closed/unavailable
       channels never fail the committed append).
     - Incoming `onmessage`: accepts only string `event.data`, parses via
       `CommitNotification.parseUntrusted` (preserving exact wire fields `database`, `stream_id`,
       `stream_type`, `first_position`, `last_position`, `stream_version` with decimal-string
       coordinates), drops malformed/invalid-coordinate/other-database messages silently, and
       invokes `registry.dispatch(notification)` inside an isolated handler so callback faults
       never escape into Node or Chromium `onmessage`.
   - External close hook: `IndexedDbStore.open` / `scoped` passes `onExternalClose` to
     `BrowserIdbBackend.open` so explicit `close`, `versionchange`, or `Abnormal` close immediately
     closes `BroadcastNotifier` and marks `isBroadcastAvailable` as `false`.
   - `IndexedDbStore.withInlineProjection` shares the same `BroadcastNotifier` and
     `CommitListenerRegistry` while returning a new immutable `IndexedDbStore`.

### Real Chromium Playwright Verification (`modules/indexeddb-browser-harness` + `project/IndexedDbBrowserPlugin.scala`)

- **`modules/indexeddb-browser-harness`**:
  - Private (`publish / skip := true`), unaggregated JS-only ESModule sbt project
    (`ModuleKind.ESModule`, `fastLinkJS`) depending on `indexeddb`.
  - Explicitly formatted, checked (`scalafmtCheckAll`, `checkKyoDependencies`), and compiled in
    `mise run format`, `mise run lint:scala`, and `mise run build` (matching the unaggregated
    `modules/postgres-it` pattern in `PORTING.md`).
  - Exports a named ES module factory `@JSExportTopLevel("createEventingHarness")`. Because ES
    module top-level exports do NOT automatically populate `globalThis`, the Scala-served HTML
    bootstrap page explicitly imports it:
    ```html
    <script type="module">
      import { createEventingHarness } from "/harness.js";
      globalThis.__eventingHarness = createEventingHarness();
    </script>
    ```
    Any ES module import error, unresolved Node import, console error, or uncaught page error
    fails the run immediately (even when `EVENTING_REQUIRE_BROWSER` is unset/false).
  - Covers all 6 Chromium E2E phases + bidirectional MoonBit/Scala fixture check:
    1. Tab B opens store and subscribes on `BroadcastChannel`.
    2. Tab A writes JSON (including `BigNum` canonicalization) + binary events with sequential
       inline projections A & B (verifying both `Put`-then-`Get` and `Delete`-then-`Get`),
       verifies atomic rollback on projection B error, saves checkpoint + binary slice snapshot,
       closes.
    3. Tab B verifies receipt of 1 cross-tab `CommitNotification` (and filtering of malformed /
       other-DB messages).
    4. **Genuine concurrent overlap proof (writer-lock barrier)**: Tab A acquires an explicit raw
       `readwrite` barrier transaction on `eventing_events`, both Tab A and Tab B start their
       `Exact(2)` appends and acknowledge that their transactions are queued behind the barrier,
       then Tab A releases the barrier -> assert 1 win, 1 typed `ConcurrencyConflict`, 1 new event,
       and 1 commit notification (an intentionally serial driver fails the barrier overlap check!).
    5. Tab A reloads the browser page (`pageA.reload()`) and verifies native Chromium `indexedDB`
       durability across reload (all events, binary bytes, metadata, winning race event,
       checkpoint, binary snapshot, both inline projections), plus bidirectional MoonBit `v0.5.0`
       schema-format-1 fixture open/read and Scala-written DB wire-schema verification.
    6. Tab A opens schema version 2 while Tab B holds version 1 -> Tab B closes automatically with
       `IndexedDbCloseReason.VersionChange` and `isBroadcastAvailable == false`.
- **Scala-owned runner (`project/IndexedDbBrowserPlugin.scala`, `CODING_STANDARDS.md` §5)**:
  - Automation logic lives in Scala (`project/IndexedDbBrowserPlugin.scala`):
    1. Defines sbt command `testIndexedDbBrowser` (accepting `--require-browser=...` so warm sbt
       servers never read stale env vars, mirroring `PostgresDockerPlugin.scala`).
    2. Compiles `indexeddbBrowserHarness/Compile/fastLinkJS` and verifies `main.js` exists
       (failing in BOTH optional and required modes if compilation/linking fails).
    3. Checks Playwright + Chromium executable availability (clean `SKIP` ONLY when Chromium
       binary is absent and `requireBrowser == false`; hard failure when `requireBrowser == true`).
    4. Starts an ephemeral local `com.sun.net.httpserver.HttpServer` serving `/` (ES module
       bootstrap HTML), `/harness.js` (linked Scala.js ESM bundle), and fixture JSON.
    5. Invokes minimal Node Playwright binding glue
       (`modules/indexeddb-browser-harness/playwright/run-playwright.mjs <url>`) — pure thin glue
       over Playwright's Node API (launching Chromium, opening Tab A and Tab B, capturing
       console/page/request errors, executing harness calls, printing structured JSON report) — and
       closes the HTTP server in `try/finally`.
    6. Scala parses and asserts every structured phase result, overlap proof, and zero-error
       invariant, failing on any assertion failure or harness/import error in BOTH optional and
       required modes.
- **CI & Mise**:
  - Pin `"playwright": "1.64.1"` in root `package.json` / `package-lock.json`.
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
| Subscription & callback effects | Synchronous `fn(CommitNotification) -> Unit`, `subscribe(...) -> IdbSubscription`, `unsubscribe() -> Unit` | Kyo `Sync`-effectful `CommitNotification => Unit < Sync`, `subscribe(...): IdbSubscription < Sync`, `unsubscribe: Unit < Sync`, `isBroadcastAvailable: Boolean < Sync` with snapshotted membership recheck and per-callback nonfatal isolation | `Call` — enables reentrant `unsubscribe` inside callbacks and prevents one failing callback from skipping later listeners or failing commits |
| Browser harness build & runner | MoonBit `scripts/test-indexeddb-browser.mbtx` + JS runner | Scala sbt plugin `project/IndexedDbBrowserPlugin.scala` (linking, HTTP server, skip/require gate, assertions) + minimal `run-playwright.mjs` Playwright binding glue + root `package.json` `"playwright": "1.64.1"` | `Owner` — matches `CODING_STANDARDS.md` §5 (Scala automation) and repo `package.json` layout |
| Two-tab concurrency verification | `Promise.all` two-tab race | Writer-lock barrier proving both tabs queued transactions concurrently before releasing barrier | `Call` — eliminates false-positive sequential runs |
| Unaggregated browser harness module | `tests/indexeddb-browser-harness/` | `modules/indexeddb-browser-harness` (unaggregated from `root`, explicitly formatted/checked/compiled in `mise run format`/`lint`/`build`) | `Call` — keeps default `mise run check` independent of Chromium binaries while strictly compiling & linting the harness |

## Risks & Mitigations

- **Scala.js ESModule export loading in Chromium**: `@JSExportTopLevel` creates a named ES module
  export rather than a `globalThis` property. Mitigation: HTML bootstrap imports
  `createEventingHarness` from `/harness.js` and assigns `globalThis.__eventingHarness`, failing
  immediately on any import error, unresolved Node import, console error, or uncaught page error
  (verified with a negative broken-import control).
- **Node `BroadcastChannel` handle keeping `sbt indexeddb/testFull` alive**: Mitigation: call
  `ch.unref()` when `js.typeOf(ch.unref) == "function"`, and close all stores via `Scope` /
  explicit `close` in every test.
- **Playwright Chromium install time in CI**: Mitigation: cache `~/.cache/ms-playwright` in
  `.github/workflows/ci.yml`'s `test-indexeddb-browser` job keyed on `package-lock.json`.
