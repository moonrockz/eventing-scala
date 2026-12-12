// Thin Node.js Playwright binding glue invoked by `project/IndexedDbBrowserPlugin.scala`.
// All build linking, HTTP server lifecycle, skip-vs-require gating, and test assertions live in
// Scala (`project/IndexedDbBrowserPlugin.scala`) per `CODING_STANDARDS.md` section 5.

import fs from "node:fs";
import { chromium } from "playwright";

async function main() {
  const arg = process.argv[2];
  if (arg === "--check-chromium") {
    const exe = chromium.executablePath();
    const exists = Boolean(exe && fs.existsSync(exe));
    process.stdout.write(JSON.stringify({ available: exists, executablePath: exe || "" }) + "\n");
    return;
  }

  const baseUrl = arg;
  if (!baseUrl) {
    throw new Error("Expected <baseUrl> or --check-chromium argument");
  }

  const dbName = `eventing-e2e-${Date.now()}`;
  const channelName = `eventing-ch-${Date.now()}`;
  const consoleErrors = [];
  const pageErrors = [];
  const requestFailures = [];

  const logPhase = (msg) => process.stderr.write(`[playwright] ${msg}\n`);
  const withTimeout = (label, promise, ms = 15000) => {
    let timer;
    const timeoutPromise = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out after ${ms}ms in ${label}`)), ms);
      timer.unref?.();
    });
    return Promise.race([promise, timeoutPromise]).finally(() => clearTimeout(timer));
  };

  const browser = await chromium.launch({ headless: true });
  try {
    const context = await browser.newContext();
    const pageA = await context.newPage();
    const pageB = await context.newPage();

    const attachErrorListeners = (label, page) => {
      page.on("console", (msg) => {
        if (msg.type() === "error") consoleErrors.push(`${label}: ${msg.text()}`);
      });
      page.on("pageerror", (err) => {
        pageErrors.push(`${label}: ${String(err)}`);
      });
      page.on("requestfailed", (req) => {
        requestFailures.push(`${label}: ${req.url()} (${req.failure()?.errorText || "failed"})`);
      });
    };
    attachErrorListeners("pageA", pageA);
    attachErrorListeners("pageB", pageB);

    logPhase("navigating pageA and pageB");
    await withTimeout("goto pageA", pageA.goto(baseUrl, { waitUntil: "domcontentloaded" }));
    await withTimeout("goto pageB", pageB.goto(baseUrl, { waitUntil: "domcontentloaded" }));

    const waitHarness = async (page) => {
      try {
        await page.waitForFunction(() => Boolean(globalThis.__eventingHarness), null, {
          timeout: 10000,
        });
        return true;
      } catch {
        return false;
      }
    };

    logPhase("waiting for ES module harness");
    const loadedA = await waitHarness(pageA);
    const loadedB = await waitHarness(pageB);
    if (!loadedA || !loadedB) {
      process.stdout.write(
        JSON.stringify({
          harnessLoaded: false,
          consoleErrors,
          pageErrors,
          requestFailures,
        }) + "\n"
      );
      return;
    }

    // Phase 1: Tab B opens v1 and subscribes on BroadcastChannel
    logPhase("phase 1: tabB open & subscribe");
    const phase1 = await withTimeout(
      "phase1",
      pageB.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabBOpenAndSubscribe(db, ch),
        [dbName, channelName]
      )
    );

    // Phase 2: Tab A writes events + sequential inline projections + rollback + checkpoint/snapshot
    logPhase("phase 2: tabA write + inline projections + rollback");
    const phase2 = await withTimeout(
      "phase2",
      pageA.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabAPhase2WriteAndRollback(db, ch),
        [dbName, channelName]
      )
    );

    // Phase 3: Wait for Tab B to receive the cross-tab BroadcastChannel CommitNotification
    logPhase("phase 3: tabB receive BroadcastChannel notification");
    await pageB.waitForFunction(
      async () => (await globalThis.__eventingHarness.tabBReadNotifications()).count >= 1,
      null,
      { timeout: 10000 }
    );
    const phase3 = await withTimeout(
      "phase3",
      pageB.evaluate(() => globalThis.__eventingHarness.tabBReadNotifications())
    );

    // Phase 4: Genuine concurrent writer-lock barrier overlap race across Tab A and Tab B
    logPhase("phase 4: prepare race stores on pageA and pageB");
    await withTimeout(
      "phase4 prepareA",
      pageA.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabPrepareRaceStore(db, ch),
        [dbName, channelName]
      )
    );
    await withTimeout(
      "phase4 prepareB",
      pageB.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabPrepareRaceStore(db, ch),
        [dbName, channelName]
      )
    );
    logPhase("phase 4: writer barrier + concurrent race");
    const barrier = await withTimeout(
      "phase4 barrier",
      pageA.evaluate((db) => globalThis.__eventingHarness.tabAHoldWriterBarrier(db), dbName)
    );
    const queuedA = await withTimeout(
      "phase4 queueA",
      pageA.evaluate(async () => {
        globalThis.__raceA = globalThis.__eventingHarness.tabStartRaceAppend("race-A", 10);
        return await globalThis.__raceA.queued;
      })
    );
    const queuedB = await withTimeout(
      "phase4 queueB",
      pageB.evaluate(async () => {
        globalThis.__raceB = globalThis.__eventingHarness.tabStartRaceAppend("race-B", 20);
        return await globalThis.__raceB.queued;
      })
    );
    logPhase("phase 4: releasing barrier");
    await withTimeout(
      "phase4 release",
      pageA.evaluate(() => globalThis.__eventingHarness.tabAReleaseWriterBarrier())
    );
    const [raceA, raceB] = await withTimeout(
      "phase4 race results",
      Promise.all([
        pageA.evaluate(() => globalThis.__raceA.result),
        pageB.evaluate(() => globalThis.__raceB.result),
      ])
    );
    await pageB.waitForFunction(
      async () => (await globalThis.__eventingHarness.tabBReadNotifications()).count >= 2,
      null,
      { timeout: 10000 }
    );
    const phase4Notifs = await withTimeout(
      "phase4 notifs",
      pageB.evaluate(() => globalThis.__eventingHarness.tabBReadNotifications())
    );

    // Phase 5: Reload Page A to prove native Chromium IndexedDB durability + MoonBit v0.5.0 interop
    logPhase("phase 5: reload pageA + durability + MoonBit v0.5.0 interop");
    await withTimeout("phase5 reload", pageA.reload({ waitUntil: "domcontentloaded" }));
    await pageA.waitForFunction(() => Boolean(globalThis.__eventingHarness), null, {
      timeout: 10000,
    });
    const phase5 = await withTimeout(
      "phase5 verify",
      pageA.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabAPhase5VerifyAfterReload(db, ch),
        [dbName, channelName]
      )
    );

    // Phase 6: Tab A opens v2 while Tab B holds v1 -> Tab B closes with VersionChange
    logPhase("phase 6: versionchange upgrade");
    const phase6Upgrade = await withTimeout(
      "phase6 upgrade",
      pageA.evaluate(
        ([db, ch]) => globalThis.__eventingHarness.tabAPhase6TriggerVersionChange(db, ch),
        [dbName, channelName]
      )
    );
    const phase6TabB = await withTimeout(
      "phase6 tabB inspect",
      pageB.evaluate(() => globalThis.__eventingHarness.tabBInspectAfterVersionChange())
    );
    logPhase("all 6 phases complete");

    const raceOutcomes = [raceA.outcome, raceB.outcome];
    const report = {
      harnessLoaded: true,
      dbName,
      consoleErrors,
      pageErrors,
      requestFailures,
      phase1,
      phase2,
      phase3,
      phase4: {
        barrierHeld: Boolean(barrier.barrierHeld),
        bothQueuedBehindBarrier: Boolean(queuedA && queuedB),
        raceWinners: raceOutcomes.filter((x) => x === "won").length,
        raceConflicts: raceOutcomes.filter((x) => x === "conflict").length,
        totalNotifCount: phase4Notifs.count,
      },
      phase5,
      phase6: {
        upgradedToV2: Boolean(phase6Upgrade.upgradedToV2),
        tabBClosed: Boolean(phase6TabB.closed),
        tabBCloseReason: phase6TabB.closeReason,
        tabBBroadcastAvailable: Boolean(phase6TabB.broadcastAvailable),
        tabBPostCloseFailed: Boolean(phase6TabB.postCloseFailed),
      },
    };
    process.stdout.write(JSON.stringify(report) + "\n");
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  process.stderr.write(String(err?.stack || err) + "\n");
  process.exit(1);
});
