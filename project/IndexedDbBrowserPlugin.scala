import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.io.File
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Locale
import java.util.concurrent.Executors
import org.scalajs.sbtplugin.ScalaJSPlugin
import sbt.*
import sbt.Keys.*
import scala.sys.process.{Process, ProcessLogger}

/** Pure Scala sbt plugin providing the `testIndexedDbBrowser` command for real headless Chromium
  * Playwright verification of `eventing-indexeddb` (`CODING_STANDARDS.md` section 5).
  *
  * Owns Scala.js ESModule linking (`indexeddbBrowserHarness/Compile/fastLinkJS`), Playwright
  * Chromium availability detection with `--require-browser=...` gating, ephemeral HTTP server
  * serving the explicit ES module bootstrap HTML and linked bundle, invoking the thin Playwright
  * Node binding glue (`run-playwright.mjs`), and asserting every structured phase invariant in
  * Scala.
  */
object IndexedDbBrowserPlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  private final case class CliOptions(
      requireBrowser: Boolean,
      brokenImport: Boolean,
      browsersPath: Option[String]
  )

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands += Command.args("testIndexedDbBrowser", "[options]")(runBrowserCommand)
  )

  private def parseBool(raw: String): Boolean =
    val norm = raw.trim.toLowerCase(Locale.ROOT)
    norm == "true" || norm == "1" || norm == "yes"

  private def parseCliOptions(args: Seq[String]): CliOptions =
    val recognizedPrefixes = Seq("--require-browser=", "--broken-import=", "--browsers-path=")
    val unknown = args.filterNot(a => recognizedPrefixes.exists(a.startsWith))
    if unknown.nonEmpty then
      sys.error(
        s"ERROR: Unrecognized testIndexedDbBrowser option(s): ${unknown.mkString(", ")} " +
          "(expected --require-browser=..., --broken-import=..., --browsers-path=...)"
      )

    val reqArg =
      args.find(_.startsWith("--require-browser=")).map(_.stripPrefix("--require-browser="))
    val brokenArg =
      args.find(_.startsWith("--broken-import=")).map(_.stripPrefix("--broken-import="))
    val browsersPathArg =
      args.find(_.startsWith("--browsers-path=")).map(_.stripPrefix("--browsers-path="))

    val requireBrowser = reqArg match
      case Some(v) if v.trim.nonEmpty => parseBool(v)
      case Some(_)                    => false
      case None                       => sys.env.get("EVENTING_REQUIRE_BROWSER").exists(parseBool)

    val brokenImport = brokenArg.exists(parseBool)
    val browsersPath = browsersPathArg match
      case Some(v) if v.trim.nonEmpty => Some(v.trim)
      case Some(_)                    => None
      case None => sys.env.get("PLAYWRIGHT_BROWSERS_PATH").filter(_.trim.nonEmpty)

    CliOptions(
      requireBrowser = requireBrowser,
      brokenImport = brokenImport,
      browsersPath = browsersPath
    )

  private def runNode(
      repoRoot: File,
      script: File,
      args: Seq[String],
      browsersPath: Option[String]
  ): (Int, String, String) =
    val nodeModules = new File(repoRoot, "node_modules").getAbsolutePath
    val existingNodePath = sys.env.get("NODE_PATH").filter(_.nonEmpty)
    val mergedNodePath = existingNodePath match
      case Some(existing) => s"$nodeModules${File.pathSeparator}$existing"
      case None           => nodeModules
    val outBuf = new StringBuilder
    val errBuf = new StringBuilder
    val logger = ProcessLogger(
      line => outBuf.append(line).append('\n'),
      line => errBuf.append(line).append('\n')
    )
    val env =
      Seq("NODE_PATH" -> mergedNodePath) ++ browsersPath.map("PLAYWRIGHT_BROWSERS_PATH" -> _).toSeq
    val cmd = Seq("node", script.getAbsolutePath) ++ args
    val exit = Process(cmd, Some(repoRoot), env*).!(logger)
    (exit, outBuf.toString.trim, errBuf.toString.trim)

  private def jsonBoolField(json: String, field: String): Option[Boolean] =
    val r = (s""""$field"\\s*:\\s*(true|false)""").r
    r.findFirstMatchIn(json).map(_.group(1) == "true")

  private def jsonIntField(json: String, field: String): Option[Long] =
    val r = (s""""$field"\\s*:\\s*(-?\\d+)""").r
    r.findFirstMatchIn(json).map(_.group(1).toLong)

  private def jsonStringField(json: String, field: String): Option[String] =
    val r = (s""""$field"\\s*:\\s*"([^"]*)"""").r
    r.findFirstMatchIn(json).map(_.group(1))

  private def jsonEmptyArrayField(json: String, field: String): Boolean =
    val r = (s""""$field"\\s*:\\s*\\[\\s*\\]""").r
    r.findFirstIn(json).isDefined

  private def requireCheck(cond: Boolean, message: String): Unit =
    if !cond then sys.error(s"FAIL: IndexedDB browser E2E assertion failed — $message")

  private def runBrowserCommand(state: State, args: Seq[String]): State =
    val log = state.log
    val opts = parseCliOptions(args)
    val extracted = Project.extract(state)
    val repoRoot = extracted.get(ThisBuild / baseDirectory)
    val driverScript =
      new File(repoRoot, "modules/indexeddb-browser-harness/playwright/run-playwright.mjs")
    if !driverScript.isFile then
      sys.error(s"ERROR: Missing Playwright glue script at ${driverScript.getAbsolutePath}")

    // Step 1: Always link the Scala.js ES module harness first so compilation/linking errors fail
    // in BOTH optional and required browser modes.
    log.info("Linking indexeddbBrowserHarness Scala.js ES module...")
    val (linkedState, reportAttr) = extracted.runTask(
      LocalProject("indexeddbBrowserHarness") / Compile / ScalaJSPlugin.autoImport.fastLinkJS,
      state
    )
    val (fastLinkState, outputDir) = extracted.runTask(
      LocalProject("indexeddbBrowserHarness") / Compile / ScalaJSPlugin.autoImport.fastLinkJSOutput,
      linkedState
    )
    val moduleFileName =
      reportAttr.data.publicModules.headOption.map(_.jsFileName).getOrElse("main.js")
    val bundleFile = new File(outputDir, moduleFileName)
    if !bundleFile.isFile then
      val msg = s"ERROR: Linked browser harness bundle not found at ${bundleFile.getAbsolutePath}"
      log.error(msg)
      sys.error(msg)
    val bundleBytes = Files.readAllBytes(bundleFile.toPath)
    log.info(
      s"Linked browser harness bundle: ${bundleFile.getAbsolutePath} (${bundleBytes.length} bytes)"
    )

    // Step 2: Check Playwright Chromium availability.
    val (checkExit, checkOut, checkErr) =
      runNode(repoRoot, driverScript, Seq("--check-chromium"), opts.browsersPath)
    val chromiumAvailable = checkExit == 0 && jsonBoolField(checkOut, "available").contains(true)
    if !chromiumAvailable then
      val reason =
        if checkErr.nonEmpty then checkErr
        else s"Playwright Chromium executable not found ($checkOut)"
      if opts.requireBrowser then
        val msg = s"ERROR: EVENTING_REQUIRE_BROWSER=true but Chromium is unavailable: $reason"
        log.error(msg)
        sys.error(msg)
      else
        log.warn(
          s"SKIP: testIndexedDbBrowser — $reason (set EVENTING_REQUIRE_BROWSER=true to require)"
        )
        fastLinkState
    else
      // Step 3: Start ephemeral HTTP server serving the explicit ES module bootstrap HTML and bundle.
      val importName =
        if opts.brokenImport then "nonExistentBrokenExport" else "createEventingHarness"
      val indexHtml =
        s"""<!doctype html>
           |<html>
           |<head><meta charset="utf-8"><title>eventing-indexeddb E2E</title></head>
           |<body>
           |<script type="module">
           |  import { $importName } from "/harness.js";
           |  globalThis.__eventingHarness = $importName();
           |</script>
           |</body>
           |</html>
           |""".stripMargin.getBytes(StandardCharsets.UTF_8)

      val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val executor = Executors.newFixedThreadPool(4)
      server.setExecutor(executor)
      def sendBytes(ex: HttpExchange, status: Int, contentType: String, body: Array[Byte]): Unit =
        ex.getResponseHeaders.set("Content-Type", contentType)
        ex.getResponseHeaders.set("Cache-Control", "no-store")
        ex.sendResponseHeaders(status, body.length.toLong)
        val out = ex.getResponseBody
        try out.write(body)
        finally out.close()

      server.createContext(
        "/",
        (ex: HttpExchange) =>
          val path = ex.getRequestURI.getPath
          if path == "/" || path == "/index.html" then
            sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml)
          else if path == "/harness.js" then
            sendBytes(ex, 200, "application/javascript; charset=utf-8", bundleBytes)
          else
            sendBytes(
              ex,
              404,
              "text/plain; charset=utf-8",
              "not found".getBytes(StandardCharsets.UTF_8)
            )
      )
      server.start()
      val port = server.getAddress.getPort
      val baseUrl = s"http://127.0.0.1:$port/"

      val (runExit, stdout, stderr) =
        try
          log.info(s"Running Chromium Playwright E2E against $baseUrl...")
          runNode(repoRoot, driverScript, Seq(baseUrl), opts.browsersPath)
        finally
          server.stop(0)
          val _ = executor.shutdownNow()

      if runExit != 0 then
        val msg =
          s"ERROR: Playwright Chromium runner exited with code $runExit\nstderr:\n$stderr\nstdout:\n$stdout"
        log.error(msg)
        sys.error(msg)

      // Step 4: Parse structured JSON report in Scala and assert every E2E invariant.
      val reportLine = stdout.linesIterator.toSeq.lastOption.getOrElse("")
      try verifyBrowserReport(reportLine)
      catch
        case e: RuntimeException =>
          log.error(e.getMessage)
          throw e
      log.info(
        "PASS: Chromium Playwright IndexedDB E2E passed all 6 phases + MoonBit v0.5.0 interop (0 console/page/request errors)"
      )
      fastLinkState

  private def verifyBrowserReport(reportLine: String): Unit =
    requireCheck(
      reportLine.startsWith("{"),
      s"expected JSON report from Playwright, got: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "harnessLoaded").contains(true),
      s"ES module harness failed to load (consoleErrors/pageErrors): $reportLine"
    )
    requireCheck(
      jsonEmptyArrayField(reportLine, "consoleErrors"),
      s"unexpected browser console errors: $reportLine"
    )
    requireCheck(
      jsonEmptyArrayField(reportLine, "pageErrors"),
      s"unexpected uncaught page errors: $reportLine"
    )
    requireCheck(
      jsonEmptyArrayField(reportLine, "requestFailures"),
      s"unexpected network/module request failures: $reportLine"
    )

    // Phase 1
    requireCheck(
      jsonBoolField(reportLine, "broadcastAvailable").contains(true),
      s"Phase 1: Tab B BroadcastChannel unavailable: $reportLine"
    )
    // Phase 2
    requireCheck(
      jsonIntField(reportLine, "committedEvents").contains(2L),
      s"Phase 2: expected 2 committed events: $reportLine"
    )
    requireCheck(
      jsonStringField(reportLine, "rollbackError").contains("InvalidStream"),
      s"Phase 2: expected InvalidStream rollback: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "balanceAfterRollback").contains(500L),
      s"Phase 2: expected balance 500 after rollback: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "summaryDoubled").contains(1000L),
      s"Phase 2: expected summary doubled 1000: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "summaryDeletedObserved").contains(true),
      s"Phase 2: expected projection B to observe Delete from projection A: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "obsoleteAbsent").contains(true),
      s"Phase 2: expected obsolete key absent: $reportLine"
    )
    // Phase 3 (cross-tab BroadcastChannel CommitNotification fields)
    val expectedDb = jsonStringField(reportLine, "dbName").getOrElse("")
    requireCheck(
      expectedDb.nonEmpty,
      s"Phase 3: missing dbName in report: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "count").contains(1L),
      s"Phase 3: expected 1 cross-tab BroadcastChannel notification: $reportLine"
    )
    requireCheck(
      jsonStringField(reportLine, "database").contains(expectedDb),
      s"Phase 3: expected notification database '$expectedDb': $reportLine"
    )
    requireCheck(
      jsonStringField(reportLine, "streamId").contains("acct-42"),
      s"Phase 3: expected notification streamId 'acct-42': $reportLine"
    )
    requireCheck(
      jsonStringField(reportLine, "streamType").contains("account"),
      s"Phase 3: expected notification streamType 'account': $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "firstPosition").contains(1L),
      s"Phase 3: expected notification firstPosition 1: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "lastPosition").contains(2L),
      s"Phase 3: expected notification lastPosition 2: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "streamVersion").contains(2L),
      s"Phase 3: expected notification streamVersion 2: $reportLine"
    )
    // Phase 4 (writer-lock overlap barrier proof)
    requireCheck(
      jsonBoolField(reportLine, "barrierHeld").contains(true),
      s"Phase 4: writer barrier was not held: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "bothQueuedBehindBarrier").contains(true),
      s"Phase 4: both tabs were not proven concurrently queued behind barrier: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "raceWinners").contains(1L),
      s"Phase 4: expected exactly 1 race winner: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "raceConflicts").contains(1L),
      s"Phase 4: expected exactly 1 ConcurrencyConflict: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "totalNotifCount").contains(2L),
      s"Phase 4: expected 2 total cross-tab notifications after winning race commit: $reportLine"
    )
    // Phase 5 (post-reload durability + bidirectional MoonBit v0.5.0 schema interop)
    requireCheck(
      jsonIntField(reportLine, "reloadEventCount").contains(3L),
      s"Phase 5: expected 3 durable events after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "reloadEv0MetaMatch").contains(true),
      s"Phase 5: event 0 metadata mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "reloadEv0CanonicalJsonMatch").contains(true),
      s"Phase 5: event 0 canonical JSON payload mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "reloadBinaryMatch").contains(true),
      s"Phase 5: binary event bytes mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "reloadEv2RaceMatch").contains(true),
      s"Phase 5: winning race event mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "reloadCheckpoint").contains(2L),
      s"Phase 5: checkpoint mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "reloadSnapshotMatch").contains(true),
      s"Phase 5: binary snapshot mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "reloadBalance").contains(500L),
      s"Phase 5: balance projection mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "reloadSummaryDoubled").contains(1000L),
      s"Phase 5: summary projection mismatch after reload: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "scalaWireSchemaValid").contains(true),
      s"Phase 5: raw Scala IndexedDB wire schema failed MoonBit v0.5.0 layout check: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "moonbitInteropReadCount").contains(1L),
      s"Phase 5: failed to read MoonBit v0.5.0 seeded database: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "moonbitInteropDecodedValid").contains(true),
      s"Phase 5: MoonBit v0.5.0 decoded event fields mismatch: $reportLine"
    )
    requireCheck(
      jsonIntField(reportLine, "moonbitInteropAppendedVersion").contains(2L),
      s"Phase 5: failed to append to MoonBit v0.5.0 seeded database: $reportLine"
    )
    // Phase 6 (cross-tab versionchange shutdown)
    requireCheck(
      jsonBoolField(reportLine, "upgradedToV2").contains(true),
      s"Phase 6: Tab A failed to upgrade to schema version 2: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "tabBClosed").contains(true),
      s"Phase 6: Tab B did not close on versionchange: $reportLine"
    )
    requireCheck(
      jsonStringField(reportLine, "tabBCloseReason").contains("VersionChange"),
      s"Phase 6: expected Tab B closeReason VersionChange: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "tabBBroadcastAvailable").contains(false),
      s"Phase 6: expected Tab B BroadcastChannel unavailable after versionchange: $reportLine"
    )
    requireCheck(
      jsonBoolField(reportLine, "tabBPostCloseFailed").contains(true),
      s"Phase 6: expected Tab B post-close readAll to fail with StorageError: $reportLine"
    )
end IndexedDbBrowserPlugin
