import java.io.File
import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, InvalidPathException, Path}
import java.util.Locale
import java.util.concurrent.ConcurrentLinkedQueue
import sbt.*
import sbt.Keys.*
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.sys.process.{Process, ProcessLogger}

/** Pure Scala sbt plugin generating and verifying the Laika and Scaladoc 3 documentation site
  * (`buildDocsSite` and `checkDocsSite`) across all public modules (`CODING_STANDARDS.md` section
  * 5).
  *
  * Generates:
  *   - Static landing page and Markdown guides from `docs/` (`-siteroot docs`) with Scala 3
  *     `-snippet-compiler:compile` typechecking every prose Scala code fence.
  *   - Unified API reference under `api/` (`-Yapi-subdirectory`) from Scala.js TASTy across all
  *     modules (`eventing-git`, `eventing-git-core`, `eventing-core`, `eventing-testkit`,
  *     `eventing-conformance`, `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`,
  *     `eventing-postgres`, `eventing-indexeddb-core`, `eventing-indexeddb`).
  *
  * Verifies (`checkDocsSite` / `verifySite`):
  *   - Required entry pages (`index.html`, `api/index.html`, `scripts/searchData.js`, and all guide
  *     pages).
  *   - All public package namespaces and representative API HTML files under `api/`.
  *   - Zero root-relative `/` paths (incompatible with GitHub Pages subpath hosting), zero broken
  *     internal relative `href` / `src` links, zero path-traversal or symlink escapes, and zero
  *     broken local `#fragment` anchors across every generated `.html` file.
  */
object DocsSitePlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  object autoImport:
    val buildDocsSite =
      taskKey[File]("Build the Laika and Scaladoc documentation site into target/docs-site")
    val checkDocsSite =
      taskKey[Unit]("Build and verify the Laika and Scaladoc documentation site and all links")
  end autoImport

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands += Command.args("verifyDocsSiteDir", "[<dir>]")(runVerifyDocsSiteDir)
  )

  private val requiredEntryFiles: Seq[String] = Seq(
    "index.html",
    "api/index.html",
    "scripts/searchData.js",
    "guides/index.html",
    "guides/getting-started.html",
    "guides/primitives-and-errors.html",
    "guides/decider-view-reactor.html",
    "guides/codecs-and-upcasting.html",
    "guides/storage-adapters.html",
    "guides/testing-and-conformance.html",
    "guides/cross-runtime-contracts.html"
  )

  private val requiredApiFiles: Seq[String] = Seq(
    "api/moonrockz/eventing/Decider.html",
    "api/moonrockz/eventing/EventStore.html",
    "api/moonrockz/eventing/testing/Given$.html",
    "api/moonrockz/eventing/conformance/ConformanceChecks$.html",
    "api/moonrockz/eventing/memory/InMemoryEventStore.html",
    "api/moonrockz/eventing/jsonl/JsonlStore.html",
    "api/moonrockz/eventing/sqlite/SqliteEventStore.html",
    "api/moonrockz/eventing/postgres/PgEventStore.html",
    "api/moonrockz/eventing/indexeddb/core/IndexedDbEngine.html",
    "api/moonrockz/eventing/git/Archive.html",
    "api/moonrockz/eventing/git/Journal.html",
    "api/moonrockz/eventing/indexeddb/IndexedDbStore.html"
  )

  private val ansiEscapePattern = """\u001B\[[0-9;]*[A-Za-z]""".r
  private val scaladocErrorPrefixPattern = """^(?:\[error\]\s*|error:\s*|--\s*error:)""".r
  private val htmlCommentPattern = """(?s)<!--.*?-->""".r
  private val htmlScriptOrStylePattern =
    """(?is)(<(script|style)\b[^>]*>).*?(</\2\s*>)""".r
  private val htmlAttrPattern =
    """(?i)\b(href|src)\s*=\s*(?:"([^"]*)"|'([^']*)')""".r
  private val idAttrPattern =
    """(?i)\b(?:id|name)\s*=\s*(?:"([^"]*)"|'([^']*)')""".r
  private val externalSchemePattern =
    """(?i)^(?:https?|mailto|tel|javascript|data|blob|about):.*""".r
  private val preCodeLangPattern =
    """(?is)<pre\b[^>]*>\s*<code\b[^>]*class\s*=\s*(?:"([^"]*)"|'([^']*)')[^>]*>(.*?)</code>\s*</pre>""".r
  private val languageClassPattern = """\blanguage-([A-Za-z0-9_+-]+)\b""".r
  private val hljsRegisterLangPattern = """registerLanguage\(\s*["']([^"']+)["']""".r
  private val hljsRegisterAliasesPattern = """registerAliases\(\s*\[([^\]]*)\]""".r
  private val quotedStringPattern = """["']([^"']+)["']""".r
  private val htmlTagPattern = """(?s)<[^>]+>""".r
  private val shellPromptLinePattern = """(?m)^\s*[$%>]\s+\S""".r

  private def deleteRecursively(path: Path): Unit =
    if Files.exists(path) then
      val stream = Files.walk(path)
      val entries =
        try stream.iterator().asScala.toVector
        finally stream.close()
      entries.reverse.foreach(Files.deleteIfExists)

  private def collectFilesWithSuffix(root: Path, suffix: String): Vector[Path] =
    if !Files.isDirectory(root) then Vector.empty
    else
      val stream = Files.walk(root)
      try
        stream
          .iterator()
          .asScala
          .filter(p =>
            Files.isRegularFile(p) &&
              Option(p.getFileName).exists(_.toString.endsWith(suffix))
          )
          .toVector
          .sortBy(_.toString)
      finally stream.close()

  private def quoteArgForArgfile(arg: String): String =
    val escaped = arg.replace("\\", "\\\\").replace("\"", "\\\"")
    "\"" + escaped + "\""

  private def resolveJavaExecutable(): String =
    val home = sys.props.getOrElse("java.home", "")
    val binDir = new File(home, "bin")
    val candidates = Seq(new File(binDir, "java"), new File(binDir, "java.exe"))
    candidates.find(_.isFile).map(_.getAbsolutePath).getOrElse("java")

  private def isDiagnosticFailure(rawLine: String): Boolean =
    val normalized = ansiEscapePattern.replaceAllIn(rawLine, "").trim.toLowerCase(Locale.ROOT)
    scaladocErrorPrefixPattern.findFirstIn(normalized).isDefined ||
    normalized.contains("snippet compilation failed") ||
    normalized.contains("could not resolve link") ||
    normalized.contains("unable to resolve link") ||
    normalized.contains("unable to find a link") ||
    normalized.contains("could not find link") ||
    normalized.contains("unresolved link") ||
    normalized.contains("broken link")

  private def apiDirectory(relative: Path): String = "../" * (relative.getNameCount - 1) + "api/"

  /** Reuse Scaladoc's resolved links, including opaque type fragments and companion objects. Only
    * the staged copy loses Scaladoc metadata. The compiler reads the original Markdown.
    */
  def prepareGuides(source: File, checked: File, staging: File): Unit =
    deleteRecursively(staging.toPath)
    IO.createDirectory(staging)
    val apiAnchor = """href="([^"]+)">(moonrockz[.][^<]+)</a>""".r
    val reference = """\[\[(moonrockz[.][^\]]+)\]\]""".r
    val guideLink = """\]\(([-a-zA-Z0-9/]+)\.html\)""".r
    collectFilesWithSuffix(source.toPath, ".md").foreach { path =>
      val relative = source.toPath.relativize(path)
      val rendered = checked.toPath.resolve(relative.toString.stripSuffix(".md") + ".html")
      val targets = apiAnchor
        .findAllMatchIn(Files.readString(rendered))
        .map(m => m.group(2) -> m.group(1))
        .toMap
      val markdown = Files
        .readString(path)
        .replace("\r\n", "\n")
        .replaceFirst("(?s)^---\n.*?\n---\n", "")
        .replace("```scala sc:nocompile", "```scala")
      val guides = guideLink.replaceAllIn(markdown, "]($1.md)")
      val linked = reference.replaceAllIn(
        guides,
        m =>
          val symbol = m.group(1)
          val href =
            targets.getOrElse(symbol, sys.error(s"$relative: unresolved API reference $symbol"))
          scala.util.matching.Regex.quoteReplacement(s"[$symbol]($href)")
      )
      val output = staging.toPath.resolve(relative)
      Files.createDirectories(output.getParent)
      val api = apiDirectory(relative) + "index.html"
      Files.writeString(output, linked + s"\n\n[Browse and search the Scala API]($api).\n")
    }
    // The API lives outside the Laika tree. The assembled site checker validates its anchors.
    IO.write(
      staging / "directory.conf",
      """laika.titleDocuments.inputName = "index"
        |laika.links.validation.excluded = ["/api"]
        |""".stripMargin
    )

  /** Rebuild from the checked API and replace every guide with its Laika equivalent. */
  def assemble(checked: File, laikaDir: File, site: File): File =
    deleteRecursively(site.toPath)
    IO.copyDirectory(checked, site)
    IO.delete(site / "guides")
    IO.delete(site / "index.html")
    IO.copyDirectory(laikaDir, site, overwrite = true)
    site

  /** Invokes Scala 3 Scaladoc (`dotty.tools.scaladoc.Main`) to generate the unified static site and
    * multi-module API documentation.
    */
  def generateSite(
      baseDir: File,
      siteRoot: File,
      outputDir: File,
      projectVersion: String,
      scaladocToolClasspath: Seq[File],
      apiCompileClasspath: Seq[File],
      tastyProductDirs: Seq[File],
      log: Logger
  ): File =
    if !siteRoot.isDirectory then
      sys.error(s"Docs site root directory not found: ${siteRoot.getAbsolutePath}")

    val tastyDirs = tastyProductDirs.distinct.filter(_.isDirectory)
    val tastyFiles = tastyDirs.flatMap(d => collectFilesWithSuffix(d.toPath, ".tasty"))
    if tastyFiles.isEmpty then
      sys.error("No compiled .tasty files found for documentation generation.")

    deleteRecursively(outputDir.toPath)
    Files.createDirectories(outputDir.toPath)

    val mergedClasspath = (apiCompileClasspath ++ tastyDirs).distinct
      .filter(_.exists())
      .map(_.getAbsolutePath)
      .mkString(File.pathSeparator)

    val scaladocArgs: Seq[String] = Seq(
      "-d",
      outputDir.getAbsolutePath,
      "-classpath",
      mergedClasspath,
      "-siteroot",
      siteRoot.getAbsolutePath,
      "-Yapi-subdirectory",
      "-project",
      "Eventing for Scala",
      "-project-version",
      projectVersion,
      "-project-footer",
      "moonrockz/eventing-scala · Apache-2.0",
      "-doc-canonical-base-url",
      "https://moonrockz.github.io/eventing-scala/",
      "-social-links:github::https://github.com/moonrockz/eventing-scala",
      "-snippet-compiler:compile"
    ) ++ tastyDirs.map(_.getAbsolutePath)

    val argFile = Files.createTempFile("eventing-scaladoc-", ".args")
    try
      val argContent = scaladocArgs.map(quoteArgForArgfile).mkString("\n")
      Files.writeString(argFile, argContent, StandardCharsets.UTF_8)

      val javaBin = resolveJavaExecutable()
      val toolCp =
        scaladocToolClasspath.distinct.map(_.getAbsolutePath).mkString(File.pathSeparator)
      val cmd = Seq(
        javaBin,
        "-Xmx2g",
        // The same stack size as .jvmopts. The TASTy reader of Scaladoc recurses deeply, and the
        // default stack on Linux (1 MB) is too small for it.
        "-Xss4m",
        "-cp",
        toolCp,
        "dotty.tools.scaladoc.Main",
        // Passed outside @argfile because CommandLineParser treats `#` as a comment inside argfiles.
        "-source-links:modules=github://moonrockz/eventing-scala/main#modules,docs=github://moonrockz/eventing-scala/main#docs",
        s"@${argFile.toAbsolutePath.toString}"
      )

      log.info(
        s"[docs] Running Scaladoc 3 across ${tastyDirs.size} module(s) (${tastyFiles.size} .tasty files) -> ${outputDir.getAbsolutePath}"
      )

      val capturedLines = new ConcurrentLinkedQueue[String]()
      val processLogger = ProcessLogger(
        out =>
          val _ = capturedLines.add(out)
          log.info(s"[scaladoc] $out")
        ,
        err =>
          val _ = capturedLines.add(err)
          log.warn(s"[scaladoc] $err")
      )

      val exitCode = Process(cmd, baseDir).!(processLogger)
      val outputLines = capturedLines.asScala.toVector
      val diagnosticFailures = outputLines.filter(isDiagnosticFailure)

      if exitCode != 0 then
        sys.error(
          s"Scaladoc 3 exited with code $exitCode while building ${outputDir.getAbsolutePath}"
        )
      if diagnosticFailures.nonEmpty then
        sys.error(
          s"Scaladoc 3 reported documentation errors/unresolved links (${diagnosticFailures.size}):\n" +
            diagnosticFailures.take(20).mkString("\n")
        )
    finally Files.deleteIfExists(argFile)

    patchGeneratedUxScript(outputDir.toPath, log)

    outputDir

  /** Patches upstream Scala 3.9.0 Scaladoc regressions in `scripts/ux.js`:
    *   - Replaces the leftover jQuery `$.get(href, ...)` SPA navigation call (jQuery is no longer
    *     loaded in Scala 3.9.0 Scaladoc HTML, which breaks every internal link click with
    *     `ReferenceError: $ is not defined`) with native `fetch(href)` and full-navigation
    *     fallback.
    *   - Syncs `window.pathToRoot` in `loadPageState` so search bar links resolve after SPA moves.
    *   - Fixes the `!e.target.tagName === "A"` precedence bug in `.documentableElement-expander`.
    *   - Guards null `.icon-button` when `location.hash` targets a guide `<section id="...">`,
    *     which otherwise threw before `hljs.highlightBlock(el)` ran.
    *   - Registers `sbt` as a `scala` Highlight.js alias and skips re-highlighting already-styled
    *     blocks on `popstate`.
    */
  private def patchGeneratedUxScript(outputDir: Path, log: Logger): Unit =
    val uxPath = outputDir.resolve("scripts/ux.js")
    if !Files.isRegularFile(uxPath) then
      sys.error(s"Expected generated Scaladoc script not found: ${uxPath.toAbsolutePath}")

    val original = Files.readString(uxPath, StandardCharsets.UTF_8)
    val usesCrlf = original.contains("\r\n")
    val normalized = if usesCrlf then original.replace("\r\n", "\n") else original

    val oldLoadPageState =
      """function loadPageState(doc, saved) {
        |  doc.title = saved.title;
        |  doc.querySelector("#main").innerHTML = saved.mainDiv;
        |  if (!dynamicSideMenu)
        |    doc.querySelector("#leftColumn").innerHTML = saved.leftColumn;
        |  for (const attr of attrsToCopy) {
        |    doc.documentElement.setAttribute(attr, saved.attrs[attr]);
        |  }
        |}""".stripMargin

    val newLoadPageState =
      """function loadPageState(doc, saved) {
        |  doc.title = saved.title;
        |  doc.querySelector("#main").innerHTML = saved.mainDiv;
        |  if (!dynamicSideMenu)
        |    doc.querySelector("#leftColumn").innerHTML = saved.leftColumn;
        |  for (const attr of attrsToCopy) {
        |    doc.documentElement.setAttribute(attr, saved.attrs[attr]);
        |  }
        |  if (typeof saved.attrs["data-pathToRoot"] === "string") {
        |    window.pathToRoot = saved.attrs["data-pathToRoot"];
        |  }
        |}""".stripMargin

    val oldExpanderCheck =
      """if (!e.target.tagName === "A" && e.fromSnippet !== true) {"""
    val newExpanderCheck =
      """if (e.target.tagName !== "A" && e.fromSnippet !== true) {"""

    val oldSpaNavigation =
      """      $.get(href, function (data) {
        |        const oldLoc = getRawLoc();
        |        if (window.history.state === null) {
        |          window.history.replaceState(savePageState(document), "");
        |        }
        |        const parser = new DOMParser();
        |        const parsedDocument = parser.parseFromString(data, "text/html");
        |        const state = savePageState(parsedDocument);
        |        window.history.pushState(state, "", href);
        |        loadPageState(document, state);
        |        const newLoc = getRawLoc();
        |        if (dynamicSideMenu) {
        |          updateMenu(oldLoc, newLoc);
        |        }
        |
        |        window.dispatchEvent(new Event(DYNAMIC_PAGE_LOAD));
        |        document
        |          .querySelector("#main")
        |          .scrollTo({ top: 0, left: 0, behavior: "instant" });
        |      });""".stripMargin

    val newSpaNavigation =
      """      fetch(href)
        |        .then((response) => {
        |          if (!response.ok) {
        |            throw new Error(`HTTP ${response.status}`);
        |          }
        |          return response.text();
        |        })
        |        .then((data) => {
        |          const oldLoc = getRawLoc();
        |          if (window.history.state === null) {
        |            window.history.replaceState(savePageState(document), "");
        |          }
        |          const parser = new DOMParser();
        |          const parsedDocument = parser.parseFromString(data, "text/html");
        |          if (!parsedDocument.querySelector("#main")) {
        |            window.location.assign(href);
        |            return;
        |          }
        |          const state = savePageState(parsedDocument);
        |          window.history.pushState(state, "", href);
        |          loadPageState(document, state);
        |          const newLoc = getRawLoc();
        |          if (dynamicSideMenu) {
        |            updateMenu(oldLoc, newLoc);
        |          }
        |
        |          window.dispatchEvent(new Event(DYNAMIC_PAGE_LOAD));
        |          if (url.hash) {
        |            let hashId = url.hash.slice(1);
        |            try {
        |              hashId = decodeURIComponent(hashId);
        |            } catch (_err) {}
        |            const targetEl = document.getElementById(hashId);
        |            if (targetEl) {
        |              targetEl.scrollIntoView();
        |            }
        |          } else {
        |            document
        |              .querySelector("#main")
        |              .scrollTo({ top: 0, left: 0, behavior: "instant" });
        |          }
        |        })
        |        .catch(() => {
        |          window.location.assign(href);
        |        });""".stripMargin

    val oldHashButtonToggle =
      """        const btn = selected.querySelector(".icon-button");
        |        btn.classList.toggle("expand");
        |        btn.classList.toggle("expanded");""".stripMargin

    val newHashButtonToggle =
      """        const btn = selected.querySelector(".icon-button");
        |        if (btn) {
        |          btn.classList.toggle("expand");
        |          btn.classList.toggle("expanded");
        |        }""".stripMargin

    val oldHljsHighlight =
      """  document.querySelectorAll("pre code").forEach((el) => {
        |    hljs.highlightBlock(el);
        |  });""".stripMargin

    val newHljsHighlight =
      """  document.querySelectorAll("pre code").forEach((el) => {
        |    if (!el.classList.contains("hljs")) {
        |      hljs.highlightBlock(el);
        |    }
        |  });""".stripMargin

    val oldHljsAliases =
      """hljs.registerAliases(["dotty", "scala3"], "scala");"""
    val newHljsAliases =
      """hljs.registerAliases(["dotty", "scala3", "sbt"], "scala");"""

    val patches: Seq[(String, String, String)] = Seq(
      ("loadPageState pathToRoot sync", oldLoadPageState, newLoadPageState),
      ("API expander tagName check", oldExpanderCheck, newExpanderCheck),
      ("SPA navigation $.get -> fetch", oldSpaNavigation, newSpaNavigation),
      ("hash anchor null-safe .icon-button", oldHashButtonToggle, newHashButtonToggle),
      ("idempotent hljs.highlightBlock", oldHljsHighlight, newHljsHighlight),
      ("hljs sbt alias registration", oldHljsAliases, newHljsAliases)
    )

    val (patched, applied) = patches.foldLeft((normalized, Vector.empty[String])) {
      case ((content, names), (label, target, replacement)) =>
        if content.contains(target) then (content.replace(target, replacement), names :+ label)
        else (content, names)
    }

    if patched.contains("$.get(") then
      sys.error(
        s"Failed to patch jQuery `$$.get(` in ${uxPath.toAbsolutePath}; upstream Scaladoc ux.js format changed."
      )

    if applied.nonEmpty then
      val finalContent = if usesCrlf then patched.replace("\n", "\r\n") else patched
      Files.writeString(uxPath, finalContent, StandardCharsets.UTF_8)
      log.info(s"[docs] Patched scripts/ux.js (${applied.mkString(", ")})")

  private def decodeUrlSegment(raw: String): String =
    try URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.UTF_8)
    catch case _: IllegalArgumentException => raw

  private def unescapeHtmlEntities(raw: String): String =
    raw
      .replace("&quot;", "\"")
      .replace("&#34;", "\"")
      .replace("&#39;", "'")
      .replace("&apos;", "'")
      .replace("&lt;", "<")
      .replace("&gt;", ">")
      .replace("&amp;", "&")

  private def stripNonMarkupRegions(html: String): String =
    val withoutComments = htmlCommentPattern.replaceAllIn(html, "")
    htmlScriptOrStylePattern.replaceAllIn(
      withoutComments,
      m => java.util.regex.Matcher.quoteReplacement(m.group(1) + m.group(3))
    )

  private def extractIds(html: String): Set[String] =
    val cleaned = stripNonMarkupRegions(html)
    idAttrPattern
      .findAllMatchIn(cleaned)
      .flatMap { m =>
        Option(m.group(1)).orElse(Option(m.group(2))).map(unescapeHtmlEntities).filter(_.nonEmpty)
      }
      .toSet

  private def extractLinks(html: String): Vector[(String, String)] =
    val cleaned = stripNonMarkupRegions(html)
    htmlAttrPattern
      .findAllMatchIn(cleaned)
      .flatMap { m =>
        val attr = m.group(1).toLowerCase(Locale.ROOT)
        Option(m.group(2))
          .orElse(Option(m.group(3)))
          .map(v => (attr, unescapeHtmlEntities(v).trim))
      }
      .toVector

  private def shouldSkipTarget(rawTarget: String): Boolean =
    rawTarget.isEmpty ||
      rawTarget.startsWith("//") ||
      externalSchemePattern.matches(rawTarget)

  private def splitTarget(rawTarget: String): (String, Option[String]) =
    val hashIdx = rawTarget.indexOf('#')
    val (beforeHash, fragment) =
      if hashIdx >= 0 then
        val frag = rawTarget.substring(hashIdx + 1)
        (rawTarget.substring(0, hashIdx), if frag.nonEmpty then Some(frag) else None)
      else (rawTarget, None)
    val queryIdx = beforeHash.indexOf('?')
    val pathPart = if queryIdx >= 0 then beforeHash.substring(0, queryIdx) else beforeHash
    (pathPart, fragment)

  private def resolveSafeInternalTarget(
      rootPath: Path,
      realRoot: Path,
      sourceFile: Path,
      relSource: String,
      attr: String,
      rawTarget: String,
      pathPart: String
  ): Either[String, Path] =
    if pathPart.isEmpty then Right(sourceFile)
    else
      val decoded = decodeUrlSegment(pathPart)
      if decoded.startsWith("/") then
        Left(
          s"$relSource: root-relative $attr=\"$rawTarget\" is unsupported for GitHub Pages subpath hosting (use a relative path)"
        )
      else
        Option(sourceFile.getParent) match
          case None =>
            Left(s"$relSource: cannot resolve parent directory for $attr=\"$rawTarget\"")
          case Some(parentDir) =>
            val candidateOpt: Either[String, Path] =
              try Right(parentDir.resolve(decoded).normalize())
              catch
                case ex: InvalidPathException =>
                  Left(s"$relSource: invalid path in $attr=\"$rawTarget\": ${ex.getMessage}")
            candidateOpt.flatMap { normalized =>
              if !normalized.startsWith(rootPath) then
                Left(s"$relSource: $attr=\"$rawTarget\" escapes site root")
              else
                val resolvedFileOpt: Either[String, Path] =
                  if Files.isDirectory(normalized) then
                    val idxHtml = normalized.resolve("index.html")
                    if Files.isRegularFile(idxHtml) then Right(idxHtml)
                    else
                      Left(
                        s"$relSource: broken directory $attr=\"$rawTarget\" (missing index.html)"
                      )
                  else if Files.isRegularFile(normalized) then Right(normalized)
                  else Left(s"$relSource: broken internal $attr=\"$rawTarget\"")
                resolvedFileOpt.flatMap { file =>
                  try
                    val realFile = file.toRealPath()
                    if !realFile.startsWith(realRoot) then
                      Left(s"$relSource: symlink target in $attr=\"$rawTarget\" escapes site root")
                    else Right(file)
                  catch
                    case ex: Throwable =>
                      Left(
                        s"$relSource: unreadable target for $attr=\"$rawTarget\": ${ex.getMessage}"
                      )
                }
            }

  /** Check for lost links and source directives that a link-crawler cannot see. */
  private def guideErrors(root: Path, contents: Map[Path, String]): Vector[String] =
    val errors = Vector.newBuilder[String]
    val start = "guides/getting-started.html"
    val html = contents.getOrElse(root.resolve(start), "")
    val targets = extractLinks(html).collect { case ("href", target) => target }.toSet
    for symbol <- Seq("Decider", "testing/Given$") do
      val href = s"../api/moonrockz/eventing/$symbol.html"
      if !targets.contains(href) then errors += s"$start: missing API link $href"
    if !html.contains("""<span class="keyword">import</span>""") then
      errors += s"$start: missing highlighted Scala example"
    for
      (file, page) <- contents
      if file == root.resolve("index.html") || file.startsWith(root.resolve("guides"))
    do
      val relative = root.relativize(file)
      val entry = relative.toString
      val api = apiDirectory(relative)
      val links = extractLinks(page)
      if !links.contains("href" -> api) && !links.contains("href" -> (api + "index.html")) then
        errors += s"$entry: missing API index link"
      if !page.contains("helium/site/laika-helium.css") then
        errors += s"$entry: missing Laika stylesheet"
      if page.contains("[[moonrockz.") || page.contains("sc:nocompile") || page.contains(
          "---\ntitle:"
        )
      then errors += s"$entry: unresolved guide markup"
    errors.result()

  /** Verifies a generated site directory for required entry pages, all published module APIs,
    * non-empty search metadata, and zero broken internal links or local anchors.
    */
  def verifySite(siteDir: File, assembled: Boolean = true): Either[Vector[String], String] =
    val rootPath = siteDir.toPath.toAbsolutePath.normalize()

    if !Files.isDirectory(rootPath) then
      Left(Vector(s"Docs site output directory does not exist: $rootPath"))
    else
      val realRoot = rootPath.toRealPath()
      val requiredErrors: Vector[String] =
        (requiredEntryFiles ++ requiredApiFiles).toVector.flatMap { rel =>
          val target = rootPath.resolve(rel)
          if !Files.isRegularFile(target) then Vector(s"missing required docs site file: $rel")
          else if Files.size(target) == 0L then Vector(s"required docs site file is empty: $rel")
          else Vector.empty
        }

      val htmlFiles = collectFilesWithSuffix(rootPath, ".html")
      val htmlPresenceErrors =
        if htmlFiles.isEmpty then Vector(s"no HTML files generated under $rootPath")
        else Vector.empty

      val htmlContents: Map[Path, String] = htmlFiles.map { file =>
        val normalized = file.toAbsolutePath.normalize()
        normalized -> Files.readString(normalized, StandardCharsets.UTF_8)
      }.toMap

      val idsByFile: Map[Path, Set[String]] = htmlContents.map { case (path, content) =>
        path -> extractIds(content)
      }

      @tailrec
      def checkFileLinks(
          sourceFile: Path,
          relSource: String,
          links: Vector[(String, String)],
          idx: Int,
          acc: Vector[String]
      ): Vector[String] =
        if idx >= links.length then acc
        else
          val (attr, rawTarget) = links(idx)
          val nextAcc =
            if shouldSkipTarget(rawTarget) then acc
            else
              val (pathPart, fragmentOpt) = splitTarget(rawTarget)
              resolveSafeInternalTarget(
                rootPath = rootPath,
                realRoot = realRoot,
                sourceFile = sourceFile,
                relSource = relSource,
                attr = attr,
                rawTarget = rawTarget,
                pathPart = pathPart
              ) match
                case Left(err)         => acc :+ err
                case Right(targetFile) =>
                  val isHtmlTarget =
                    Option(targetFile.getFileName).exists(_.toString.endsWith(".html"))
                  fragmentOpt match
                    case Some(rawFrag) if isHtmlTarget =>
                      val decodedFrag = decodeUrlSegment(rawFrag)
                      val targetIds = idsByFile.getOrElse(targetFile, Set.empty)
                      if targetIds.contains(rawFrag) || targetIds.contains(decodedFrag) then acc
                      else
                        acc :+ s"$relSource: broken fragment $attr=\"$rawTarget\" (no id=\"$decodedFrag\" in ${rootPath.relativize(targetFile)})"
                    case _ => acc

          checkFileLinks(sourceFile, relSource, links, idx + 1, nextAcc)

      val (scriptErrors, registeredHljsLangs) = verifyRuntimeScripts(rootPath)

      val linkErrors = htmlFiles.flatMap { file =>
        val normalized = file.toAbsolutePath.normalize()
        val relSource = rootPath.relativize(normalized).toString
        val content = htmlContents.getOrElse(normalized, "")
        val links = extractLinks(content)
        val fileLinkErrors = checkFileLinks(normalized, relSource, links, 0, Vector.empty)
        val fileHighlightErrors =
          if registeredHljsLangs.nonEmpty then
            verifyCodeBlockHighlighting(relSource, content, registeredHljsLangs)
          else Vector.empty
        fileLinkErrors ++ fileHighlightErrors
      }

      val guideChecks = if assembled then guideErrors(rootPath, htmlContents) else Vector.empty
      val allErrors =
        requiredErrors ++ htmlPresenceErrors ++ scriptErrors ++ linkErrors ++ guideChecks
      if allErrors.nonEmpty then Left(allErrors)
      else
        Right(
          s"PASS: docs site verified (${htmlFiles.size} HTML files, ${requiredEntryFiles.size} entry/guide pages, ${requiredApiFiles.size} module API targets, 0 broken internal links, 0 script/highlighting regressions)"
        )

  private def verifyRuntimeScripts(rootPath: Path): (Vector[String], Set[String]) =
    val uxPath = rootPath.resolve("scripts/ux.js")
    val hljsPath = rootPath.resolve("hljs/highlight.pack.js")
    val errors = Vector.newBuilder[String]
    val langs = Set.newBuilder[String]

    if !Files.isRegularFile(uxPath) then errors += "missing required docs script: scripts/ux.js"
    else
      val uxContent = Files.readString(uxPath, StandardCharsets.UTF_8)
      if !uxContent.contains("""!parsedDocument.querySelector("#main")""") then
        errors += "scripts/ux.js is missing the full navigation fallback for Laika pages"
      if uxContent.contains("$.get(") then
        errors += "scripts/ux.js contains unpatched jQuery `$.get(` call (jQuery is not loaded; breaks all internal navigation)"
      if uxContent.contains("!e.target.tagName ===") then
        errors += "scripts/ux.js contains `!e.target.tagName ===` precedence bug (breaks API member expansion)"
      hljsRegisterLangPattern
        .findAllMatchIn(uxContent)
        .foreach(m => langs += m.group(1).toLowerCase(Locale.ROOT))
      hljsRegisterAliasesPattern
        .findAllMatchIn(uxContent)
        .foreach { m =>
          quotedStringPattern
            .findAllMatchIn(m.group(1))
            .foreach(q => langs += q.group(1).toLowerCase(Locale.ROOT))
        }

    if !Files.isRegularFile(hljsPath) then
      errors += "missing required Highlight.js bundle: hljs/highlight.pack.js"
    else
      val hljsContent = Files.readString(hljsPath, StandardCharsets.UTF_8)
      hljsRegisterLangPattern
        .findAllMatchIn(hljsContent)
        .foreach(m => langs += m.group(1).toLowerCase(Locale.ROOT))

    (errors.result(), langs.result())

  private def verifyCodeBlockHighlighting(
      relSource: String,
      html: String,
      registeredLangs: Set[String]
  ): Vector[String] =
    val cleaned = stripNonMarkupRegions(html)
    preCodeLangPattern
      .findAllMatchIn(cleaned)
      .flatMap { m =>
        val classes = Option(m.group(1)).orElse(Option(m.group(2))).getOrElse("")
        val innerHtml = Option(m.group(3)).getOrElse("")
        languageClassPattern.findFirstMatchIn(classes) match
          case None            => Vector.empty
          case Some(langMatch) =>
            val lang = langMatch.group(1).toLowerCase(Locale.ROOT)
            if !registeredLangs.contains(lang) then
              Vector(
                s"$relSource: code fence language '$lang' is not registered in Highlight.js (syntax highlighting will fail)"
              )
            else if lang == "shell" then
              val plainText = unescapeHtmlEntities(htmlTagPattern.replaceAllIn(innerHtml, ""))
              if shellPromptLinePattern.findFirstIn(plainText).isEmpty then
                Vector(
                  s"$relSource: code fence language 'shell' has no shell prompt prefix ($$ / % / >); Highlight.js 'shell' is Shell Session and will not highlight bare commands (use 'bash')"
                )
              else Vector.empty
            else Vector.empty
      }
      .toVector

  /** Verifies `siteDir`, logging the pass summary or logging up to 50 errors and aborting the sbt
    * task/command.
    */
  def verifySiteOrFail(siteDir: File, log: Logger, assembled: Boolean = true): Unit =
    verifySite(siteDir, assembled) match
      case Right(summary) =>
        log.info(summary)
      case Left(errs) =>
        errs.take(50).foreach(e => log.error(s"[checkDocsSite] $e"))
        if errs.size > 50 then log.error(s"[checkDocsSite] ... and ${errs.size - 50} more error(s)")
        sys.error(s"Docs site verification failed with ${errs.size} error(s).")

  private def runVerifyDocsSiteDir(state: State, args: Seq[String]): State =
    if args.size > 1 then
      sys.error(
        s"verifyDocsSiteDir accepts at most one directory argument, got: ${args.mkString(" ")}"
      )
    val dir = args.headOption match
      case Some(path) => new File(path)
      case None       =>
        val base = Project.extract(state).get(ThisBuild / baseDirectory)
        base / "target" / "docs-site"
    verifySiteOrFail(dir, state.log)
    state
end DocsSitePlugin
