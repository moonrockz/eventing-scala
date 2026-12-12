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

/** Pure Scala sbt plugin generating and verifying the unified Scaladoc 3 static documentation site
  * (`buildDocsSite` and `checkDocsSite`) across all nine published modules (`CODING_STANDARDS.md`
  * section 5).
  *
  * Generates:
  *   - Static landing page and Markdown guides from `docs/` (`-siteroot docs`) with Scala 3
  *     `-snippet-compiler:compile` typechecking every prose Scala code fence.
  *   - Unified API reference under `api/` (`-Yapi-subdirectory`) from the Scala.js TASTy outputs of
  *     all nine published modules (`eventing-core`, `eventing-testkit`, `eventing-conformance`,
  *     `eventing-memory`, `eventing-jsonl`, `eventing-sqlite`, `eventing-postgres`,
  *     `eventing-indexeddb-core`, `eventing-indexeddb`).
  *
  * Verifies (`checkDocsSite` / `verifySite`):
  *   - Required entry pages (`index.html`, `api/index.html`, `scripts/searchData.js`, and all guide
  *     pages).
  *   - All nine published package namespaces and representative API HTML files under `api/`.
  *   - Zero root-relative `/` paths (incompatible with GitHub Pages subpath hosting), zero broken
  *     internal relative `href` / `src` links, zero path-traversal or symlink escapes, and zero
  *     broken local `#fragment` anchors across every generated `.html` file.
  */
object DocsSitePlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  object autoImport:
    val buildDocsSite =
      taskKey[File]("Build the unified Scaladoc 3 documentation site into target/docs-site")
    val checkDocsSite =
      taskKey[Unit]("Build and verify the unified Scaladoc 3 documentation site and all links")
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
      "-source-links:github://moonrockz/eventing-scala/main",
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

    outputDir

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

  /** Verifies a generated Scaladoc 3 site directory for required entry pages, all nine published
    * module APIs, non-empty search metadata, and zero broken internal links or local anchors.
    */
  def verifySite(siteDir: File): Either[Vector[String], String] =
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

      val linkErrors = htmlFiles.flatMap { file =>
        val normalized = file.toAbsolutePath.normalize()
        val relSource = rootPath.relativize(normalized).toString
        val content = htmlContents.getOrElse(normalized, "")
        val links = extractLinks(content)
        checkFileLinks(normalized, relSource, links, 0, Vector.empty)
      }

      val allErrors = requiredErrors ++ htmlPresenceErrors ++ linkErrors
      if allErrors.nonEmpty then Left(allErrors)
      else
        Right(
          s"PASS: docs site verified (${htmlFiles.size} HTML files, ${requiredEntryFiles.size} entry/guide pages, ${requiredApiFiles.size} module API targets, 0 broken internal links)"
        )

  /** Verifies `siteDir`, logging the pass summary or logging up to 50 errors and aborting the sbt
    * task/command.
    */
  def verifySiteOrFail(siteDir: File, log: Logger): Unit =
    verifySite(siteDir) match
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
