import java.io.{ByteArrayInputStream, File}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Duration
import java.util.Comparator
import java.util.zip.{ZipEntry, ZipFile, ZipOutputStream}
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.{Element, Node, NodeList}
import sbt.*
import sbt.Keys.*
import sbt.internal.util.MessageOnlyException
import sbtrelease.Compat.FailureCommand
import sbtrelease.ReleasePlugin.autoImport.*
import sbtrelease.ReleaseStateTransformations.{
  checkSnapshotDependencies,
  globalVersionString,
  inquireVersions,
  publishArtifacts,
  pushChanges,
  setReleaseVersion,
  tagRelease
}
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.sys.process.{Process, ProcessLogger}
import scala.util.Try

/** Pure Scala sbt plugin for Maven Central staging verification and release lifecycle automation
  * (`CODING_STANDARDS.md` section 5).
  *
  * The `release` command of sbt-release prepares the release branch with [[PrepareProcess]]. The
  * Maven Central upload is not a release step: `.github/workflows/release.yml` runs it.
  */
object ReleasePlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements
  override def requires: Plugins = sbtrelease.ReleasePlugin

  val OrganizationGroupId: String = "io.github.moonrockz"
  val OrganizationDisplayName: String = "Moonrockz"
  val RepoUrl: String = "https://github.com/moonrockz/eventing-scala"
  val RepoSlug: String = "moonrockz/eventing-scala"
  val MavenCentralBaseUrl: String = "https://repo1.maven.org/maven2"
  val GettingStartedRelPath: String = "docs/_docs/guides/getting-started.md"

  private val semVerPattern = "\\A(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\z".r
  private val versionSbtPattern =
    """\AThisBuild\s*/\s*version\s*:=\s*"([^"]+)"\s*\z""".r
  private val gettingStartedVersionPattern =
    """val eventingVersion = "([^"]+)"""".r

  /** Strict canonical `MAJOR.MINOR.PATCH` semantic version (permits unpublished scaffold `0.0.0`).
    */
  final case class SemVer private (major: Int, minor: Int, patch: Int):
    def formatted: String = s"$major.$minor.$patch"
    def isScaffold: Boolean = major == 0 && minor == 0 && patch == 0

  object SemVer:
    def parse(text: String): Either[ReleaseError, SemVer] =
      text.trim match
        case semVerPattern(maj, min, pat) =>
          (maj.toIntOption, min.toIntOption, pat.toIntOption) match
            case (Some(ma), Some(mi), Some(pa)) => Right(SemVer(ma, mi, pa))
            case _                              =>
              Left(ReleaseError.InvalidVersion(text, "version components exceed Int range"))
        case other =>
          Left(
            ReleaseError.InvalidVersion(
              other,
              "expected canonical X.Y.Z without leading zeros, v prefix, or prerelease suffix"
            )
          )

  /** Non-zero release semantic version (rejects unpublished scaffold `0.0.0`). */
  final case class ReleaseVersion private (semver: SemVer):
    def formatted: String = semver.formatted
    def tag: String = s"v${semver.formatted}"

  object ReleaseVersion:
    def parse(text: String): Either[ReleaseError, ReleaseVersion] =
      SemVer.parse(text).flatMap(fromSemVer)

    def fromSemVer(sv: SemVer): Either[ReleaseError, ReleaseVersion] =
      if sv.isScaffold then Left(ReleaseError.ScaffoldVersionForbidden(sv.formatted))
      else Right(ReleaseVersion(sv))

  final case class PublishedArtifact(moduleName: String, platformSuffix: String):
    def artifactId: String = s"$moduleName$platformSuffix"

  val ThreeTargetModules: Seq[String] = Seq(
    "eventing-core",
    "eventing-testkit",
    "eventing-conformance",
    "eventing-memory",
    "eventing-jsonl",
    "eventing-sqlite",
    "eventing-postgres",
    "eventing-indexeddb-core",
    "eventing-git-core"
  )

  val PlatformSuffixes: Seq[String] = Seq("_3", "_sjs1_3", "_native0.5_3")

  val PublishedArtifacts: Seq[PublishedArtifact] =
    ThreeTargetModules.flatMap(m => PlatformSuffixes.map(s => PublishedArtifact(m, s))) :+
      PublishedArtifact("eventing-indexeddb", "_sjs1_3") :+
      PublishedArtifact("eventing-git", "_3")

  // These two releases predate both Git modules. Staging always checks the current build.
  private def artifactsForStatus(version: ReleaseVersion): Seq[PublishedArtifact] =
    version.tag match
      case "v0.5.0" | "v0.6.0" =>
        PublishedArtifacts.filterNot(a =>
          Set("eventing-git", "eventing-git-core").contains(a.moduleName)
        )
      case _ => PublishedArtifacts

  val ExpectedArtifactIds: Set[String] = PublishedArtifacts.map(_.artifactId).toSet

  enum ReleaseError:
    case InvalidVersion(input: String, reason: String)
    case InvalidArgument(argument: String, reason: String)
    case ScaffoldVersionForbidden(version: String)
    case VersionMismatch(expected: String, actual: String)
    case MissingFile(path: String)
    case MalformedVersionFile(path: String, detail: String)
    case MissingChangelogSection(version: String)
    case UnfinishedHighlights(version: String)
    case GettingStartedVersionMismatch(expected: String, actual: String)
    case StagingViolation(coordinate: String, detail: String)
    case PreconditionFailed(detail: String)
    case ExternalCommandFailed(command: String, exitCode: Int, output: String)

  extension (error: ReleaseError)
    def message: String = error match
      case ReleaseError.InvalidVersion(input, reason) =>
        s"Invalid version '$input': $reason"
      case ReleaseError.InvalidArgument(argument, reason) =>
        s"Invalid argument '$argument': $reason"
      case ReleaseError.ScaffoldVersionForbidden(version) =>
        s"Version $version is the unpublished scaffold and cannot be released"
      case ReleaseError.VersionMismatch(expected, actual) =>
        s"Requested version $expected differs from version.sbt version $actual"
      case ReleaseError.MissingFile(path) =>
        s"Missing required file: $path"
      case ReleaseError.MalformedVersionFile(path, detail) =>
        s"Malformed version file $path: $detail"
      case ReleaseError.MissingChangelogSection(version) =>
        s"CHANGELOG.md has no section for version $version"
      case ReleaseError.UnfinishedHighlights(version) =>
        s"CHANGELOG.md section $version still contains the '<!-- Highlights:' placeholder or is empty"
      case ReleaseError.GettingStartedVersionMismatch(expected, actual) =>
        s"$GettingStartedRelPath has eventingVersion=$actual, expected $expected"
      case ReleaseError.StagingViolation(coordinate, detail) =>
        s"Staging violation [$coordinate]: $detail"
      case ReleaseError.PreconditionFailed(detail) =>
        s"Release precondition failed: $detail"
      case ReleaseError.ExternalCommandFailed(command, exitCode, output) =>
        s"Command '$command' failed with exit code $exitCode: $output"

  final case class StageVerifyOptions(
      expectedVersion: Option[SemVer],
      verifyGpg: Boolean,
      allowScaffold: Boolean
  )

  final case class StageReport(
      version: SemVer,
      artifactCount: Int,
      verifiedFileCount: Int,
      verifiedSignatureCount: Int
  )

  private final case class CommandOutput(exitCode: Int, stdout: String, stderr: String)

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands ++= Seq(
      Command.command("cleanSonaStaging")(runCleanSonaStaging),
      Command.args(
        "releaseStageVerify",
        "[--version=<X.Y.Z>] [--verify-gpg=true|false] [--allow-scaffold=true|false]"
      )(runReleaseStageVerify),
      Command.command("releaseSuggestVersion")(runReleaseSuggestVersion),
      Command.args("releaseValidate", "[X.Y.Z]")(runReleaseValidate),
      Command.args("releaseNotes", "<X.Y.Z>")(runReleaseNotes),
      Command.args("releaseGithub", "<X.Y.Z>")(runReleaseGithub),
      Command.args("releaseStatus", "[X.Y.Z]")(runReleaseStatus),
      Command.command("releaseSelfTest")(runReleaseSelfTest)
    )
  )

  // Set these on every project. The default sbt-release process tags, publishes and pushes, so no
  // project may keep it.
  override lazy val projectSettings: Seq[Setting[?]] = Seq(
    releaseProcess := PrepareProcess,
    releaseVersionFile := (ThisBuild / baseDirectory).value / "version.sbt",
    releaseVersion := {
      val baseDir = (ThisBuild / baseDirectory).value
      val currentState = state.value
      _ => orAbort(currentState, suggestVersion(baseDir)).stripPrefix("v")
    },
    // `version.sbt` keeps the released version until the next release PR: there is no -SNAPSHOT.
    releaseNextVersion := identity
  )

  def parseVersionSbt(content: String, path: String): Either[ReleaseError, SemVer] =
    content.trim match
      case versionSbtPattern(raw) => SemVer.parse(raw)
      case _                      =>
        Left(
          ReleaseError.MalformedVersionFile(
            path,
            """expected single line: ThisBuild / version := "X.Y.Z""""
          )
        )

  def extractChangelogSection(changelogText: String, version: String): Option[String] =
    val targetPrefix = s"## [$version]"
    val lines = changelogText.linesIterator.toList

    @tailrec
    def findStart(rest: List[String]): Option[List[String]] =
      rest match
        case Nil          => None
        case head :: tail =>
          if head == targetPrefix || head.startsWith(s"$targetPrefix ") then Some(tail)
          else findStart(tail)

    findStart(lines).map { afterHeader =>
      val bodyLines = afterHeader.takeWhile(line => !line.startsWith("## ["))
      bodyLines.mkString("\n").trim
    }

  def hasFinishedHighlights(sectionBody: String): Boolean =
    val trimmed = sectionBody.trim
    trimmed.nonEmpty && !trimmed.contains("<!-- Highlights:")

  def extractGettingStartedVersion(markdown: String): Option[String] =
    gettingStartedVersionPattern.findFirstMatchIn(markdown).map(_.group(1))

  def rewriteGettingStartedVersion(
      markdown: String,
      version: ReleaseVersion
  ): Either[ReleaseError, String] =
    gettingStartedVersionPattern.findFirstMatchIn(markdown) match
      case None =>
        Left(ReleaseError.GettingStartedVersionMismatch(version.formatted, "<missing>"))
      case Some(m) =>
        val replacement = s"""val eventingVersion = "${version.formatted}""""
        val updated =
          markdown.substring(0, m.start) + replacement + markdown.substring(m.end)
        Right(updated)

  def validateReleaseState(
      versionSbtText: String,
      versionSbtPath: String,
      changelogText: String,
      gettingStartedText: String,
      requestedVersion: Option[String]
  ): Either[ReleaseError, (ReleaseVersion, String)] =
    for
      semVer <- parseVersionSbt(versionSbtText, versionSbtPath)
      relVer <- ReleaseVersion.fromSemVer(semVer)
      _ <- requestedVersion match
        case Some(req) if req.trim != relVer.formatted =>
          Left(ReleaseError.VersionMismatch(req.trim, relVer.formatted))
        case _ => Right(())
      body <- extractChangelogSection(changelogText, relVer.formatted)
        .toRight(ReleaseError.MissingChangelogSection(relVer.formatted))
      _ <-
        if hasFinishedHighlights(body) then Right(())
        else Left(ReleaseError.UnfinishedHighlights(relVer.formatted))
      _ <- extractGettingStartedVersion(gettingStartedText) match
        case Some(found) if found == relVer.formatted => Right(())
        case Some(other)                              =>
          Left(ReleaseError.GettingStartedVersionMismatch(relVer.formatted, other))
        case None =>
          Left(ReleaseError.GettingStartedVersionMismatch(relVer.formatted, "<missing>"))
    yield (relVer, body)

  def renderReleaseNotes(version: ReleaseVersion, sectionBody: String): String =
    val ver = version.formatted
    val threeTargetLines = ThreeTargetModules
      .map(m => s"""  "$OrganizationGroupId" %% "$m" % "$ver",""")
      .mkString("\n")
    s"""# eventing-scala ${version.tag}
       |
       |${sectionBody.trim}
       |
       |## Maven Central artifacts
       |
       |Add `eventing-core` and only the adapters or test kits that your project needs (`%%` in sbt 2; `%%%` for cross-projects in sbt 1):
       |
       |```sbt
       |libraryDependencies ++= Seq(
       |$threeTargetLines
       |  // Scala.js only:
       |  "$OrganizationGroupId" %% "eventing-indexeddb" % "$ver"
       |)
       |```
       |""".stripMargin

  def parseStageVerifyArgs(args: Seq[String]): Either[ReleaseError, StageVerifyOptions] =
    @tailrec
    def loop(
        remaining: List[String],
        version: Option[SemVer],
        verifyGpg: Boolean,
        allowScaffold: Boolean
    ): Either[ReleaseError, StageVerifyOptions] =
      remaining match
        case Nil =>
          Right(StageVerifyOptions(version, verifyGpg, allowScaffold))
        case arg :: rest if arg.startsWith("--version=") =>
          val rawValue = arg.stripPrefix("--version=").trim
          SemVer.parse(rawValue) match
            case Right(parsed) => loop(rest, Some(parsed), verifyGpg, allowScaffold)
            case Left(err)     => Left(err)
        case arg :: rest if arg.startsWith("--verify-gpg=") =>
          arg.stripPrefix("--verify-gpg=").trim.toLowerCase match
            case "true"  => loop(rest, version, verifyGpg = true, allowScaffold)
            case "false" => loop(rest, version, verifyGpg = false, allowScaffold)
            case other   =>
              Left(ReleaseError.InvalidArgument(arg, s"expected true or false, got '$other'"))
        case arg :: rest if arg.startsWith("--allow-scaffold=") =>
          arg.stripPrefix("--allow-scaffold=").trim.toLowerCase match
            case "true"  => loop(rest, version, verifyGpg, allowScaffold = true)
            case "false" => loop(rest, version, verifyGpg, allowScaffold = false)
            case other   =>
              Left(ReleaseError.InvalidArgument(arg, s"expected true or false, got '$other'"))
        case other :: _ =>
          Left(
            ReleaseError.InvalidArgument(
              other,
              "expected [--version=X.Y.Z] [--verify-gpg=true|false] [--allow-scaffold=true|false]"
            )
          )

    loop(args.toList, version = None, verifyGpg = false, allowScaffold = false)

  def expectedFilesForArtifact(artifactId: String, version: String): Set[String] =
    val bases = Seq(
      s"$artifactId-$version.jar",
      s"$artifactId-$version-sources.jar",
      s"$artifactId-$version-javadoc.jar",
      s"$artifactId-$version.pom"
    )
    val suffixes = Seq("", ".asc", ".md5", ".sha1")
    bases.flatMap(base => suffixes.map(s => s"$base$s")).toSet

  private def childElements(parent: Element, tagName: String): Seq[Element] =
    val nodes: NodeList = parent.getChildNodes
    (0 until nodes.getLength).flatMap { idx =>
      nodes.item(idx) match
        case el: Element if el.getNodeType == Node.ELEMENT_NODE && el.getTagName == tagName =>
          Seq(el)
        case _ => Seq.empty
    }

  private def firstChildText(parent: Element, tagName: String): Option[String] =
    childElements(parent, tagName).headOption.map(_.getTextContent.trim).filter(_.nonEmpty)

  private def parseXmlSecure(xmlText: String, coordinate: String): Either[ReleaseError, Element] =
    try
      val factory = DocumentBuilderFactory.newInstance()
      factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
      factory.setFeature("http://xml.org/sax/features/external-general-entities", false)
      factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false)
      factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false)
      factory.setXIncludeAware(false)
      factory.setExpandEntityReferences(false)
      val builder = factory.newDocumentBuilder()
      val stream = new ByteArrayInputStream(xmlText.getBytes(StandardCharsets.UTF_8))
      val doc = builder.parse(stream)
      Option(doc.getDocumentElement) match
        case Some(root) => Right(root)
        case None       =>
          Left(ReleaseError.StagingViolation(coordinate, "POM XML has no root element"))
    catch
      case ex: Exception =>
        Left(
          ReleaseError.StagingViolation(coordinate, s"Failed to parse POM XML: ${ex.getMessage}")
        )

  /** Structurally validate a generated Maven Central POM XML document. */
  def verifyPomXml(
      expectedArtifactId: String,
      expectedVersion: String,
      xmlText: String
  ): Either[List[ReleaseError], Unit] =
    val coord = s"$OrganizationGroupId:$expectedArtifactId:$expectedVersion"
    parseXmlSecure(xmlText, coord) match
      case Left(err)      => Left(List(err))
      case Right(project) =>
        def checkEq(tag: String, expected: String): List[ReleaseError] =
          firstChildText(project, tag) match
            case Some(actual) if actual == expected => Nil
            case Some(actual)                       =>
              List(
                ReleaseError.StagingViolation(
                  coord,
                  s"POM <$tag> was '$actual', expected '$expected'"
                )
              )
            case None =>
              List(ReleaseError.StagingViolation(coord, s"POM missing required <$tag>"))

        def checkNonEmpty(tag: String): List[ReleaseError] =
          if firstChildText(project, tag).isDefined then Nil
          else List(ReleaseError.StagingViolation(coord, s"POM missing required <$tag>"))

        val orgErrors: List[ReleaseError] =
          childElements(project, "organization").headOption match
            case None =>
              List(ReleaseError.StagingViolation(coord, "POM missing <organization>"))
            case Some(org) =>
              firstChildText(org, "name") match
                case Some(name) if name == OrganizationDisplayName => Nil
                case other                                         =>
                  List(
                    ReleaseError.StagingViolation(
                      coord,
                      s"POM <organization>/<name> was '$other', expected '$OrganizationDisplayName'"
                    )
                  )

        val licenses =
          childElements(project, "licenses").flatMap(el => childElements(el, "license"))
        val licenseErrors: List[ReleaseError] =
          if licenses.isEmpty then
            List(ReleaseError.StagingViolation(coord, "POM missing <licenses>/<license>"))
          else
            val hasApache = licenses.exists { lic =>
              firstChildText(lic, "name").exists(_.contains("Apache")) &&
              firstChildText(lic, "url").isDefined
            }
            if hasApache then Nil
            else
              List(
                ReleaseError.StagingViolation(
                  coord,
                  "POM <licenses> missing Apache license with <url>"
                )
              )

        val scmErrors: List[ReleaseError] =
          childElements(project, "scm").headOption match
            case None =>
              List(ReleaseError.StagingViolation(coord, "POM missing <scm>"))
            case Some(scm) =>
              if firstChildText(scm, "url").isDefined && firstChildText(scm, "connection").isDefined
              then Nil
              else
                List(
                  ReleaseError.StagingViolation(
                    coord,
                    "POM <scm> must contain both <url> and <connection>"
                  )
                )

        val developers =
          childElements(project, "developers").flatMap(el => childElements(el, "developer"))
        val developerErrors: List[ReleaseError] =
          val hasValidDev = developers.exists { dev =>
            firstChildText(dev, "id").isDefined && firstChildText(dev, "name").isDefined
          }
          if hasValidDev then Nil
          else
            List(
              ReleaseError.StagingViolation(
                coord,
                "POM <developers> must contain at least one <developer> with <id> and <name>"
              )
            )

        val deps =
          childElements(project, "dependencies").flatMap(el => childElements(el, "dependency"))
        val depErrors: List[ReleaseError] = deps.toList.flatMap { dep =>
          val depGroup = firstChildText(dep, "groupId").getOrElse("")
          val depArtifact = firstChildText(dep, "artifactId").getOrElse("")
          val depVersion = firstChildText(dep, "version").getOrElse("")
          val directJmh =
            if depGroup == "org.openjdk.jmh" then
              List(
                ReleaseError.StagingViolation(
                  coord,
                  s"POM contains forbidden direct JMH dependency $depGroup:$depArtifact:$depVersion"
                )
              )
            else Nil
          val snapshotDep =
            if depVersion.endsWith("-SNAPSHOT") then
              List(
                ReleaseError.StagingViolation(
                  coord,
                  s"POM contains forbidden SNAPSHOT dependency $depGroup:$depArtifact:$depVersion"
                )
              )
            else Nil
          val kyoExclusion =
            if depGroup == "io.getkyo" then
              val exclusions =
                childElements(dep, "exclusions").flatMap(el => childElements(el, "exclusion"))
              val excludesJmh =
                exclusions.exists(ex => firstChildText(ex, "groupId").contains("org.openjdk.jmh"))
              if excludesJmh then Nil
              else
                List(
                  ReleaseError.StagingViolation(
                    coord,
                    s"POM Kyo dependency $depGroup:$depArtifact:$depVersion is missing <exclusion> for org.openjdk.jmh"
                  )
                )
            else Nil
          directJmh ++ snapshotDep ++ kyoExclusion
        }

        val collected = List.concat(
          checkEq("groupId", OrganizationGroupId),
          checkEq("artifactId", expectedArtifactId),
          checkEq("version", expectedVersion),
          checkNonEmpty("name"),
          checkNonEmpty("description"),
          checkEq("url", RepoUrl),
          orgErrors,
          licenseErrors,
          scmErrors,
          developerErrors,
          depErrors
        )
        if collected.isEmpty then Right(()) else Left(collected)

  private def verifyJavadocJarNoSiteGuides(
      coordinate: String,
      javadocJar: File
  ): Either[ReleaseError, Unit] =
    try
      val zip = new ZipFile(javadocJar)
      try
        val entries = zip.entries()
        @tailrec
        def loop(): Either[ReleaseError, Unit] =
          if !entries.hasMoreElements then Right(())
          else
            val name = entries.nextElement().getName
            if name.startsWith("guides/") || name.contains("/guides/") then
              Left(
                ReleaseError.StagingViolation(
                  coordinate,
                  s"javadoc jar '${javadocJar.getName}' unexpectedly contains workspace site guide entry '$name'"
                )
              )
            else loop()
        loop()
      finally zip.close()
    catch
      case ex: Exception =>
        Left(
          ReleaseError.StagingViolation(
            coordinate,
            s"Failed to inspect javadoc jar '${javadocJar.getName}': ${ex.getMessage}"
          )
        )

  private def listChildren(dir: File): Seq[File] =
    Option(dir.listFiles()).getOrElse(Array.empty[File]).toSeq.sortBy(_.getName)

  /** Verify the complete Maven Central staging tree under `stagingDir`. */
  def verifyStagingTree(
      stagingDir: File,
      expectedVersion: SemVer,
      allowScaffold: Boolean,
      verifyGpg: Boolean,
      verifySignature: (File, File) => Either[String, Unit]
  ): Either[List[ReleaseError], StageReport] =
    if expectedVersion.isScaffold && !allowScaffold then
      Left(List(ReleaseError.ScaffoldVersionForbidden(expectedVersion.formatted)))
    else if !stagingDir.isDirectory then
      Left(
        List(
          ReleaseError.StagingViolation(
            stagingDir.getPath,
            "Staging directory does not exist (run publishSigned first)"
          )
        )
      )
    else
      val groupRelPath = OrganizationGroupId.replace('.', '/')
      val groupDir = new File(stagingDir, groupRelPath)

      def checkOnlyGroupPath(current: File, segments: List[String]): List[ReleaseError] =
        segments match
          case Nil          => Nil
          case head :: tail =>
            val children = listChildren(current).toList
            val unexpectedErrors = children
              .filterNot(f => f.isDirectory && f.getName == head)
              .map { extra =>
                ReleaseError.StagingViolation(
                  extra.getPath,
                  s"Unexpected staged entry outside group '$OrganizationGroupId'"
                )
              }
            val nextErrors = children.find(f => f.isDirectory && f.getName == head) match
              case Some(nextDir) => checkOnlyGroupPath(nextDir, tail)
              case None          =>
                List(
                  ReleaseError.StagingViolation(
                    new File(current, head).getPath,
                    s"Missing staged group directory segment '$head'"
                  )
                )
            unexpectedErrors ++ nextErrors

      val pathErrors = checkOnlyGroupPath(stagingDir, OrganizationGroupId.split('.').toList)

      if !groupDir.isDirectory then
        Left(
          pathErrors :+ ReleaseError.StagingViolation(
            groupDir.getPath,
            s"Missing group directory for '$OrganizationGroupId'"
          )
        )
      else
        val foundEntries = listChildren(groupDir).toList
        val strayGroupFiles = foundEntries.filterNot(_.isDirectory).map { file =>
          ReleaseError.StagingViolation(
            file.getName,
            "Unexpected regular file directly under group directory"
          )
        }
        val foundArtifactIds = foundEntries.filter(_.isDirectory).map(_.getName).toSet
        val missingArtifactErrors = (ExpectedArtifactIds -- foundArtifactIds).toList.sorted.map {
          id => ReleaseError.StagingViolation(id, "Expected published artifact is missing")
        }
        val unexpectedArtifactErrors = (foundArtifactIds -- ExpectedArtifactIds).toList.sorted.map {
          id =>
            ReleaseError.StagingViolation(
              id,
              "Unexpected or private artifact leaked into staging directory"
            )
        }

        val verStr = expectedVersion.formatted
        val perArtifactResults: List[(List[ReleaseError], Int, Int)] =
          PublishedArtifacts.toList.map { art =>
            val artifactId = art.artifactId
            val coord = s"$OrganizationGroupId:$artifactId:$verStr"
            val artDir = new File(groupDir, artifactId)
            if !artDir.isDirectory then (Nil, 0, 0)
            else
              val versionEntries = listChildren(artDir).toList
              val extraVersionErrors = versionEntries
                .filterNot(f => f.isDirectory && f.getName == verStr)
                .map { extra =>
                  ReleaseError.StagingViolation(
                    coord,
                    s"Unexpected stale version or entry '${extra.getName}' (expected only '$verStr')"
                  )
                }
              val verDir = new File(artDir, verStr)
              if !verDir.isDirectory then
                val missingVer =
                  ReleaseError.StagingViolation(coord, s"Missing version directory '$verStr'")
                (extraVersionErrors :+ missingVer, 0, 0)
              else
                val actualFiles = listChildren(verDir).toList
                val subdirErrors = actualFiles.filter(_.isDirectory).map { sub =>
                  ReleaseError.StagingViolation(
                    coord,
                    s"Unexpected subdirectory '${sub.getName}' inside version directory"
                  )
                }
                val regularFiles = actualFiles.filter(_.isFile)
                val actualNames = regularFiles.map(_.getName).toSet
                val expectedNames = expectedFilesForArtifact(artifactId, verStr)

                val missingFileErrors = (expectedNames -- actualNames).toList.sorted.map { m =>
                  ReleaseError.StagingViolation(coord, s"Missing required file '$m'")
                }
                val extraFileErrors = (actualNames -- expectedNames).toList.sorted.map { e =>
                  ReleaseError.StagingViolation(coord, s"Unexpected extra file '$e'")
                }
                val emptyFileErrors = regularFiles
                  .filter(f => expectedNames.contains(f.getName) && f.length() <= 0L)
                  .map { f =>
                    ReleaseError.StagingViolation(coord, s"Required file '${f.getName}' is empty")
                  }

                val pomFile = new File(verDir, s"$artifactId-$verStr.pom")
                val pomErrors: List[ReleaseError] =
                  if pomFile.isFile then
                    val pomXml =
                      new String(Files.readAllBytes(pomFile.toPath), StandardCharsets.UTF_8)
                    verifyPomXml(artifactId, verStr, pomXml).swap.getOrElse(Nil)
                  else Nil

                val javadocJar = new File(verDir, s"$artifactId-$verStr-javadoc.jar")
                val javadocErrors: List[ReleaseError] =
                  if javadocJar.isFile && javadocJar.length() > 0L then
                    verifyJavadocJarNoSiteGuides(coord, javadocJar).swap.toOption.toList
                  else Nil

                val (sigErrors, verifiedSigs) =
                  if !verifyGpg then (Nil, 0)
                  else
                    val payloads = List(
                      s"$artifactId-$verStr.jar",
                      s"$artifactId-$verStr-sources.jar",
                      s"$artifactId-$verStr-javadoc.jar",
                      s"$artifactId-$verStr.pom"
                    )
                    val sigResults = payloads.map { name =>
                      val payload = new File(verDir, name)
                      val sig = new File(verDir, s"$name.asc")
                      if payload.isFile && sig.isFile then
                        verifySignature(sig, payload) match
                          case Right(()) => (Nil, 1)
                          case Left(msg) =>
                            (
                              List(
                                ReleaseError.StagingViolation(
                                  coord,
                                  s"GPG verification failed for '${sig.getName}': $msg"
                                )
                              ),
                              0
                            )
                      else (Nil, 0)
                    }
                    (sigResults.flatMap(_._1), sigResults.map(_._2).sum)

                val allArtErrors = List.concat(
                  extraVersionErrors,
                  subdirErrors,
                  missingFileErrors,
                  extraFileErrors,
                  emptyFileErrors,
                  pomErrors,
                  javadocErrors,
                  sigErrors
                )
                (allArtErrors, actualNames.intersect(expectedNames).size, verifiedSigs)
          }

        val collected = List.concat(
          pathErrors,
          strayGroupFiles,
          missingArtifactErrors,
          unexpectedArtifactErrors,
          perArtifactResults.flatMap(_._1)
        )
        if collected.nonEmpty then Left(collected)
        else
          val totalFiles = perArtifactResults.map(_._2).sum
          val totalSigs = perArtifactResults.map(_._3).sum
          Right(StageReport(expectedVersion, PublishedArtifacts.size, totalFiles, totalSigs))

  // --- Imperative shell helpers ---

  private def exec(cmd: Seq[String], cwd: File): CommandOutput =
    val out = new StringBuilder
    val err = new StringBuilder
    val logger = ProcessLogger(
      line => out.append(line).append('\n'),
      line => err.append(line).append('\n')
    )
    val exitCode = Process(cmd, cwd).!(logger)
    CommandOutput(exitCode, out.toString.trim, err.toString.trim)

  private def execOrFail(cmd: Seq[String], cwd: File): Either[ReleaseError, String] =
    val res = exec(cmd, cwd)
    if res.exitCode == 0 then Right(res.stdout)
    else
      val combined =
        Seq(res.stderr, res.stdout).filter(_.nonEmpty).mkString("\n")
      Left(ReleaseError.ExternalCommandFailed(cmd.mkString(" "), res.exitCode, combined))

  private def verifyGpgFile(sigFile: File, payloadFile: File): Either[String, Unit] =
    val res = exec(
      Seq("gpg", "--batch", "--verify", sigFile.getAbsolutePath, payloadFile.getAbsolutePath),
      sigFile.getParentFile
    )
    if res.exitCode == 0 then Right(())
    else
      Left(
        s"gpg exited with ${res.exitCode}: ${Seq(res.stderr, res.stdout).filter(_.nonEmpty).mkString(" ")}"
      )

  private def deleteRecursively(path: Path): Unit =
    if Files.exists(path) then
      val stream = Files.walk(path)
      try stream.sorted(Comparator.reverseOrder()).iterator().asScala.foreach(Files.deleteIfExists)
      finally stream.close()

  private def readTextFile(file: File): Either[ReleaseError, String] =
    if !file.isFile then Left(ReleaseError.MissingFile(file.getPath))
    else Right(new String(Files.readAllBytes(file.toPath), StandardCharsets.UTF_8))

  private def readBaseVersion(baseDir: File): Either[ReleaseError, SemVer] =
    val versionFile = new File(baseDir, "version.sbt")
    readTextFile(versionFile).flatMap(parseVersionSbt(_, versionFile.getPath))

  private def validateRepoFiles(
      baseDir: File,
      requestedVersion: Option[String]
  ): Either[ReleaseError, (ReleaseVersion, String)] =
    val versionFile = new File(baseDir, "version.sbt")
    val changelogFile = new File(baseDir, "CHANGELOG.md")
    val gettingStartedFile = new File(baseDir, GettingStartedRelPath)
    for
      versionText <- readTextFile(versionFile)
      changelogText <- readTextFile(changelogFile)
      gettingStartedText <- readTextFile(gettingStartedFile)
      validated <- validateReleaseState(
        versionSbtText = versionText,
        versionSbtPath = versionFile.getPath,
        changelogText = changelogText,
        gettingStartedText = gettingStartedText,
        requestedVersion = requestedVersion
      )
    yield validated

  // --- sbt commands ---

  private def runCleanSonaStaging(state: State): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val stagingDir = new File(baseDir, "target/sona-staging").toPath
    val bundleDir = new File(baseDir, "target/sona-bundle").toPath
    deleteRecursively(stagingDir)
    deleteRecursively(bundleDir)
    state.log.info(s"Cleaned ${stagingDir.toAbsolutePath} and ${bundleDir.toAbsolutePath}")
    state

  private def runReleaseStageVerify(state: State, args: Seq[String]): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val log = state.log

    val result: Either[List[ReleaseError], StageReport] =
      for
        opts <- parseStageVerifyArgs(args).left.map(List(_))
        expectedVer <- opts.expectedVersion match
          case Some(sv) => Right(sv)
          case None     => readBaseVersion(baseDir).left.map(List(_))
        report <- verifyStagingTree(
          stagingDir = new File(baseDir, "target/sona-staging"),
          expectedVersion = expectedVer,
          allowScaffold = opts.allowScaffold,
          verifyGpg = opts.verifyGpg,
          verifySignature = verifyGpgFile
        )
      yield report

    result match
      case Right(report) =>
        log.info(
          s"Verified Maven Central staging for ${report.version.formatted}: " +
            s"${report.artifactCount} artifacts, ${report.verifiedFileCount} files, " +
            s"${report.verifiedSignatureCount} GPG signatures."
        )
        state
      case Left(errors) =>
        errors.foreach(e => log.error(e.message))
        log.error(s"Staging verification failed with ${errors.size} violation(s).")
        state.fail

  private def suggestVersion(baseDir: File): Either[ReleaseError, String] =
    execOrFail(Seq("git-cliff", "--bumped-version"), baseDir)
      .map(_.linesIterator.map(_.trim).find(_.nonEmpty).getOrElse(""))

  private def runReleaseSuggestVersion(state: State): State =
    suggestVersion(rootDirectory(state)) match
      case Right(suggested) =>
        println(suggested)
        state
      case Left(err) =>
        state.log.error(err.message)
        state.fail

  // --- sbt-release process: prepare the release branch ---

  private def rootDirectory(state: State): File =
    Project.extract(state).get(ThisBuild / baseDirectory)

  /** Logs the error and stops the release process. sbt-release always stops on an exception, but
    * the sbt client does not show the message of an exception that a command throws.
    */
  private def abort(state: State, message: String): Nothing =
    state.log.error(message)
    throw MessageOnlyException(message)

  private def orAbort[A](state: State, result: Either[ReleaseError, A]): A =
    result.fold(err => abort(state, err.message), identity)

  private def require(condition: Boolean, detail: => String): Either[ReleaseError, Unit] =
    if condition then Right(()) else Left(ReleaseError.PreconditionFailed(detail))

  /** The version that [[inquireVersions]] stored in the state. */
  private def targetVersion(state: State): Either[ReleaseError, ReleaseVersion] =
    state
      .get(ReleaseKeys.versions)
      .toRight(ReleaseError.PreconditionFailed("The release version is not set"))
      .flatMap((releaseVersion, _) => ReleaseVersion.parse(releaseVersion))

  /** A step that uses the repository root and the target version, and keeps the state. */
  private def versionStep(
      run: (File, ReleaseVersion) => Either[ReleaseError, Unit]
  ): State => State = state =>
    orAbort(state, targetVersion(state).flatMap(run(rootDirectory(state), _)))
    state

  /** Stops the process when a step fails through `State.fail`.
    *
    * sbt-release 1.6.0 runs the next steps after such a failure in a normal sbt 2 session
    * (https://github.com/sbt/sbt-release/issues/656). Remove this function when a release of
    * sbt-release contains https://github.com/sbt/sbt-release/pull/681.
    */
  private def failFast(step: ReleaseStep): ReleaseStep =
    step.copy(action = state =>
      val next = step.action(state)
      // The failed step logged its error. `State.fail` uses up the `onFailure` handler that
      // sbt-release sets before each step.
      if next.onFailure.isEmpty || next.remainingCommands.headOption.contains(FailureCommand) then
        throw MessageOnlyException("A release step failed. The next steps did not run.")
      else next)

  private val requireSyncedMain: ReleaseStep = ReleaseStep(
    action = identity,
    check = state =>
      val baseDir = rootDirectory(state)
      orAbort(
        state,
        for
          porcelain <- execOrFail(Seq("git", "status", "--porcelain"), baseDir)
          _ <- require(porcelain.isEmpty, "release:prepare requires a clean working tree")
          branch <- execOrFail(Seq("git", "branch", "--show-current"), baseDir)
          _ <- require(
            branch == "main",
            s"release:prepare must run from main (current branch: '$branch')"
          )
          _ <- execOrFail(Seq("git", "fetch", "--tags", "origin"), baseDir)
          headSha <- execOrFail(Seq("git", "rev-parse", "HEAD"), baseDir)
          originSha <- execOrFail(Seq("git", "rev-parse", "origin/main"), baseDir)
          _ <- require(
            headSha == originSha,
            s"Update main to origin/main before preparing a release (HEAD=$headSha, origin/main=$originSha)"
          )
        yield ()
      )
      state
  )

  private val requireUnusedVersion: ReleaseStep = ReleaseStep(versionStep { (baseDir, target) =>
    for
      localTag <- execOrFail(Seq("git", "tag", "--list", target.tag), baseDir)
      remoteTag <- execOrFail(
        Seq("git", "ls-remote", "--tags", "origin", s"refs/tags/${target.tag}"),
        baseDir
      )
      current <- readBaseVersion(baseDir)
      _ <- require(
        localTag.isEmpty && remoteTag.isEmpty && current != target.semver,
        s"Version ${target.formatted} (tag ${target.tag}) already exists"
      )
    yield ()
  })

  private val createReleaseBranch: ReleaseStep = ReleaseStep(versionStep { (baseDir, target) =>
    execOrFail(Seq("git", "switch", "-c", s"release/${target.tag}"), baseDir).map(_ => ())
  })

  private val updateGettingStarted: ReleaseStep = ReleaseStep(
    action = versionStep { (baseDir, target) =>
      val guide = new File(baseDir, GettingStartedRelPath)
      for
        text <- readTextFile(guide)
        updated <- rewriteGettingStartedVersion(text, target)
      yield IO.write(guide, updated)
    },
    // Find a guide without a version before the process changes a file.
    check = state =>
      orAbort(
        state,
        readTextFile(new File(rootDirectory(state), GettingStartedRelPath)).flatMap(text =>
          extractGettingStartedVersion(text)
            .toRight(ReleaseError.PreconditionFailed(s"$GettingStartedRelPath has no version"))
        )
      )
      state
  )

  private val prependChangelog: ReleaseStep = ReleaseStep(versionStep { (baseDir, target) =>
    execOrFail(
      Seq("git-cliff", "--unreleased", "--tag", target.tag, "--prepend", "CHANGELOG.md"),
      baseDir
    ).map(_ => ())
  })

  private val showNextSteps: ReleaseStep = ReleaseStep((state: State) =>
    val version = orAbort(state, targetVersion(state))
    state.log.info(
      s"Prepared release/${version.tag} locally. Replace the highlights placeholder in CHANGELOG.md, " +
        s"run 'mise run check', 'mise run check:docs', and 'mise run release:validate -- ${version.formatted}', " +
        s"then commit 'chore(release): ${version.tag}' and open a PR."
    )
    state
  )

  // The process stops before a commit, because the maintainer must write the highlights first.
  private val PrepareSteps: Seq[ReleaseStep] = Seq(
    requireSyncedMain,
    checkSnapshotDependencies,
    inquireVersions,
    requireUnusedVersion,
    createReleaseBranch,
    setReleaseVersion,
    updateGettingStarted,
    prependChangelog,
    showNextSteps
  )

  /** The steps of `release` (`mise run release:prepare -- X.Y.Z`). */
  val PrepareProcess: Seq[ReleaseStep] = PrepareSteps.map(failFast)

  private def runReleaseValidate(state: State, args: Seq[String]): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val requested = args.toList match
      case Nil           => Right(None)
      case single :: Nil => Right(Some(single))
      case _             => Left(ReleaseError.PreconditionFailed("Usage: releaseValidate [X.Y.Z]"))

    requested.flatMap(req => validateRepoFiles(baseDir, req)) match
      case Right((ver, _)) =>
        state.log.info(s"Release validation passed for ${ver.formatted}.")
        state
      case Left(err) =>
        state.log.error(err.message)
        state.fail

  private def runReleaseNotes(state: State, args: Seq[String]): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val result =
      for
        rawVer <- args.toList match
          case single :: Nil => Right(single)
          case _             => Left(ReleaseError.PreconditionFailed("Usage: releaseNotes <X.Y.Z>"))
        validated <- validateRepoFiles(baseDir, Some(rawVer))
      yield renderReleaseNotes(validated._1, validated._2)

    result match
      case Right(notes) =>
        println(notes)
        state
      case Left(err) =>
        state.log.error(err.message)
        state.fail

  private def runReleaseGithub(state: State, args: Seq[String]): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val log = state.log

    val result =
      for
        rawVer <- args.toList match
          case single :: Nil => Right(single)
          case _ => Left(ReleaseError.PreconditionFailed("Usage: releaseGithub <X.Y.Z>"))
        validated <- validateRepoFiles(baseDir, Some(rawVer))
        (ver, body) = validated
        notesText = renderReleaseNotes(ver, body)
        headSha <- execOrFail(Seq("git", "rev-parse", "HEAD"), baseDir)
        remoteTag <- execOrFail(
          Seq("git", "ls-remote", "--tags", "origin", s"refs/tags/${ver.tag}"),
          baseDir
        )
        _ <-
          if remoteTag.nonEmpty then
            for
              _ <- execOrFail(Seq("git", "fetch", "origin", "tag", ver.tag), baseDir)
              taggedSha <- execOrFail(Seq("git", "rev-parse", s"${ver.tag}^{commit}"), baseDir)
              _ <-
                if taggedSha == headSha then Right(())
                else
                  Left(
                    ReleaseError.PreconditionFailed(
                      s"Tag ${ver.tag} already points to $taggedSha, expected HEAD $headSha"
                    )
                  )
            yield ()
          else Right(())
        _ <-
          val notesFile = Files.createTempFile("eventing-scala-release-notes-", ".md")
          try
            Files.writeString(notesFile, notesText, StandardCharsets.UTF_8)
            val probe = exec(Seq("gh", "release", "view", ver.tag, "--json", "isDraft"), baseDir)
            val probeOutput = Seq(probe.stderr, probe.stdout).filter(_.nonEmpty).mkString("\n")
            if probe.exitCode == 0 then
              execOrFail(
                Seq(
                  "gh",
                  "release",
                  "edit",
                  ver.tag,
                  "--draft=false",
                  "--notes-file",
                  notesFile.toAbsolutePath.toString
                ),
                baseDir
              ).map(_ => ())
            else if probeOutput.toLowerCase.contains("release not found") then
              execOrFail(
                Seq(
                  "gh",
                  "release",
                  "create",
                  ver.tag,
                  "--target",
                  headSha,
                  "--title",
                  ver.tag,
                  "--notes-file",
                  notesFile.toAbsolutePath.toString
                ),
                baseDir
              ).map(_ => ())
            else
              Left(
                ReleaseError.ExternalCommandFailed(
                  s"gh release view ${ver.tag} --json isDraft",
                  probe.exitCode,
                  probeOutput
                )
              )
          finally Files.deleteIfExists(notesFile)
      yield ver

    result match
      case Right(ver) =>
        log.info(s"Published GitHub Release ${ver.tag}.")
        state
      case Left(err) =>
        log.error(err.message)
        state.fail

  private def runReleaseStatus(state: State, args: Seq[String]): State =
    val extracted = Project.extract(state)
    val baseDir = extracted.get(ThisBuild / baseDirectory)
    val log = state.log

    val resolvedTarget: Either[ReleaseError, Option[ReleaseVersion]] =
      args.toList match
        case Nil =>
          readBaseVersion(baseDir).flatMap { sv =>
            if sv.isScaffold then Right(None)
            else ReleaseVersion.fromSemVer(sv).map(Some(_))
          }
        case single :: Nil =>
          ReleaseVersion.parse(single).map(Some(_))
        case _ =>
          Left(ReleaseError.PreconditionFailed("Usage: releaseStatus [X.Y.Z]"))

    val statusResult: Either[List[ReleaseError], String] =
      resolvedTarget.left.map(List(_)).flatMap {
        case None =>
          Right("0.0.0 is the unpublished scaffold; no release is expected.")
        case Some(ver) =>
          for
            releaseJson <- execOrFail(
              Seq("gh", "release", "view", ver.tag, "--json", "url,isDraft,targetCommitish"),
              baseDir
            ).left.map(List(_))
            _ <-
              if releaseJson
                  .contains("\"isDraft\":true") || releaseJson.contains("\"isDraft\": true")
              then
                Left(
                  List(
                    ReleaseError.PreconditionFailed(
                      s"${ver.tag} is still a draft GitHub release: $releaseJson"
                    )
                  )
                )
              else Right(())
            _ = log.info(s"GitHub release ${ver.tag}: $releaseJson")
            artifacts = artifactsForStatus(ver)
            missing <-
              val client = HttpClient
                .newBuilder()
                .connectTimeout(Duration.ofSeconds(15))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()
              try
                val groupPath = OrganizationGroupId.replace('.', '/')
                val failures = artifacts.toList.flatMap { art =>
                  val pomUrl =
                    s"$MavenCentralBaseUrl/$groupPath/${art.artifactId}/${ver.formatted}/${art.artifactId}-${ver.formatted}.pom"
                  val req = HttpRequest
                    .newBuilder(URI.create(pomUrl))
                    .timeout(Duration.ofSeconds(15))
                    .method("HEAD", HttpRequest.BodyPublishers.noBody())
                    .build()
                  try
                    val resp = client.send(req, HttpResponse.BodyHandlers.discarding())
                    if resp.statusCode() == 200 then
                      log.info(s"ok: $OrganizationGroupId:${art.artifactId}:${ver.formatted}")
                      None
                    else
                      Some(
                        ReleaseError.PreconditionFailed(
                          s"Missing from Maven Central: ${art.artifactId} (HTTP ${resp.statusCode()} at $pomUrl)"
                        )
                      )
                  catch
                    case ex: Exception =>
                      Some(
                        ReleaseError.PreconditionFailed(
                          s"Missing from Maven Central: ${art.artifactId} (${ex.getMessage} at $pomUrl)"
                        )
                      )
                }
                if failures.isEmpty then Right(()) else Left(failures)
              finally client.close()
          yield s"All ${artifacts.size} artifacts for ${ver.formatted} are live on Maven Central."
      }

    statusResult match
      case Right(summary) =>
        log.info(summary)
        state
      case Left(errors) =>
        errors.foreach(e => log.error(e.message))
        state.fail

  /** Deterministic pure self-tests covering version parsing, argument parsing, changelog/docs
    * validation, POM structure, XXE rejection, and staging verification.
    */
  private def runReleaseSelfTest(state: State): State =
    val log = state.log
    def check(condition: Boolean, description: String): Either[String, Unit] =
      if condition then Right(()) else Left(s"releaseSelfTest failed: $description")

    val validPom =
      s"""<?xml version='1.0' encoding='UTF-8'?>
         |<project xmlns="http://maven.apache.org/POM/4.0.0">
         |  <modelVersion>4.0.0</modelVersion>
         |  <groupId>$OrganizationGroupId</groupId>
         |  <artifactId>eventing-core_3</artifactId>
         |  <version>0.5.0</version>
         |  <packaging>jar</packaging>
         |  <name>eventing-core</name>
         |  <description>Pure Event Sourcing core</description>
         |  <url>$RepoUrl</url>
         |  <organization>
         |    <name>$OrganizationDisplayName</name>
         |    <url>https://github.com/moonrockz</url>
         |  </organization>
         |  <licenses>
         |    <license>
         |      <name>Apache-2.0</name>
         |      <url>https://www.apache.org/licenses/LICENSE-2.0.txt</url>
         |    </license>
         |  </licenses>
         |  <scm>
         |    <url>$RepoUrl</url>
         |    <connection>scm:git:https://github.com/moonrockz/eventing-scala.git</connection>
         |  </scm>
         |  <developers>
         |    <developer>
         |      <id>DamianReeves</id>
         |      <name>Damian Reeves</name>
         |    </developer>
         |  </developers>
         |  <dependencies>
         |    <dependency>
         |      <groupId>io.getkyo</groupId>
         |      <artifactId>kyo-data_3</artifactId>
         |      <version>1.0.0-RC7</version>
         |      <exclusions>
         |        <exclusion>
         |          <groupId>org.openjdk.jmh</groupId>
         |          <artifactId>*</artifactId>
         |        </exclusion>
         |      </exclusions>
         |    </dependency>
         |  </dependencies>
         |</project>""".stripMargin

    val directJmhPom = validPom.replace(
      "</dependencies>",
      """  <dependency>
        |      <groupId>org.openjdk.jmh</groupId>
        |      <artifactId>jmh-core</artifactId>
        |      <version>1.37</version>
        |    </dependency>
        |  </dependencies>""".stripMargin
    )

    val unexcludedKyoPom = validPom.replace(
      """      <exclusions>
        |        <exclusion>
        |          <groupId>org.openjdk.jmh</groupId>
        |          <artifactId>*</artifactId>
        |        </exclusion>
        |      </exclusions>""".stripMargin,
      ""
    )

    val missingScmPom = validPom.replace(
      s"""  <scm>
         |    <url>$RepoUrl</url>
         |    <connection>scm:git:https://github.com/moonrockz/eventing-scala.git</connection>
         |  </scm>""".stripMargin,
      ""
    )

    val xxeDoctypePom =
      """<?xml version='1.0' encoding='UTF-8'?>
        |<!DOCTYPE project [ <!ENTITY xxe SYSTEM "file:///etc/passwd"> ]>
        |<project><groupId>&xxe;</groupId></project>""".stripMargin

    val sampleChangelog =
      """# Changelog
        |
        |<!-- git-cliff: end of header -->
        |
        |## [0.5.0] - 2026-12-12
        |
        |First Maven Central release matching MoonBit v0.5.0 parity.
        |
        |### Features
        |- Add EventStore adapters.
        |
        |## [0.4.0] - 2026-12-01
        |
        |<!-- Highlights: replace this comment -->
        |""".stripMargin

    val sampleGettingStarted =
      """```sbt
        |val eventingVersion = "0.1.0-SNAPSHOT"
        |```""".stripMargin

    val rel050 = ReleaseVersion.parse("0.5.0").toOption.getOrElse(sys.error("invalid test version"))
    val rewrittenGuide = rewriteGettingStartedVersion(sampleGettingStarted, rel050)

    def writeSyntheticStagingTree(rootDir: Path, versionStr: String): Unit =
      val groupDir = rootDir.resolve("io/github/moonrockz")
      PublishedArtifacts.foreach { art =>
        val verDir = groupDir.resolve(art.artifactId).resolve(versionStr)
        Files.createDirectories(verDir)
        expectedFilesForArtifact(art.artifactId, versionStr).foreach { name =>
          val content =
            if name.endsWith(".pom") then
              validPom
                .replace("eventing-core_3", art.artifactId)
                .replace("<version>0.5.0</version>", s"<version>$versionStr</version>")
            else s"synthetic-$name"
          if name.endsWith("-javadoc.jar") then
            val zos = new ZipOutputStream(Files.newOutputStream(verDir.resolve(name)))
            try
              zos.putNextEntry(new ZipEntry("index.html"))
              zos.write("<html></html>".getBytes(StandardCharsets.UTF_8))
              zos.closeEntry()
            finally zos.close()
          else Files.writeString(verDir.resolve(name), content, StandardCharsets.UTF_8)
        }
      }

    val tmpRoot = Files.createTempDirectory("eventing-release-selftest")
    val tmpScaffoldRoot = Files.createTempDirectory("eventing-release-selftest-scaffold")
    try
      val ver050 = SemVer.parse("0.5.0").toOption.getOrElse(sys.error("invalid test version"))
      val ver000 = SemVer.parse("0.0.0").toOption.getOrElse(sys.error("invalid test version"))
      writeSyntheticStagingTree(tmpRoot, "0.5.0")
      writeSyntheticStagingTree(tmpScaffoldRoot, "0.0.0")

      val passTree = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver050,
        allowScaffold = false,
        verifyGpg = true,
        verifySignature = (_, _) => Right(())
      )

      val scaffoldAllowedTree = verifyStagingTree(
        stagingDir = tmpScaffoldRoot.toFile,
        expectedVersion = ver000,
        allowScaffold = true,
        verifyGpg = true,
        verifySignature = (_, _) => Right(())
      )

      val scaffoldRejected = verifyStagingTree(
        stagingDir = tmpScaffoldRoot.toFile,
        expectedVersion = ver000,
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )

      val groupDir = tmpRoot.resolve("io/github/moonrockz")
      val leakedDir = groupDir.resolve("eventing-postgres-it_3/0.5.0")
      Files.createDirectories(leakedDir)
      val leakResult = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver050,
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )
      deleteRecursively(groupDir.resolve("eventing-postgres-it_3"))

      val removedAsc = groupDir.resolve("eventing-core_3/0.5.0/eventing-core_3-0.5.0.pom.asc")
      Files.delete(removedAsc)
      val missingAscResult = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver050,
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )

      val guide050 = rewrittenGuide.toOption.getOrElse("")
      // The exact line that the setReleaseVersion step of sbt-release writes.
      val versionSbt050 = globalVersionString.format(rel050.formatted) + "\n"
      val versionSbt000 = """ThisBuild / version := "0.0.0"""" + "\n"

      val extracted = Project.extract(state)
      val stepState = state.copy(onFailure = Some(FailureCommand))

      val checks = List(
        check(
          Try(failFast(ReleaseStep((s: State) => s.fail)).action(stepState)).isFailure,
          "failFast stops the process when a step calls State.fail"
        ),
        check(
          Try(failFast(ReleaseStep((s: State) => s)).action(stepState)).isSuccess,
          "failFast keeps the state of a successful step"
        ),
        check(
          Seq(tagRelease, publishArtifacts, pushChanges).forall(!PrepareSteps.contains(_)),
          "the prepare process does not tag, publish or push"
        ),
        check(
          extracted.structure.allProjectRefs
            .forall(ref => extracted.get(ref / releaseProcess) == PrepareProcess),
          "every project uses the prepare process for the release command"
        ),
        check(
          List("0.5.0", "0.6.0").forall(v =>
            ReleaseVersion.parse(v).exists(r => artifactsForStatus(r).size == 25)
          ) &&
            ReleaseVersion.parse("1.0.0").exists(r => artifactsForStatus(r) == PublishedArtifacts),
          "release status checks the published inventory for pre-journal versions"
        ),
        check(
          PublishedArtifacts.size == 29,
          s"expected 29 artifacts, got ${PublishedArtifacts.size}"
        ),
        check(SemVer.parse("0.0.0").exists(_.isScaffold), "SemVer accepts 0.0.0 as scaffold"),
        check(ReleaseVersion.parse("0.0.0").isLeft, "ReleaseVersion rejects 0.0.0"),
        check(
          ReleaseVersion.parse("0.5.0").exists(_.tag == "v0.5.0"),
          "ReleaseVersion parses 0.5.0"
        ),
        check(SemVer.parse("v0.5.0").isLeft, "SemVer rejects v prefix"),
        check(SemVer.parse("01.2.3").isLeft, "SemVer rejects leading zero"),
        check(SemVer.parse("0.5.0-SNAPSHOT").isLeft, "SemVer rejects SNAPSHOT"),
        check(
          parseStageVerifyArgs(
            Seq("--version=0.5.0", "--verify-gpg=true", "--allow-scaffold=false")
          )
            .exists(o => o.expectedVersion.contains(ver050) && o.verifyGpg && !o.allowScaffold),
          "parseStageVerifyArgs parses valid typed flags"
        ),
        check(
          parseStageVerifyArgs(Seq("--version=")).isLeft,
          "parseStageVerifyArgs rejects empty --version= instead of falling back"
        ),
        check(
          parseStageVerifyArgs(Seq("--verify-gpg=maybe")).isLeft,
          "parseStageVerifyArgs rejects invalid --verify-gpg value"
        ),
        check(
          parseStageVerifyArgs(Seq("--unknown=1")).isLeft,
          "parseStageVerifyArgs rejects unknown flag"
        ),
        check(
          parseVersionSbt(versionSbt000, "version.sbt").exists(_.formatted == "0.0.0"),
          "parseVersionSbt parses canonical version.sbt"
        ),
        check(
          extractChangelogSection(sampleChangelog, "0.5.0")
            .exists(b => hasFinishedHighlights(b) && b.contains("First Maven Central release")),
          "extractChangelogSection extracts 0.5.0 body with finished highlights"
        ),
        check(
          extractChangelogSection(sampleChangelog, "0.4.0").exists(b => !hasFinishedHighlights(b)),
          "hasFinishedHighlights rejects <!-- Highlights: placeholder"
        ),
        check(
          extractChangelogSection(sampleChangelog, "0.5.01").isEmpty,
          "extractChangelogSection does not prefix-match 0.5.01"
        ),
        check(
          rewrittenGuide.exists(g => extractGettingStartedVersion(g).contains("0.5.0")),
          "rewriteGettingStartedVersion updates 0.1.0-SNAPSHOT to 0.5.0"
        ),
        check(
          validateReleaseState(
            versionSbt050,
            "version.sbt",
            sampleChangelog,
            guide050,
            Some("0.5.0")
          ).isRight,
          "validateReleaseState accepts complete 0.5.0 release"
        ),
        check(
          validateReleaseState(
            versionSbt000,
            "version.sbt",
            sampleChangelog,
            guide050,
            None
          ).isLeft,
          "validateReleaseState rejects 0.0.0 scaffold"
        ),
        check(
          validateReleaseState(
            versionSbt050,
            "version.sbt",
            sampleChangelog,
            guide050,
            Some("0.6.0")
          ).isLeft,
          "validateReleaseState rejects mismatched requested version"
        ),
        check(
          validateReleaseState(
            versionSbt050,
            "version.sbt",
            sampleChangelog,
            sampleGettingStarted,
            Some("0.5.0")
          ).isLeft,
          "validateReleaseState rejects getting-started.md version drift"
        ),
        check(
          validateReleaseState(
            """ThisBuild / version := "0.4.0"""" + "\n",
            "version.sbt",
            sampleChangelog,
            """val eventingVersion = "0.4.0"""",
            Some("0.4.0")
          ).isLeft,
          "validateReleaseState rejects unfinished highlights"
        ),
        check(
          renderReleaseNotes(rel050, "Summary.").contains(
            s""""$OrganizationGroupId" %% "eventing-core" % "0.5.0""""
          ),
          "renderReleaseNotes renders io.github.moonrockz coordinates"
        ),
        check(
          verifyPomXml("eventing-core_3", "0.5.0", validPom).isRight,
          "valid POM with Kyo JMH exclusion passes"
        ),
        check(
          verifyPomXml("eventing-core_3", "0.5.0", directJmhPom).isLeft,
          "POM with direct org.openjdk.jmh dependency fails"
        ),
        check(
          verifyPomXml("eventing-core_3", "0.5.0", unexcludedKyoPom).isLeft,
          "POM with io.getkyo dependency lacking JMH exclusion fails"
        ),
        check(
          verifyPomXml("eventing-core_3", "0.5.0", missingScmPom).isLeft,
          "POM missing <scm> fails"
        ),
        check(
          verifyPomXml("eventing-core_3", "0.5.0", xxeDoctypePom).isLeft,
          "POM with XXE DOCTYPE declaration fails"
        ),
        check(
          passTree.exists(r =>
            r.artifactCount == 29 && r.verifiedFileCount == 464 && r.verifiedSignatureCount == 116
          ),
          s"complete synthetic staging tree passes (got $passTree)"
        ),
        check(
          scaffoldAllowedTree.exists(r =>
            r.version.isScaffold && r.artifactCount == 29 && r.verifiedFileCount == 464 &&
              r.verifiedSignatureCount == 116
          ),
          s"staging verify accepts 0.0.0 with --allow-scaffold=true (got $scaffoldAllowedTree)"
        ),
        check(
          scaffoldRejected.isLeft,
          "staging verify rejects 0.0.0 without --allow-scaffold=true"
        ),
        check(leakResult.isLeft, "staging verify rejects leaked private module"),
        check(missingAscResult.isLeft, "staging verify rejects missing .asc file")
      )

      val failures = checks.collect { case Left(msg) => msg }
      if failures.nonEmpty then
        failures.foreach(log.error(_))
        state.fail
      else
        log.info(s"releaseSelfTest passed (${checks.size}/${checks.size} assertions).")
        state
    finally
      deleteRecursively(tmpRoot)
      deleteRecursively(tmpScaffoldRoot)
