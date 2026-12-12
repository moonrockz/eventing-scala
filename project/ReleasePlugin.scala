import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.zip.ZipFile
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.{Element, Node, NodeList}
import sbt.*
import sbt.Keys.*
import scala.annotation.tailrec
import scala.sys.process.{Process, ProcessLogger}

/** Pure Scala sbt plugin for Maven Central staging verification and release lifecycle automation
  * (`CODING_STANDARDS.md` section 5).
  */
object ReleasePlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  val OrganizationGroupId: String = "io.github.moonrockz"
  val OrganizationDisplayName: String = "Moonrockz"
  val RepoUrl: String = "https://github.com/moonrockz/eventing-scala"
  val RepoSlug: String = "moonrockz/eventing-scala"

  private val semVerPattern = "\\A(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\z".r
  private val versionSbtPattern =
    """\AThisBuild\s*/\s*version\s*:=\s*"([^"]+)"\s*\z""".r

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
      SemVer.parse(text).flatMap { sv =>
        if sv.isScaffold then Left(ReleaseError.ScaffoldVersionForbidden(sv.formatted))
        else Right(ReleaseVersion(sv))
      }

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
    "eventing-indexeddb-core"
  )

  val PlatformSuffixes: Seq[String] = Seq("_3", "_sjs1_3", "_native0.5_3")

  val PublishedArtifacts: Seq[PublishedArtifact] =
    ThreeTargetModules.flatMap(m => PlatformSuffixes.map(s => PublishedArtifact(m, s))) :+
      PublishedArtifact("eventing-indexeddb", "_sjs1_3")

  val ExpectedArtifactIds: Set[String] = PublishedArtifacts.map(_.artifactId).toSet

  enum ReleaseError:
    case InvalidVersion(input: String, reason: String)
    case ScaffoldVersionForbidden(version: String)
    case VersionMismatch(expected: String, actual: String)
    case MissingVersionFile(path: String)
    case MalformedVersionFile(path: String, detail: String)
    case MissingChangelogSection(version: String)
    case UnfinishedHighlights(version: String)
    case GettingStartedVersionMismatch(expected: String, actual: String)
    case StagingViolation(coordinate: String, detail: String)
    case ExternalCommandFailed(command: String, exitCode: Int, output: String)

  extension (error: ReleaseError)
    def message: String = error match
      case ReleaseError.InvalidVersion(input, reason) =>
        s"Invalid version '$input': $reason"
      case ReleaseError.ScaffoldVersionForbidden(version) =>
        s"Version $version is the unpublished scaffold and cannot be released"
      case ReleaseError.VersionMismatch(expected, actual) =>
        s"Requested version $expected differs from version.sbt version $actual"
      case ReleaseError.MissingVersionFile(path) =>
        s"Missing version file: $path"
      case ReleaseError.MalformedVersionFile(path, detail) =>
        s"Malformed version file $path: $detail"
      case ReleaseError.MissingChangelogSection(version) =>
        s"CHANGELOG.md has no section for version $version"
      case ReleaseError.UnfinishedHighlights(version) =>
        s"CHANGELOG.md section $version still contains the '<!-- Highlights:' placeholder or is empty"
      case ReleaseError.GettingStartedVersionMismatch(expected, actual) =>
        s"docs/_docs/guides/getting-started.md has eventingVersion=$actual, expected $expected"
      case ReleaseError.StagingViolation(coordinate, detail) =>
        s"Staging violation [$coordinate]: $detail"
      case ReleaseError.ExternalCommandFailed(command, exitCode, output) =>
        s"Command '$command' failed with exit code $exitCode: $output"

  final case class StageVerifyOptions(
      expectedVersion: Option[String],
      verifyGpg: Boolean,
      allowScaffold: Boolean
  )

  final case class StageReport(
      version: SemVer,
      artifactCount: Int,
      verifiedFileCount: Int,
      verifiedSignatureCount: Int
  )

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands ++= Seq(
      Command.command("cleanSonaStaging")(runCleanSonaStaging),
      Command.args(
        "releaseStageVerify",
        "[--version=<X.Y.Z>] [--verify-gpg=true|false] [--allow-scaffold=true|false]"
      )(runReleaseStageVerify),
      Command.command("releaseSelfTest")(runReleaseSelfTest)
    )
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

  def formatVersionSbt(version: ReleaseVersion): String =
    s"""ThisBuild / version := "${version.formatted}"\n"""

  def parseStageVerifyArgs(args: Seq[String]): Either[String, StageVerifyOptions] =
    @tailrec
    def loop(
        remaining: List[String],
        version: Option[String],
        verifyGpg: Boolean,
        allowScaffold: Boolean
    ): Either[String, StageVerifyOptions] =
      remaining match
        case Nil =>
          Right(StageVerifyOptions(version, verifyGpg, allowScaffold))
        case arg :: rest if arg.startsWith("--version=") =>
          val value = arg.stripPrefix("--version=").trim
          if value.isEmpty then loop(rest, None, verifyGpg, allowScaffold)
          else loop(rest, Some(value), verifyGpg, allowScaffold)
        case arg :: rest if arg.startsWith("--verify-gpg=") =>
          arg.stripPrefix("--verify-gpg=").trim.toLowerCase match
            case "true"  => loop(rest, version, verifyGpg = true, allowScaffold)
            case "false" => loop(rest, version, verifyGpg = false, allowScaffold)
            case other   => Left(s"Invalid --verify-gpg value '$other': expected true or false")
        case arg :: rest if arg.startsWith("--allow-scaffold=") =>
          arg.stripPrefix("--allow-scaffold=").trim.toLowerCase match
            case "true"  => loop(rest, version, verifyGpg, allowScaffold = true)
            case "false" => loop(rest, version, verifyGpg, allowScaffold = false)
            case other   => Left(s"Invalid --allow-scaffold value '$other': expected true or false")
        case other :: _ =>
          Left(
            s"Unknown releaseStageVerify argument '$other'. Expected [--version=X.Y.Z] [--verify-gpg=true|false] [--allow-scaffold=true|false]"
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
        val errors = List.newBuilder[ReleaseError]
        def requireEq(tag: String, expected: String): Unit =
          firstChildText(project, tag) match
            case Some(actual) if actual == expected => ()
            case Some(actual)                       =>
              errors += ReleaseError.StagingViolation(
                coord,
                s"POM <$tag> was '$actual', expected '$expected'"
              )
            case None =>
              errors += ReleaseError.StagingViolation(coord, s"POM missing required <$tag>")

        def requireNonEmpty(tag: String): Unit =
          if firstChildText(project, tag).isEmpty then
            errors += ReleaseError.StagingViolation(coord, s"POM missing required <$tag>")

        requireEq("groupId", OrganizationGroupId)
        requireEq("artifactId", expectedArtifactId)
        requireEq("version", expectedVersion)
        requireNonEmpty("name")
        requireNonEmpty("description")
        requireEq("url", RepoUrl)

        childElements(project, "organization").headOption match
          case None =>
            errors += ReleaseError.StagingViolation(coord, "POM missing <organization>")
          case Some(org) =>
            firstChildText(org, "name") match
              case Some(name) if name == OrganizationDisplayName => ()
              case other                                         =>
                errors += ReleaseError.StagingViolation(
                  coord,
                  s"POM <organization>/<name> was '$other', expected '$OrganizationDisplayName'"
                )

        val licenses =
          childElements(project, "licenses").flatMap(el => childElements(el, "license"))
        if licenses.isEmpty then
          errors += ReleaseError.StagingViolation(coord, "POM missing <licenses>/<license>")
        else
          val hasApache = licenses.exists { lic =>
            firstChildText(lic, "name").exists(_.contains("Apache")) &&
            firstChildText(lic, "url").isDefined
          }
          if !hasApache then
            errors += ReleaseError.StagingViolation(
              coord,
              "POM <licenses> missing Apache license with <url>"
            )

        childElements(project, "scm").headOption match
          case None =>
            errors += ReleaseError.StagingViolation(coord, "POM missing <scm>")
          case Some(scm) =>
            if firstChildText(scm, "url").isEmpty || firstChildText(scm, "connection").isEmpty then
              errors += ReleaseError.StagingViolation(
                coord,
                "POM <scm> must contain both <url> and <connection>"
              )

        val developers =
          childElements(project, "developers").flatMap(el => childElements(el, "developer"))
        val hasValidDev = developers.exists { dev =>
          firstChildText(dev, "id").isDefined && firstChildText(dev, "name").isDefined
        }
        if !hasValidDev then
          errors += ReleaseError.StagingViolation(
            coord,
            "POM <developers> must contain at least one <developer> with <id> and <name>"
          )

        val deps =
          childElements(project, "dependencies").flatMap(el => childElements(el, "dependency"))
        deps.foreach { dep =>
          val depGroup = firstChildText(dep, "groupId").getOrElse("")
          val depArtifact = firstChildText(dep, "artifactId").getOrElse("")
          val depVersion = firstChildText(dep, "version").getOrElse("")
          if depGroup == "org.openjdk.jmh" then
            errors += ReleaseError.StagingViolation(
              coord,
              s"POM contains forbidden direct JMH dependency $depGroup:$depArtifact:$depVersion"
            )
          if depVersion.endsWith("-SNAPSHOT") then
            errors += ReleaseError.StagingViolation(
              coord,
              s"POM contains forbidden SNAPSHOT dependency $depGroup:$depArtifact:$depVersion"
            )
          if depGroup == "io.getkyo" then
            val exclusions =
              childElements(dep, "exclusions").flatMap(el => childElements(el, "exclusion"))
            val excludesJmh =
              exclusions.exists(ex => firstChildText(ex, "groupId").contains("org.openjdk.jmh"))
            if !excludesJmh then
              errors += ReleaseError.StagingViolation(
                coord,
                s"POM Kyo dependency $depGroup:$depArtifact:$depVersion is missing <exclusion> for org.openjdk.jmh"
              )
        }

        val collected = errors.result()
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
      val errors = List.newBuilder[ReleaseError]
      val groupRelPath = OrganizationGroupId.replace('.', '/')
      val groupDir = new File(stagingDir, groupRelPath)

      // Confirm no unexpected sibling top-level or intermediate directories exist outside io/github/moonrockz
      def checkOnlyGroupPath(current: File, segments: List[String]): Unit =
        segments match
          case Nil          => ()
          case head :: tail =>
            val children = listChildren(current)
            val unexpected = children.filterNot(f => f.isDirectory && f.getName == head)
            unexpected.foreach { extra =>
              errors += ReleaseError.StagingViolation(
                extra.getPath,
                s"Unexpected staged entry outside group '$OrganizationGroupId'"
              )
            }
            children.find(f => f.isDirectory && f.getName == head) match
              case Some(nextDir) => checkOnlyGroupPath(nextDir, tail)
              case None          =>
                errors += ReleaseError.StagingViolation(
                  new File(current, head).getPath,
                  s"Missing staged group directory segment '$head'"
                )

      checkOnlyGroupPath(stagingDir, OrganizationGroupId.split('.').toList)

      if !groupDir.isDirectory then
        errors += ReleaseError.StagingViolation(
          groupDir.getPath,
          s"Missing group directory for '$OrganizationGroupId'"
        )
        Left(errors.result())
      else
        val foundEntries = listChildren(groupDir)
        foundEntries.filterNot(_.isDirectory).foreach { file =>
          errors += ReleaseError.StagingViolation(
            file.getName,
            "Unexpected regular file directly under group directory"
          )
        }
        val foundArtifactIds = foundEntries.filter(_.isDirectory).map(_.getName).toSet
        val missingArtifacts = (ExpectedArtifactIds -- foundArtifactIds).toSeq.sorted
        val unexpectedArtifacts = (foundArtifactIds -- ExpectedArtifactIds).toSeq.sorted

        missingArtifacts.foreach { id =>
          errors += ReleaseError.StagingViolation(id, "Expected published artifact is missing")
        }
        unexpectedArtifacts.foreach { id =>
          errors += ReleaseError.StagingViolation(
            id,
            "Unexpected or private artifact leaked into staging directory"
          )
        }

        val verStr = expectedVersion.formatted
        val perArtifactCounts = PublishedArtifacts.map { art =>
          val artifactId = art.artifactId
          val coord = s"$OrganizationGroupId:$artifactId:$verStr"
          val artDir = new File(groupDir, artifactId)
          if !artDir.isDirectory then (0, 0)
          else
            val versionEntries = listChildren(artDir)
            val extraVersionEntries =
              versionEntries.filterNot(f => f.isDirectory && f.getName == verStr)
            extraVersionEntries.foreach { extra =>
              errors += ReleaseError.StagingViolation(
                coord,
                s"Unexpected stale version or entry '${extra.getName}' (expected only '$verStr')"
              )
            }
            val verDir = new File(artDir, verStr)
            if !verDir.isDirectory then
              errors += ReleaseError.StagingViolation(coord, s"Missing version directory '$verStr'")
              (0, 0)
            else
              val actualFiles = listChildren(verDir)
              actualFiles.filter(_.isDirectory).foreach { sub =>
                errors += ReleaseError.StagingViolation(
                  coord,
                  s"Unexpected subdirectory '${sub.getName}' inside version directory"
                )
              }
              val regularFiles = actualFiles.filter(_.isFile)
              val actualNames = regularFiles.map(_.getName).toSet
              val expectedNames = expectedFilesForArtifact(artifactId, verStr)

              (expectedNames -- actualNames).toSeq.sorted.foreach { missing =>
                errors += ReleaseError.StagingViolation(coord, s"Missing required file '$missing'")
              }
              (actualNames -- expectedNames).toSeq.sorted.foreach { extra =>
                errors += ReleaseError.StagingViolation(coord, s"Unexpected extra file '$extra'")
              }
              regularFiles.filter(f => expectedNames.contains(f.getName)).foreach { f =>
                if f.length() <= 0L then
                  errors += ReleaseError.StagingViolation(
                    coord,
                    s"Required file '${f.getName}' is empty"
                  )
              }

              val pomFile = new File(verDir, s"$artifactId-$verStr.pom")
              if pomFile.isFile then
                val pomXml =
                  new String(Files.readAllBytes(pomFile.toPath), StandardCharsets.UTF_8)
                verifyPomXml(artifactId, verStr, pomXml) match
                  case Right(())  => ()
                  case Left(errs) => errs.foreach(errors += _)

              val javadocJar = new File(verDir, s"$artifactId-$verStr-javadoc.jar")
              if javadocJar.isFile && javadocJar.length() > 0L then
                verifyJavadocJarNoSiteGuides(coord, javadocJar) match
                  case Right(()) => ()
                  case Left(err) => errors += err

              val verifiedSigs =
                if !verifyGpg then 0
                else
                  val payloads = Seq(
                    s"$artifactId-$verStr.jar",
                    s"$artifactId-$verStr-sources.jar",
                    s"$artifactId-$verStr-javadoc.jar",
                    s"$artifactId-$verStr.pom"
                  )
                  payloads.count { name =>
                    val payload = new File(verDir, name)
                    val sig = new File(verDir, s"$name.asc")
                    if payload.isFile && sig.isFile then
                      verifySignature(sig, payload) match
                        case Right(()) => true
                        case Left(msg) =>
                          errors += ReleaseError.StagingViolation(
                            coord,
                            s"GPG verification failed for '${sig.getName}': $msg"
                          )
                          false
                    else false
                  }

              (actualNames.intersect(expectedNames).size, verifiedSigs)
        }

        val collected = errors.result()
        if collected.nonEmpty then Left(collected)
        else
          val totalFiles = perArtifactCounts.map(_._1).sum
          val totalSigs = perArtifactCounts.map(_._2).sum
          Right(StageReport(expectedVersion, PublishedArtifacts.size, totalFiles, totalSigs))

  private def verifyGpgFile(sigFile: File, payloadFile: File): Either[String, Unit] =
    val output = new StringBuilder
    val logger = ProcessLogger(
      line => output.append(line).append('\n'),
      line => output.append(line).append('\n')
    )
    val exitCode =
      Process(
        Seq("gpg", "--batch", "--verify", sigFile.getAbsolutePath, payloadFile.getAbsolutePath)
      )
        .!(logger)
    if exitCode == 0 then Right(())
    else Left(s"gpg exited with $exitCode: ${output.toString.trim}")

  private def deleteRecursively(path: Path): Unit =
    if Files.exists(path) then
      if Files.isDirectory(path) then
        val stream = Files.list(path)
        try
          val children = stream.iterator()
          while children.hasNext do deleteRecursively(children.next())
        finally stream.close()
      Files.deleteIfExists(path)

  private def readBaseVersion(baseDir: File): Either[ReleaseError, SemVer] =
    val versionFile = new File(baseDir, "version.sbt")
    if !versionFile.isFile then Left(ReleaseError.MissingVersionFile(versionFile.getPath))
    else
      val text = new String(Files.readAllBytes(versionFile.toPath), StandardCharsets.UTF_8)
      parseVersionSbt(text, versionFile.getPath)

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

    val parsedOptions = parseStageVerifyArgs(args) match
      case Right(opts) => opts
      case Left(err)   =>
        log.error(err)
        return state.fail

    val expectedVerEither = parsedOptions.expectedVersion match
      case Some(raw) => SemVer.parse(raw)
      case None      => readBaseVersion(baseDir)

    val expectedVer = expectedVerEither match
      case Right(sv) => sv
      case Left(err) =>
        log.error(err.message)
        return state.fail

    val stagingDir = new File(baseDir, "target/sona-staging")
    verifyStagingTree(
      stagingDir = stagingDir,
      expectedVersion = expectedVer,
      allowScaffold = parsedOptions.allowScaffold,
      verifyGpg = parsedOptions.verifyGpg,
      verifySignature = verifyGpgFile
    ) match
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

  /** Deterministic pure self-tests covering version parsing, POM validation, and staging rules. */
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

    val tmpRoot = Files.createTempDirectory("eventing-release-selftest")
    try
      // Build a complete synthetic 25-artifact staging directory for version 0.5.0
      val ver = SemVer.parse("0.5.0").toOption.getOrElse(sys.error("invalid test version"))
      val groupDir = tmpRoot.resolve("io/github/moonrockz")
      PublishedArtifacts.foreach { art =>
        val verDir = groupDir.resolve(art.artifactId).resolve("0.5.0")
        Files.createDirectories(verDir)
        expectedFilesForArtifact(art.artifactId, "0.5.0").foreach { name =>
          val content =
            if name.endsWith(".pom") then validPom.replace("eventing-core_3", art.artifactId)
            else s"synthetic-$name"
          if name.endsWith("-javadoc.jar") then
            val zos = new java.util.zip.ZipOutputStream(Files.newOutputStream(verDir.resolve(name)))
            try
              zos.putNextEntry(new java.util.zip.ZipEntry("index.html"))
              zos.write("<html></html>".getBytes(StandardCharsets.UTF_8))
              zos.closeEntry()
            finally zos.close()
          else Files.writeString(verDir.resolve(name), content, StandardCharsets.UTF_8)
        }
      }

      val passTree = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver,
        allowScaffold = false,
        verifyGpg = true,
        verifySignature = (_, _) => Right(())
      )

      val scaffoldRejected = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = SemVer.parse("0.0.0").toOption.getOrElse(sys.error("invalid")),
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )

      // Leak a private module and confirm rejection
      val leakedDir = groupDir.resolve("eventing-postgres-it_3/0.5.0")
      Files.createDirectories(leakedDir)
      val leakResult = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver,
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )
      deleteRecursively(groupDir.resolve("eventing-postgres-it_3"))

      // Delete one .asc signature and confirm rejection
      val removedAsc = groupDir.resolve("eventing-core_3/0.5.0/eventing-core_3-0.5.0.pom.asc")
      Files.delete(removedAsc)
      val missingAscResult = verifyStagingTree(
        stagingDir = tmpRoot.toFile,
        expectedVersion = ver,
        allowScaffold = false,
        verifyGpg = false,
        verifySignature = (_, _) => Right(())
      )

      val checks = List(
        check(
          PublishedArtifacts.size == 25,
          s"expected 25 artifacts, got ${PublishedArtifacts.size}"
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
          parseVersionSbt("""ThisBuild / version := "0.0.0"""" + "\n", "version.sbt")
            .exists(_.formatted == "0.0.0"),
          "parseVersionSbt parses canonical version.sbt"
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
          passTree.exists(r =>
            r.artifactCount == 25 && r.verifiedFileCount == 400 && r.verifiedSignatureCount == 100
          ),
          s"complete synthetic staging tree passes (got $passTree)"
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
    finally deleteRecursively(tmpRoot)
