import java.io.File
import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction, StandardCharsets}
import java.nio.file.Files
import java.security.MessageDigest
import sbt.*
import sbt.Keys.*
import scala.annotation.tailrec

/** Pure Scala sbt plugin providing the `validateContracts` command and `generateFixtureSource`
  * helper for cross-runtime `contracts/` verification (`CODING_STANDARDS.md` section 5).
  *
  * Enforces:
  *   - Strict `MAJOR.MINOR.PATCH` semantic version in `contracts/VERSION`.
  *   - Complete, duplicate-free, UTF-8 byte-sorted (`LC_ALL=C`), newline-terminated
  *     `contracts/MANIFEST.sha256` with exact SHA-256 digest matches for every file under
  *     `contracts/` except `MANIFEST.sha256`.
  *   - Strict UTF-8 decoding and RFC 8259 JSON syntax (including UTF-16 surrogate pair rules) for
  *     every `.json` file under `contracts/`.
  */
object ContractsPlugin extends AutoPlugin:
  override def trigger: PluginTrigger = allRequirements

  private val semverPattern = "\\A(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\z".r
  private val manifestLinePattern = "\\A([0-9a-f]{64})  (.+)\\z".r

  override lazy val globalSettings: Seq[Setting[?]] = Seq(
    commands += Command.args("validateContracts", "[--dir=<path>]")(runValidateContracts)
  )

  private def readStrictUtf8(file: File, label: String): Either[String, String] =
    val bytes = Files.readAllBytes(file.toPath)
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Right(decoder.decode(ByteBuffer.wrap(bytes)).toString)
    catch case ex: CharacterCodingException => Left(s"invalid UTF-8 in $label: ${ex.getMessage}")

  private def compareUtf8Bytes(a: String, b: String): Int =
    val ab = a.getBytes(StandardCharsets.UTF_8)
    val bb = b.getBytes(StandardCharsets.UTF_8)
    val minLen = math.min(ab.length, bb.length)
    @tailrec
    def loop(i: Int): Int =
      if i >= minLen then Integer.compare(ab.length, bb.length)
      else
        val cmp = Integer.compare(ab(i) & 0xff, bb(i) & 0xff)
        if cmp != 0 then cmp else loop(i + 1)
    loop(0)

  private def sha256Hex(bytes: Array[Byte]): String =
    val digest = MessageDigest.getInstance("SHA-256").digest(bytes)
    val sb = new StringBuilder(64)
    digest.foreach { b =>
      val v = b & 0xff
      val hi = v >>> 4
      val lo = v & 0x0f
      sb.append(if hi < 10 then ('0' + hi).toChar else ('a' + hi - 10).toChar)
      sb.append(if lo < 10 then ('0' + lo).toChar else ('a' + lo - 10).toChar)
    }
    sb.toString

  private def listContractFiles(contractsDir: File): Seq[String] =
    val rootPath = contractsDir.toPath.toAbsolutePath.normalize()
    def walk(dir: File): Seq[String] =
      val children = Option(dir.listFiles()).getOrElse(Array.empty[File]).toSeq
      children.flatMap { f =>
        if f.isDirectory then walk(f)
        else if f.isFile then
          val rel = rootPath
            .relativize(f.toPath.toAbsolutePath.normalize())
            .toString
            .replace(File.separatorChar, '/')
          if rel == "MANIFEST.sha256" then Seq.empty else Seq(rel)
        else Seq.empty
      }
    walk(contractsDir).sortWith((a, b) => compareUtf8Bytes(a, b) < 0)

  /** Minimal strict RFC 8259 JSON syntax validator (no external dependencies), enforcing strict
    * UTF-16 surrogate pair rules on `\uXXXX` escapes.
    */
  private def validateJsonSyntax(text: String): Either[String, Unit] =
    val len = text.length

    @tailrec
    def skipWs(i: Int): Int =
      if i < len && (text.charAt(i) == ' ' || text.charAt(i) == '\t' ||
          text.charAt(i) == '\r' || text.charAt(i) == '\n')
      then skipWs(i + 1)
      else i

    def hexDigit(c: Char): Int =
      if c >= '0' && c <= '9' then c - '0'
      else if c >= 'a' && c <= 'f' then 10 + (c - 'a')
      else if c >= 'A' && c <= 'F' then 10 + (c - 'A')
      else -1

    def parseHex4Value(i: Int): Either[String, Int] =
      if i + 4 > len then Left(s"truncated \\u escape at offset $i")
      else
        val d0 = hexDigit(text.charAt(i))
        val d1 = hexDigit(text.charAt(i + 1))
        val d2 = hexDigit(text.charAt(i + 2))
        val d3 = hexDigit(text.charAt(i + 3))
        if d0 < 0 || d1 < 0 || d2 < 0 || d3 < 0 then Left(s"invalid \\u hex escape at offset $i")
        else Right((d0 << 12) | (d1 << 8) | (d2 << 4) | d3)

    @tailrec
    def parseStringBody(i: Int): Either[String, Int] =
      if i >= len then Left("unterminated JSON string")
      else
        val c = text.charAt(i)
        if c == '"' then Right(i + 1)
        else if c < 0x20 then Left(s"unescaped control char 0x${c.toInt.toHexString} at offset $i")
        else if c == '\\' then
          if i + 1 >= len then Left("truncated escape sequence")
          else
            text.charAt(i + 1) match
              case '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' => parseStringBody(i + 2)
              case 'u'                                            =>
                parseHex4Value(i + 2) match
                  case Left(err)       => Left(err)
                  case Right(codeUnit) =>
                    if codeUnit >= 0xd800 && codeUnit <= 0xdbff then
                      // High surrogate must be immediately followed by a low surrogate \uDC00..\uDFFF.
                      val nextPos = i + 6
                      if nextPos + 6 <= len &&
                        text.charAt(nextPos) == '\\' &&
                        text.charAt(nextPos + 1) == 'u'
                      then
                        parseHex4Value(nextPos + 2) match
                          case Right(low) if low >= 0xdc00 && low <= 0xdfff =>
                            parseStringBody(nextPos + 6)
                          case Right(_) =>
                            Left(s"unpaired high surrogate \\u${codeUnit.toHexString} at offset $i")
                          case Left(err) => Left(err)
                      else Left(s"unpaired high surrogate \\u${codeUnit.toHexString} at offset $i")
                    else if codeUnit >= 0xdc00 && codeUnit <= 0xdfff then
                      Left(s"unpaired low surrogate \\u${codeUnit.toHexString} at offset $i")
                    else parseStringBody(i + 6)
              case other => Left(s"invalid escape '\\$other' at offset $i")
        else parseStringBody(i + 1)

    def parseString(i: Int): Either[String, Int] =
      if i < len && text.charAt(i) == '"' then parseStringBody(i + 1)
      else Left(s"expected '\"' at offset $i")

    def parseNumber(start: Int): Either[String, Int] =
      val i0 = if start < len && text.charAt(start) == '-' then start + 1 else start
      if i0 >= len then Left(s"incomplete number at offset $start")
      else
        val i1 =
          if text.charAt(i0) == '0' then Right(i0 + 1)
          else if text.charAt(i0) >= '1' && text.charAt(i0) <= '9' then
            @tailrec
            def digits(k: Int): Int =
              if k < len && text.charAt(k) >= '0' && text.charAt(k) <= '9' then digits(k + 1) else k
            Right(digits(i0 + 1))
          else Left(s"invalid number at offset $start")
        i1.flatMap { afterInt =>
          val afterFrac: Either[String, Int] =
            if afterInt < len && text.charAt(afterInt) == '.' then
              val f0 = afterInt + 1
              if f0 >= len || text.charAt(f0) < '0' || text.charAt(f0) > '9' then
                Left(s"invalid fraction at offset $afterInt")
              else
                @tailrec
                def digits(k: Int): Int =
                  if k < len && text.charAt(k) >= '0' && text.charAt(k) <= '9' then digits(k + 1)
                  else k
                Right(digits(f0 + 1))
            else Right(afterInt)
          afterFrac.flatMap { af =>
            if af < len && (text.charAt(af) == 'e' || text.charAt(af) == 'E') then
              val e0 = af + 1
              val e1 =
                if e0 < len && (text.charAt(e0) == '+' || text.charAt(e0) == '-') then e0 + 1
                else e0
              if e1 >= len || text.charAt(e1) < '0' || text.charAt(e1) > '9' then
                Left(s"invalid exponent at offset $af")
              else
                @tailrec
                def digits(k: Int): Int =
                  if k < len && text.charAt(k) >= '0' && text.charAt(k) <= '9' then digits(k + 1)
                  else k
                Right(digits(e1 + 1))
            else Right(af)
          }
        }

    def parseLiteral(i: Int, lit: String): Either[String, Int] =
      if text.startsWith(lit, i) then Right(i + lit.length)
      else Left(s"expected '$lit' at offset $i")

    def parseValue(start: Int): Either[String, Int] =
      val i = skipWs(start)
      if i >= len then Left(s"unexpected end of JSON at offset $i")
      else
        text.charAt(i) match
          case '"'                                     => parseString(i)
          case '{'                                     => parseObject(i + 1)
          case '['                                     => parseArray(i + 1)
          case 't'                                     => parseLiteral(i, "true")
          case 'f'                                     => parseLiteral(i, "false")
          case 'n'                                     => parseLiteral(i, "null")
          case c if c == '-' || (c >= '0' && c <= '9') => parseNumber(i)
          case other => Left(s"unexpected char '$other' at offset $i")

    def parseArray(start: Int): Either[String, Int] =
      val i0 = skipWs(start)
      if i0 < len && text.charAt(i0) == ']' then Right(i0 + 1)
      else
        @tailrec
        def loop(pos: Int): Either[String, Int] =
          parseValue(pos) match
            case Left(err)       => Left(err)
            case Right(afterVal) =>
              val ws = skipWs(afterVal)
              if ws >= len then Left("unterminated JSON array")
              else if text.charAt(ws) == ']' then Right(ws + 1)
              else if text.charAt(ws) == ',' then loop(ws + 1)
              else Left(s"expected ',' or ']' at offset $ws")
        loop(i0)

    def parseObject(start: Int): Either[String, Int] =
      val i0 = skipWs(start)
      if i0 < len && text.charAt(i0) == '}' then Right(i0 + 1)
      else
        @tailrec
        def loop(pos: Int): Either[String, Int] =
          val keyPos = skipWs(pos)
          parseString(keyPos) match
            case Left(err)       => Left(err)
            case Right(afterKey) =>
              val colonPos = skipWs(afterKey)
              if colonPos >= len || text.charAt(colonPos) != ':' then
                Left(s"expected ':' at offset $colonPos")
              else
                parseValue(colonPos + 1) match
                  case Left(err)       => Left(err)
                  case Right(afterVal) =>
                    val ws = skipWs(afterVal)
                    if ws >= len then Left("unterminated JSON object")
                    else if text.charAt(ws) == '}' then Right(ws + 1)
                    else if text.charAt(ws) == ',' then loop(ws + 1)
                    else Left(s"expected ',' or '}' at offset $ws")
        loop(i0)

    parseValue(0).flatMap { end =>
      val trailing = skipWs(end)
      if trailing == len then Right(())
      else Left(s"unexpected trailing content at offset $trailing")
    }

  /** Validates a `contracts/` directory and returns either an error message or summary string. */
  def validateContractsDirectory(contractsDir: File): Either[String, String] =
    if !contractsDir.isDirectory then
      Left(s"contracts directory does not exist: ${contractsDir.getAbsolutePath}")
    else
      val versionFile = new File(contractsDir, "VERSION")
      val manifestFile = new File(contractsDir, "MANIFEST.sha256")
      if !versionFile.isFile then Left(s"missing ${versionFile.getAbsolutePath}")
      else if !manifestFile.isFile then Left(s"missing ${manifestFile.getAbsolutePath}")
      else
        for
          rawVersion <- readStrictUtf8(versionFile, "contracts/VERSION")
          version = rawVersion.stripSuffix("\n")
          _ <-
            if semverPattern.matches(version) then Right(())
            else Left(s"contracts/VERSION must be strict MAJOR.MINOR.PATCH semver, got: '$version'")
          manifestText <- readStrictUtf8(manifestFile, "contracts/MANIFEST.sha256")
          _ <-
            if manifestText.nonEmpty && !manifestText.endsWith("\n") then
              Left("contracts/MANIFEST.sha256 must end with a trailing LF newline")
            else Right(())
          rawLines =
            if manifestText.isEmpty then Seq.empty
            else manifestText.dropRight(1).split("\n", -1).toSeq
          entries <- rawLines.zipWithIndex.foldLeft(
            Right(Vector.empty[(String, String)]): Either[String, Vector[(String, String)]]
          ) { case (acc, (line, idx)) =>
            acc.flatMap { collected =>
              line match
                case manifestLinePattern(hash, relPath) => Right(collected :+ (hash -> relPath))
                case _ => Left(s"invalid MANIFEST.sha256 syntax at line ${idx + 1}: '$line'")
            }
          }
          manifestPaths = entries.map(_._2)
          duplicate = manifestPaths.groupBy(identity).collectFirst {
            case (p, xs) if xs.size > 1 => p
          }
          unsortedPair = manifestPaths.zip(manifestPaths.drop(1)).find { case (a, b) =>
            compareUtf8Bytes(a, b) >= 0
          }
          actualFiles = listContractFiles(contractsDir)
          _ <- (duplicate, unsortedPair) match
            case (Some(dup), _)       => Left(s"duplicate entry in MANIFEST.sha256: '$dup'")
            case (None, Some((a, b))) =>
              Left(
                s"MANIFEST.sha256 is not sorted in UTF-8 byte (LC_ALL=C) order: '$a' before '$b'"
              )
            case (None, None) if manifestPaths != actualFiles =>
              val missing = actualFiles.filterNot(manifestPaths.contains)
              val extra = manifestPaths.filterNot(actualFiles.contains)
              Left(
                s"MANIFEST.sha256 file set mismatch (missing: ${missing.mkString(", ")}; extra: ${extra.mkString(", ")})"
              )
            case _ => Right(())
          _ <- entries.foldLeft(Right(()): Either[String, Unit]) {
            case (acc, (expectedHash, relPath)) =>
              acc.flatMap { _ =>
                val file = new File(contractsDir, relPath)
                val bytes = Files.readAllBytes(file.toPath)
                val actualHash = sha256Hex(bytes)
                if actualHash != expectedHash then
                  Left(
                    s"SHA-256 mismatch for contracts/$relPath: expected $expectedHash, got $actualHash"
                  )
                else Right(())
              }
          }
          jsonFiles = actualFiles.filter(_.endsWith(".json"))
          _ <- jsonFiles.foldLeft(Right(()): Either[String, Unit]) { case (acc, relPath) =>
            acc.flatMap { _ =>
              readStrictUtf8(new File(contractsDir, relPath), s"contracts/$relPath").flatMap {
                text =>
                  validateJsonSyntax(text).left.map(err =>
                    s"invalid JSON in contracts/$relPath: $err"
                  )
              }
            }
          }
        yield s"contracts v$version valid (${actualFiles.size} manifest entries, ${jsonFiles.size} JSON files verified)"

  private def runValidateContracts(state: State, args: Seq[String]): State =
    val log = state.log
    val unknown = args.filterNot(_.startsWith("--dir="))
    if unknown.nonEmpty then
      val msg =
        s"ERROR: Unrecognized validateContracts option(s): ${unknown.mkString(", ")} (expected --dir=<path>)"
      log.error(msg)
      sys.error(msg)

    val extracted = Project.extract(state)
    val repoRoot = extracted.get(ThisBuild / baseDirectory)
    val contractsDir = args
      .find(_.startsWith("--dir="))
      .map(a => new File(a.stripPrefix("--dir=")))
      .getOrElse(new File(repoRoot, "contracts"))

    validateContractsDirectory(contractsDir) match
      case Right(summary) =>
        log.info(s"PASS: $summary")
        state
      case Left(err) =>
        val msg = s"ERROR: validateContracts failed — $err"
        log.error(msg)
        sys.error(msg)

  private def escapeScalaString(s: String): String =
    val sb = new StringBuilder(s.length + 16)
    sb.append('"')
    s.foreach {
      case '\\'                      => sb.append("\\\\")
      case '"'                       => sb.append("\\\"")
      case '\n'                      => sb.append("\\n")
      case '\r'                      => sb.append("\\r")
      case '\t'                      => sb.append("\\t")
      case c if c < 0x20 || c > 0x7e => sb.append(f"\\u${c.toInt}%04x")
      case c                         => sb.append(c)
    }
    sb.append('"')
    sb.toString

  private def chunkedStringExpr(text: String): String =
    val chunkSize = 2000
    @tailrec
    def splitSafe(offset: Int, acc: Vector[String]): Vector[String] =
      if offset >= text.length then acc
      else
        val rawEnd = math.min(offset + chunkSize, text.length)
        // Never split a UTF-16 surrogate pair across two Scala string literal chunks.
        val end =
          if rawEnd < text.length &&
            Character.isHighSurrogate(text.charAt(rawEnd - 1)) &&
            Character.isLowSurrogate(text.charAt(rawEnd))
          then rawEnd - 1
          else rawEnd
        splitSafe(end, acc :+ escapeScalaString(text.substring(offset, end)))

    if text.isEmpty then "\"\""
    else
      splitSafe(0, Vector.empty) match
        case Vector(single) => single
        case chunks         => chunks.mkString("Vector(\n    ", ",\n    ", "\n  ).mkString")

  /** Generates `ContractFixtures.scala` directly from `contracts/` for cross-target tests. */
  def generateFixtureSource(contractsDir: File, managedDir: File): Seq[File] =
    val required = Seq(
      "version" -> "VERSION",
      "manifestSha256" -> "MANIFEST.sha256",
      "corePrimitivesJson" -> "core/v1/primitives.json",
      "wireVectorsJson" -> "wire/v1/vectors.json",
      "postgresWireVectorsJson" -> "postgres/v1/wire-vectors.json"
    )
    val fields = required.map { case (name, relPath) =>
      val file = new File(contractsDir, relPath)
      if !file.isFile then sys.error(s"Missing required contract file: ${file.getAbsolutePath}")
      val text = readStrictUtf8(file, s"contracts/$relPath").fold(sys.error, identity)
      s"  val $name: String = ${chunkedStringExpr(text)}"
    }
    val outFile = new File(managedDir, "moonrockz/eventing/contracts/ContractFixtures.scala")
    val content =
      s"""package moonrockz.eventing.contracts
         |
         |/** Build-generated fixture constants embedded directly from `contracts/` so JVM, Scala.js,
         |  * and Scala Native tests share the exact committed contract files with zero duplication.
         |  */
         |object ContractFixtures:
         |${fields.mkString("\n\n")}
         |end ContractFixtures
         |""".stripMargin
    Files.createDirectories(outFile.toPath.getParent)
    val existing =
      if outFile.isFile then
        Some(new String(Files.readAllBytes(outFile.toPath), StandardCharsets.UTF_8))
      else None
    if !existing.contains(content) then
      Files.write(outFile.toPath, content.getBytes(StandardCharsets.UTF_8))
    Seq(outFile)
end ContractsPlugin
