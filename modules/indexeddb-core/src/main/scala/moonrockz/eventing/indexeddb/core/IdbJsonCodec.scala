package moonrockz.eventing.indexeddb.core

import kyo.Json
import kyo.Result
import kyo.Structure
import scala.annotation.tailrec

/** Strict RFC 8259 persistable JSON validator and canonical encoder/decoder shared by IndexedDB
  * event, snapshot, and projection codecs.
  *
  * Rejects non-JSON `kyo.Structure.Value` leaves (`Bytes`, `MapEntries`, `VariantCase`, `Instant`,
  * `Duration`), non-finite `Decimal` values, extreme `BigNum` exponents, duplicate object keys
  * (including Unicode-escaped duplicates), lone UTF-16 surrogates, non-RFC-8259 lexical forms
  * (`01`, `+1`, `1.`), and excessive nesting depth or collection sizes.
  */
object IdbJsonCodec:
  /** Maximum JSON nesting depth aligned with `JsonlCodec` and `SqliteRowCodec`. */
  val maxJsonDepth: Int = 512

  /** Maximum JSON array elements or object entries per container. */
  val maxJsonCollectionEntries: Int = 1_000_000

  /** Maximum decimal scientific exponent magnitude (IEEE-754 finite double range). */
  val maxJsonExponentAbs: Int = 308

  /** Returns whether `text` contains an unpaired UTF-16 high or low surrogate code unit. */
  def hasLoneSurrogate(text: String): Boolean =
    val len = text.length
    @tailrec
    def loop(i: Int): Boolean =
      if i >= len then false
      else
        val c = text.charAt(i)
        if Character.isHighSurrogate(c) then
          if i + 1 < len && Character.isLowSurrogate(text.charAt(i + 1)) then loop(i + 2)
          else true
        else if Character.isLowSurrogate(c) then true
        else loop(i + 1)
    loop(0)

  /** Checks that `text` contains no unpaired UTF-16 surrogate code units. */
  def checkNoLoneSurrogate(field: String, text: String): Result[IndexedDbCodecError, Unit] =
    if hasLoneSurrogate(text) then
      Result.fail(IndexedDbCodecError.InvalidRecord(s"$field contains a lone UTF-16 surrogate"))
    else Result.unit

  /** Validates that `root` contains only RFC 8259 persistable `Structure.Value` nodes. */
  def validatePersistableJson(root: Structure.Value): Result[IndexedDbCodecError, Unit] =
    @tailrec
    def loop(stack: List[(Structure.Value, Int)]): Result[IndexedDbCodecError, Unit] =
      stack match
        case Nil                   => Result.unit
        case (node, depth) :: rest =>
          if depth > maxJsonDepth then
            Result.fail(
              IndexedDbCodecError.InvalidRecord(s"JSON nesting depth exceeds maximum $maxJsonDepth")
            )
          else
            node match
              case Structure.Value.Null | Structure.Value.Bool(_) | Structure.Value.Integer(_) =>
                loop(rest)
              case Structure.Value.Decimal(d) =>
                if d.isNaN || d.isInfinite then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"non-finite decimal value ($d) is not valid RFC 8259 JSON"
                    )
                  )
                else loop(rest)
              case Structure.Value.BigNum(bd) =>
                val sciExp = bd.precision.toLong - 1L - bd.scale.toLong
                if math.abs(sciExp) > maxJsonExponentAbs.toLong ||
                  math.abs(bd.scale.toLong) > maxJsonExponentAbs.toLong ||
                  bd.toDouble.isInfinite
                then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"JSON number exponent exceeds maximum supported finite IEEE-754 range ($maxJsonExponentAbs)"
                    )
                  )
                else loop(rest)
              case Structure.Value.Str(s) =>
                if hasLoneSurrogate(s) then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      "JSON string contains a lone UTF-16 surrogate"
                    )
                  )
                else loop(rest)
              case Structure.Value.Sequence(items) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"JSON nesting depth exceeds maximum $maxJsonDepth"
                    )
                  )
                else if items.length > maxJsonCollectionEntries then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"JSON array length ${items.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def pushItems(
                      i: Int,
                      acc: List[(Structure.Value, Int)]
                  ): List[(Structure.Value, Int)] =
                    if i < 0 then acc
                    else pushItems(i - 1, (items(i), nextDepth) :: acc)
                  loop(pushItems(items.length - 1, rest))
              case Structure.Value.Record(fields) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"JSON nesting depth exceeds maximum $maxJsonDepth"
                    )
                  )
                else if fields.length > maxJsonCollectionEntries then
                  Result.fail(
                    IndexedDbCodecError.InvalidRecord(
                      s"JSON object entry count ${fields.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def checkFields(
                      i: Int,
                      seen: Set[String],
                      acc: List[(Structure.Value, Int)]
                  ): Result[IndexedDbCodecError, List[(Structure.Value, Int)]] =
                    if i >= fields.length then Result.succeed(acc)
                    else
                      val (k, v) = fields(i)
                      if hasLoneSurrogate(k) then
                        Result.fail(
                          IndexedDbCodecError.InvalidRecord(
                            "JSON object key contains a lone UTF-16 surrogate"
                          )
                        )
                      else if seen.contains(k) then
                        Result.fail(
                          IndexedDbCodecError.InvalidRecord(
                            s"JSON object contains duplicate key '$k'"
                          )
                        )
                      else checkFields(i + 1, seen + k, (v, nextDepth) :: acc)
                  checkFields(0, Set.empty, rest) match
                    case Result.Failure(err)  => Result.fail(err)
                    case panic: Result.Panic  => panic
                    case Result.Success(next) => loop(next)
              case Structure.Value.Bytes(_) =>
                Result.fail(
                  IndexedDbCodecError.InvalidRecord(
                    "Structure.Value.Bytes is not valid RFC 8259 JSON"
                  )
                )
              case Structure.Value.MapEntries(_) =>
                Result.fail(
                  IndexedDbCodecError.InvalidRecord(
                    "Structure.Value.MapEntries is not valid RFC 8259 JSON"
                  )
                )
              case Structure.Value.VariantCase(_, _) =>
                Result.fail(
                  IndexedDbCodecError.InvalidRecord(
                    "Structure.Value.VariantCase is not valid RFC 8259 JSON"
                  )
                )
              case Structure.Value.Instant(_) =>
                Result.fail(
                  IndexedDbCodecError.InvalidRecord(
                    "Structure.Value.Instant is not valid RFC 8259 JSON"
                  )
                )
              case Structure.Value.Duration(_) =>
                Result.fail(
                  IndexedDbCodecError.InvalidRecord(
                    "Structure.Value.Duration is not valid RFC 8259 JSON"
                  )
                )
    loop(List((root, 0)))

  /** Validates, encodes, and canonicalizes `value` so encoded and decoded representations agree
    * identically (for example `BigNum(1)` canonicalizes to `Integer(1L)`).
    */
  def encodeCanonicalJson(
      value: Structure.Value
  ): Result[IndexedDbCodecError, (String, Structure.Value)] =
    for
      _ <- validatePersistableJson(value)
      encoded = Json.encode(value)
      canonical <- decodeStrictJson(encoded)
    yield (encoded, canonical)

  /** Validates RFC 8259 grammar strictly, decodes `text` into a `Structure.Value`, and verifies
    * persistability bounds (including implicit decimal/BigNum exponents without `e`/`E`).
    */
  def decodeStrictJson(text: String): Result[IndexedDbCodecError, Structure.Value] =
    validateStrictJsonText(text).flatMap { _ =>
      Json.decode[Structure.Value](text) match
        case Result.Success(v) =>
          validatePersistableJson(v).map(_ => v)
        case Result.Failure(err) =>
          Result.fail(IndexedDbCodecError.InvalidRecord(s"invalid JSON: $err"))
        case Result.Panic(err) =>
          Result.fail(
            IndexedDbCodecError.InvalidRecord(
              s"invalid JSON: ${Option(err.getMessage).getOrElse(err.toString)}"
            )
          )
    }

  /** Strict RFC 8259 lexical, nesting-depth, collection-size, exponent, surrogate, and recursive
    * duplicate-decoded-key validator.
    */
  def validateStrictJsonText(text: String): Result[IndexedDbCodecError, Unit] =
    scanStrictJsonText(text).mapFailure(reason =>
      IndexedDbCodecError.InvalidRecord(s"invalid JSON: $reason")
    )

  private def scanStrictJsonText(text: String): Result[String, Unit] =
    val len = text.length

    enum ContainerFrame:
      case ObjExpectKeyOrEnd(keys: Set[String], count: Int)
      case ObjExpectKey(keys: Set[String], count: Int)
      case ObjExpectColon(keys: Set[String], count: Int)
      case ObjExpectCommaOrEnd(keys: Set[String], count: Int)
      case ArrExpectValueOrEnd(count: Int)
      case ArrExpectCommaOrEnd(count: Int)

    @tailrec
    def skipWs(i: Int): Int =
      if i >= len then i
      else
        text.charAt(i) match
          case ' ' | '\t' | '\r' | '\n' => skipWs(i + 1)
          case _                        => i

    def hexDigit(c: Char): Int =
      if c >= '0' && c <= '9' then c - '0'
      else if c >= 'a' && c <= 'f' then 10 + (c - 'a')
      else if c >= 'A' && c <= 'F' then 10 + (c - 'A')
      else -1

    def parseHex4(pos: Int): Result[String, Int] =
      if len - pos < 4 then Result.fail("truncated \\u escape")
      else
        val d0 = hexDigit(text.charAt(pos))
        val d1 = hexDigit(text.charAt(pos + 1))
        val d2 = hexDigit(text.charAt(pos + 2))
        val d3 = hexDigit(text.charAt(pos + 3))
        if d0 < 0 || d1 < 0 || d2 < 0 || d3 < 0 then Result.fail("invalid hex digit in \\u escape")
        else Result.succeed((d0 << 12) | (d1 << 8) | (d2 << 4) | d3)

    def scanString(start: Int, collectDecoded: Boolean): Result[String, (Int, String)] =
      @tailrec
      def loop(i: Int, acc: List[Char]): Result[String, (Int, String)] =
        if i >= len then Result.fail("unterminated JSON string")
        else
          val c = text.charAt(i)
          if c == '"' then
            val decoded = if collectDecoded then acc.reverse.mkString else ""
            Result.succeed((i + 1, decoded))
          else if c < 0x20 then Result.fail("unescaped control character in JSON string")
          else if c == '\\' then
            if i + 1 >= len then Result.fail("truncated escape sequence in JSON string")
            else
              text.charAt(i + 1) match
                case '"'  => loop(i + 2, if collectDecoded then '"' :: acc else acc)
                case '\\' => loop(i + 2, if collectDecoded then '\\' :: acc else acc)
                case '/'  => loop(i + 2, if collectDecoded then '/' :: acc else acc)
                case 'b'  => loop(i + 2, if collectDecoded then '\b' :: acc else acc)
                case 'f'  => loop(i + 2, if collectDecoded then '\f' :: acc else acc)
                case 'n'  => loop(i + 2, if collectDecoded then '\n' :: acc else acc)
                case 'r'  => loop(i + 2, if collectDecoded then '\r' :: acc else acc)
                case 't'  => loop(i + 2, if collectDecoded then '\t' :: acc else acc)
                case 'u'  =>
                  parseHex4(i + 2) match
                    case Result.Failure(err) => Result.fail(err)
                    case panic: Result.Panic => panic
                    case Result.Success(u)   =>
                      val ch = u.toChar
                      if Character.isHighSurrogate(ch) then
                        if len - (i + 6) >= 6 &&
                          text.charAt(i + 6) == '\\' &&
                          text.charAt(i + 7) == 'u'
                        then
                          parseHex4(i + 8) match
                            case Result.Failure(err) => Result.fail(err)
                            case panic: Result.Panic => panic
                            case Result.Success(u2)  =>
                              val ch2 = u2.toChar
                              if Character.isLowSurrogate(ch2) then
                                val nextAcc = if collectDecoded then ch2 :: ch :: acc else acc
                                loop(i + 12, nextAcc)
                              else Result.fail("lone high surrogate escape in JSON string")
                        else Result.fail("lone high surrogate escape in JSON string")
                      else if Character.isLowSurrogate(ch) then
                        Result.fail("lone low surrogate escape in JSON string")
                      else loop(i + 6, if collectDecoded then ch :: acc else acc)
                case other =>
                  Result.fail(s"invalid escape '\\$other' in JSON string")
          else if Character.isHighSurrogate(c) then
            if i + 1 < len && Character.isLowSurrogate(text.charAt(i + 1)) then
              val nextAcc = if collectDecoded then text.charAt(i + 1) :: c :: acc else acc
              loop(i + 2, nextAcc)
            else Result.fail("lone high surrogate in JSON string")
          else if Character.isLowSurrogate(c) then Result.fail("lone low surrogate in JSON string")
          else loop(i + 1, if collectDecoded then c :: acc else acc)

      loop(start + 1, Nil)

    def scanNumber(start: Int): Result[String, Int] =
      @tailrec
      def digits(i: Int): Int =
        if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then digits(i + 1)
        else i

      val i0 = if start < len && text.charAt(start) == '-' then start + 1 else start
      if i0 >= len then Result.fail("expected digit in JSON number")
      else
        val first = text.charAt(i0)
        val afterInt =
          if first == '0' then
            if i0 + 1 < len && text.charAt(i0 + 1) >= '0' && text.charAt(i0 + 1) <= '9' then -1
            else i0 + 1
          else if first >= '1' && first <= '9' then digits(i0 + 1)
          else -1
        if afterInt < 0 then Result.fail("invalid integer part in JSON number")
        else
          val afterFrac =
            if afterInt < len && text.charAt(afterInt) == '.' then
              val dEnd = digits(afterInt + 1)
              if dEnd == afterInt + 1 then -1 else dEnd
            else afterInt
          if afterFrac < 0 then Result.fail("expected fraction digit after '.' in JSON number")
          else if afterFrac < len && (text.charAt(afterFrac) == 'e' || text.charAt(
              afterFrac
            ) == 'E')
          then
            val signPos =
              if afterFrac + 1 < len &&
                (text.charAt(afterFrac + 1) == '+' || text.charAt(afterFrac + 1) == '-')
              then afterFrac + 2
              else afterFrac + 1
            val expEnd = digits(signPos)
            if expEnd == signPos then Result.fail("expected exponent digit in JSON number")
            else
              @tailrec
              def parseExpMag(pos: Int, acc: Long): Long =
                if pos >= expEnd || acc > maxJsonExponentAbs.toLong + 1L then acc
                else parseExpMag(pos + 1, acc * 10L + (text.charAt(pos) - '0').toLong)
              val mag = parseExpMag(signPos, 0L)
              if mag > maxJsonExponentAbs.toLong then
                Result.fail(s"JSON number exponent exceeds maximum magnitude $maxJsonExponentAbs")
              else Result.succeed(expEnd)
          else Result.succeed(afterFrac)

    enum ScanMode:
      case ExpectValue
      case AfterValue
      case StepContainer

    @tailrec
    def runScan(
        mode: ScanMode,
        pos: Int,
        depth: Int,
        stack: List[ContainerFrame]
    ): Result[String, Unit] =
      mode match
        case ScanMode.ExpectValue =>
          val i = skipWs(pos)
          if i >= len then Result.fail("unexpected end of JSON input")
          else
            text.charAt(i) match
              case '{' =>
                if depth + 1 > maxJsonDepth then
                  Result.fail(s"JSON nesting depth exceeds maximum $maxJsonDepth")
                else
                  runScan(
                    ScanMode.StepContainer,
                    i + 1,
                    depth + 1,
                    ContainerFrame.ObjExpectKeyOrEnd(Set.empty, 0) :: stack
                  )
              case '[' =>
                if depth + 1 > maxJsonDepth then
                  Result.fail(s"JSON nesting depth exceeds maximum $maxJsonDepth")
                else
                  runScan(
                    ScanMode.StepContainer,
                    i + 1,
                    depth + 1,
                    ContainerFrame.ArrExpectValueOrEnd(0) :: stack
                  )
              case '"' =>
                scanString(i, collectDecoded = false) match
                  case Result.Failure(err)       => Result.fail(err)
                  case panic: Result.Panic       => panic
                  case Result.Success((next, _)) => runScan(ScanMode.AfterValue, next, depth, stack)
              case 't' =>
                if len - i >= 4 && text.regionMatches(i, "true", 0, 4) then
                  runScan(ScanMode.AfterValue, i + 4, depth, stack)
                else Result.fail("invalid literal in JSON")
              case 'f' =>
                if len - i >= 5 && text.regionMatches(i, "false", 0, 5) then
                  runScan(ScanMode.AfterValue, i + 5, depth, stack)
                else Result.fail("invalid literal in JSON")
              case 'n' =>
                if len - i >= 4 && text.regionMatches(i, "null", 0, 4) then
                  runScan(ScanMode.AfterValue, i + 4, depth, stack)
                else Result.fail("invalid literal in JSON")
              case '-' | '0' | '1' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' =>
                scanNumber(i) match
                  case Result.Failure(err)  => Result.fail(err)
                  case panic: Result.Panic  => panic
                  case Result.Success(next) =>
                    runScan(ScanMode.AfterValue, next, depth, stack)
              case other =>
                Result.fail(s"unexpected character '$other' in JSON")

        case ScanMode.AfterValue =>
          stack match
            case Nil =>
              val endPos = skipWs(pos)
              if endPos == len then Result.unit
              else Result.fail("trailing characters after JSON value")
            case _ =>
              runScan(ScanMode.StepContainer, pos, depth, stack)

        case ScanMode.StepContainer =>
          val i = skipWs(pos)
          stack match
            case Nil => Result.fail("internal JSON scanner error")
            case ContainerFrame.ObjExpectKeyOrEnd(keys, count) :: tail =>
              if i >= len then Result.fail("unterminated JSON object")
              else if text.charAt(i) == '}' then
                runScan(ScanMode.AfterValue, i + 1, depth - 1, tail)
              else if text.charAt(i) == '"' then
                scanString(i, collectDecoded = true) match
                  case Result.Failure(err)         => Result.fail(err)
                  case panic: Result.Panic         => panic
                  case Result.Success((next, key)) =>
                    val nextCount = count + 1
                    if nextCount > maxJsonCollectionEntries then
                      Result.fail(
                        s"JSON object entry count exceeds maximum $maxJsonCollectionEntries"
                      )
                    else if keys.contains(key) then Result.fail(s"duplicate JSON object key '$key'")
                    else
                      runScan(
                        ScanMode.StepContainer,
                        next,
                        depth,
                        ContainerFrame.ObjExpectColon(keys + key, nextCount) :: tail
                      )
              else Result.fail("expected string key or '}' in JSON object")

            case ContainerFrame.ObjExpectKey(keys, count) :: tail =>
              if i >= len then Result.fail("unterminated JSON object")
              else if text.charAt(i) == '"' then
                scanString(i, collectDecoded = true) match
                  case Result.Failure(err)         => Result.fail(err)
                  case panic: Result.Panic         => panic
                  case Result.Success((next, key)) =>
                    val nextCount = count + 1
                    if nextCount > maxJsonCollectionEntries then
                      Result.fail(
                        s"JSON object entry count exceeds maximum $maxJsonCollectionEntries"
                      )
                    else if keys.contains(key) then Result.fail(s"duplicate JSON object key '$key'")
                    else
                      runScan(
                        ScanMode.StepContainer,
                        next,
                        depth,
                        ContainerFrame.ObjExpectColon(keys + key, nextCount) :: tail
                      )
              else Result.fail("expected string key after ',' in JSON object")

            case ContainerFrame.ObjExpectColon(keys, count) :: tail =>
              if i >= len then Result.fail("unterminated JSON object")
              else if text.charAt(i) == ':' then
                runScan(
                  ScanMode.ExpectValue,
                  i + 1,
                  depth,
                  ContainerFrame.ObjExpectCommaOrEnd(keys, count) :: tail
                )
              else Result.fail("expected ':' after key in JSON object")

            case ContainerFrame.ObjExpectCommaOrEnd(keys, count) :: tail =>
              if i >= len then Result.fail("unterminated JSON object")
              else
                text.charAt(i) match
                  case ',' =>
                    runScan(
                      ScanMode.StepContainer,
                      i + 1,
                      depth,
                      ContainerFrame.ObjExpectKey(keys, count) :: tail
                    )
                  case '}' =>
                    runScan(ScanMode.AfterValue, i + 1, depth - 1, tail)
                  case _ => Result.fail("expected ',' or '}' in JSON object")

            case ContainerFrame.ArrExpectValueOrEnd(count) :: tail =>
              if i >= len then Result.fail("unterminated JSON array")
              else if text.charAt(i) == ']' then
                runScan(ScanMode.AfterValue, i + 1, depth - 1, tail)
              else
                val nextCount = count + 1
                if nextCount > maxJsonCollectionEntries then
                  Result.fail(s"JSON array length exceeds maximum $maxJsonCollectionEntries")
                else
                  runScan(
                    ScanMode.ExpectValue,
                    i,
                    depth,
                    ContainerFrame.ArrExpectCommaOrEnd(nextCount) :: tail
                  )

            case ContainerFrame.ArrExpectCommaOrEnd(count) :: tail =>
              if i >= len then Result.fail("unterminated JSON array")
              else
                text.charAt(i) match
                  case ',' =>
                    val nextCount = count + 1
                    if nextCount > maxJsonCollectionEntries then
                      Result.fail(s"JSON array length exceeds maximum $maxJsonCollectionEntries")
                    else
                      runScan(
                        ScanMode.ExpectValue,
                        i + 1,
                        depth,
                        ContainerFrame.ArrExpectCommaOrEnd(nextCount) :: tail
                      )
                  case ']' =>
                    runScan(ScanMode.AfterValue, i + 1, depth - 1, tail)
                  case _ => Result.fail("expected ',' or ']' in JSON array")

    runScan(ScanMode.ExpectValue, 0, 0, Nil)
end IdbJsonCodec
