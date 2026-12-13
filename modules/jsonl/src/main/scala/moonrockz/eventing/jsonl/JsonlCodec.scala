package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import java.util.Base64
import kyo.Chunk
import kyo.Json
import kyo.Maybe
import kyo.Result
import kyo.Structure
import moonrockz.eventing.CausationId
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventType
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Highest JSONL record envelope schema version supported by this codec. */
val currentRecordVersion: Int = 1

/** Typed format failure returned when encoding or decoding JSONL records, manifests, checkpoints,
  * or snapshots.
  */
enum JsonlFormatError:
  /** Raw bytes could not be decoded as valid UTF-8 text. */
  case InvalidUtf8(reason: String)

  /** Line or document text is not valid strict RFC 8259 JSON. */
  case InvalidJson(reason: String)

  /** A JSON value was expected to be a JSON object. */
  case ExpectedObject(context: String)

  /** A required JSON object field is missing. */
  case MissingField(field: String)

  /** A JSON field failed type, persistability, or domain-constructor parsing. */
  case InvalidField(field: String, reason: String)

  /** A record or manifest carries an unsupported version. */
  case UnsupportedRecordVersion(found: Int, maxSupported: Int)

  /** An externally tagged `payload` union object was empty, ambiguous, or malformed. */
  case InvalidPayloadUnion(reason: String)

  /** A multi-event `batch` framing object or mixed-stream batch violated invariants. */
  case InvalidBatchFraming(reason: String)

/** Validated position of an event within a multi-event atomic batch (`size >= 2`,
  * `0 <= index < size`).
  */
final case class BatchPosition private (index: Int, size: Int)

object BatchPosition:
  /** Parses `index` and `size` into a validated `BatchPosition`. */
  def parse(index: Int, size: Int): Result[JsonlFormatError, BatchPosition] =
    if size < 2 then
      Result.fail(JsonlFormatError.InvalidBatchFraming(s"batch size must be >= 2 (got $size)"))
    else if index < 0 || index >= size then
      Result.fail(
        JsonlFormatError.InvalidBatchFraming(s"batch index $index out of range 0..<$size")
      )
    else Result.succeed(new BatchPosition(index, size))
end BatchPosition

/** A decoded JSONL event line pairing the validated domain `StoredEvent[Payload]` with its optional
  * multi-event `BatchPosition`.
  */
final case class DecodedEventLine private (
    event: StoredEvent[Payload],
    batch: Maybe[BatchPosition]
)

object DecodedEventLine:
  private[jsonl] def create(
      event: StoredEvent[Payload],
      batch: Maybe[BatchPosition]
  ): DecodedEventLine =
    new DecodedEventLine(event, batch)
end DecodedEventLine

/** Persisted store manifest (`manifest.json`) guarding format version and directory layout. */
final case class StoreManifest private (formatVersion: Int, layout: JsonlLayout)

object StoreManifest:
  /** Constructs a `StoreManifest` with a validated positive `formatVersion` and `layout`. */
  def parse(
      layout: JsonlLayout,
      formatVersion: Int = currentFormatVersion
  ): Result[JsonlFormatError, StoreManifest] =
    if formatVersion <= 0 then
      Result.fail(
        JsonlFormatError.InvalidField("format_version", s"must be >= 1 (got $formatVersion)")
      )
    else Result.succeed(new StoreManifest(formatVersion, layout))
end StoreManifest

/** Persisted checkpoint document stored under `checkpoints/<SafeFileStem>.json`. */
final case class CheckpointRecord(
    projectionName: ProjectionName,
    globalPosition: GlobalPosition,
    updatedAt: Timestamp
)

/** Pure three-target JSONL wire codec backed by `kyo-schema-json`, strict RFC 8259 syntax
  * validation, strict RFC 3629 UTF-8 validation, and strict RFC 4648 Base64 validation.
  */
object JsonlCodec:
  /** Maximum JSON nesting depth enforced uniformly across JVM, Scala.js, and Scala Native (aligned
    * with Kyo's default depth limit so recursive JSON encode/decode stays safely within Node.js/V8
    * and Scala Native call stacks).
    */
  val maxJsonDepth: Int = 512

  /** Maximum entries permitted in a single JSON array or object across all three targets. */
  val maxJsonCollectionEntries: Int = 1_000_000

  private val maxExponentAbs: Int = 10_000

  // ---------------------------------------------------------------------------
  // Strict RFC 3629 UTF-8 validation
  // ---------------------------------------------------------------------------

  /** Decodes raw bytes as strict RFC 3629 UTF-8, rejecting overlong encodings, UTF-16 surrogates,
    * out-of-range code points (`> U+10FFFF`), truncated sequences, and stray continuation bytes.
    */
  def decodeUtf8Strict(bytes: Chunk[Byte]): Result[JsonlFormatError, String] =
    val len = bytes.size
    @tailrec
    def validate(index: Int): Result[JsonlFormatError, Unit] =
      if index >= len then Result.unit
      else
        val b0 = bytes(index) & 0xff
        if b0 <= 0x7f then validate(index + 1)
        else if b0 >= 0xc2 && b0 <= 0xdf then
          if index + 1 >= len then
            Result.fail(
              JsonlFormatError.InvalidUtf8(s"truncated 2-byte UTF-8 sequence at byte $index")
            )
          else
            val b1 = bytes(index + 1) & 0xff
            if (b1 & 0xc0) != 0x80 then
              Result.fail(
                JsonlFormatError.InvalidUtf8(s"invalid continuation byte at byte ${index + 1}")
              )
            else validate(index + 2)
        else if b0 >= 0xe0 && b0 <= 0xef then
          if index + 2 >= len then
            Result.fail(
              JsonlFormatError.InvalidUtf8(s"truncated 3-byte UTF-8 sequence at byte $index")
            )
          else
            val b1 = bytes(index + 1) & 0xff
            val b2 = bytes(index + 2) & 0xff
            val validB1 =
              if b0 == 0xe0 then b1 >= 0xa0 && b1 <= 0xbf
              else if b0 == 0xed then b1 >= 0x80 && b1 <= 0x9f
              else (b1 & 0xc0) == 0x80
            if !validB1 || (b2 & 0xc0) != 0x80 then
              Result.fail(
                JsonlFormatError.InvalidUtf8(s"invalid 3-byte UTF-8 sequence at byte $index")
              )
            else validate(index + 3)
        else if b0 >= 0xf0 && b0 <= 0xf4 then
          if index + 3 >= len then
            Result.fail(
              JsonlFormatError.InvalidUtf8(s"truncated 4-byte UTF-8 sequence at byte $index")
            )
          else
            val b1 = bytes(index + 1) & 0xff
            val b2 = bytes(index + 2) & 0xff
            val b3 = bytes(index + 3) & 0xff
            val validB1 =
              if b0 == 0xf0 then b1 >= 0x90 && b1 <= 0xbf
              else if b0 == 0xf4 then b1 >= 0x80 && b1 <= 0x8f
              else (b1 & 0xc0) == 0x80
            if !validB1 || (b2 & 0xc0) != 0x80 || (b3 & 0xc0) != 0x80 then
              Result.fail(
                JsonlFormatError.InvalidUtf8(s"invalid 4-byte UTF-8 sequence at byte $index")
              )
            else validate(index + 4)
        else
          Result.fail(
            JsonlFormatError.InvalidUtf8(
              s"invalid UTF-8 lead byte 0x${b0.toHexString} at byte $index"
            )
          )

    validate(0).map { _ =>
      if len == 0 then ""
      else new String(bytes.toArray, StandardCharsets.UTF_8)
    }

  // ---------------------------------------------------------------------------
  // Strict RFC 4648 Base64 codec (delegating encode/decode to java.util.Base64)
  // ---------------------------------------------------------------------------

  private def base64Sextet(ch: Char): Int =
    if ch >= 'A' && ch <= 'Z' then ch - 'A'
    else if ch >= 'a' && ch <= 'z' then ch - 'a' + 26
    else if ch >= '0' && ch <= '9' then ch - '0' + 52
    else if ch == '+' then 62
    else if ch == '/' then 63
    else -1

  private[jsonl] def encodeBase64(bytes: Chunk[Byte]): String =
    if bytes.isEmpty then ""
    else Base64.getEncoder.encodeToString(bytes.toArray)

  /** Decodes standard RFC 4648 Base64 while strictly rejecting whitespace, URL-safe characters,
    * malformed padding, impossible lengths (`mod 4 == 1`), and non-zero unused trailing bits.
    * Matches MoonBit v1 reader compatibility by accepting unpadded 2-char and 3-char final groups
    * (`AA`, `AAA`) while always emitting canonical padded output on encode.
    */
  private[jsonl] def decodeBase64Strict(
      raw: String
  ): Result[JsonlFormatError, Chunk[Byte]] =
    val len = raw.length
    if len == 0 then Result.succeed(Chunk.empty)
    else
      val rem = len % 4
      if rem == 1 then
        Result.fail(
          JsonlFormatError.InvalidField(
            "payload.binary.data_base64",
            s"invalid Base64 length $len (mod 4 == 1)"
          )
        )
      else
        val paddingCount =
          if rem != 0 then 0
          else if raw.charAt(len - 1) == '=' then
            if len >= 2 && raw.charAt(len - 2) == '=' then 2 else 1
          else 0

        val dataLen = len - paddingCount
        @tailrec
        def validateAlphabet(index: Int): Boolean =
          if index >= dataLen then true
          else if base64Sextet(raw.charAt(index)) < 0 then false
          else validateAlphabet(index + 1)

        if !validateAlphabet(0) then
          Result.fail(
            JsonlFormatError.InvalidField(
              "payload.binary.data_base64",
              "contains non-standard Base64 character, whitespace, or misplaced padding"
            )
          )
        else
          val effectiveRem =
            if paddingCount == 2 then 2
            else if paddingCount == 1 then 3
            else rem

          val trailingBitsOk =
            if effectiveRem == 2 then (base64Sextet(raw.charAt(dataLen - 1)) & 0x0f) == 0
            else if effectiveRem == 3 then (base64Sextet(raw.charAt(dataLen - 1)) & 0x03) == 0
            else true

          if !trailingBitsOk then
            Result.fail(
              JsonlFormatError.InvalidField(
                "payload.binary.data_base64",
                "non-zero unused trailing bits in final Base64 quantum"
              )
            )
          else
            val normalized =
              if rem == 2 then raw + "=="
              else if rem == 3 then raw + "="
              else raw
            Result.succeed(Chunk.from(Base64.getDecoder.decode(normalized)))

  // ---------------------------------------------------------------------------
  // Strict RFC 8259 JSON lexical / depth / collection-size pre-scanner
  // ---------------------------------------------------------------------------

  private enum ScanContainer:
    case Obj(entries: Int)
    case Arr(entries: Int)

  private enum ScanExpect:
    case Value
    case AfterValue
    case ObjKeyOrEnd(entries: Int)
    case ObjColon(entries: Int)
    case ObjKeyAfterComma(entries: Int)

  private def isJsonWs(ch: Char): Boolean =
    ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'

  private def isHexDigit(ch: Char): Boolean =
    (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')

  private def hexValue(ch: Char): Int =
    if ch >= '0' && ch <= '9' then ch - '0'
    else if ch >= 'a' && ch <= 'f' then ch - 'a' + 10
    else ch - 'A' + 10

  private def parseHex4(text: String, start: Int): Int =
    (hexValue(text.charAt(start)) << 12) |
      (hexValue(text.charAt(start + 1)) << 8) |
      (hexValue(text.charAt(start + 2)) << 4) |
      hexValue(text.charAt(start + 3))

  private def skipWs(text: String, start: Int): Int =
    val len = text.length
    @tailrec
    def loop(i: Int): Int =
      if i < len && isJsonWs(text.charAt(i)) then loop(i + 1)
      else i
    loop(start)

  private def scanJsonString(text: String, openQuote: Int): Result[JsonlFormatError, Int] =
    val len = text.length
    @tailrec
    def loop(i: Int): Result[JsonlFormatError, Int] =
      if i >= len then Result.fail(JsonlFormatError.InvalidJson("unterminated JSON string"))
      else
        val ch = text.charAt(i)
        if ch == '"' then Result.succeed(i + 1)
        else if ch < 0x20 then
          Result.fail(
            JsonlFormatError.InvalidJson(
              s"unescaped control character U+${ch.toInt.toHexString} in JSON string"
            )
          )
        else if Character.isHighSurrogate(ch) then
          if i + 1 < len && Character.isLowSurrogate(text.charAt(i + 1)) then loop(i + 2)
          else
            Result.fail(
              JsonlFormatError.InvalidJson("unpaired high UTF-16 surrogate in JSON string")
            )
        else if Character.isLowSurrogate(ch) then
          Result.fail(JsonlFormatError.InvalidJson("unpaired low UTF-16 surrogate in JSON string"))
        else if ch == '\\' then
          if i + 1 >= len then
            Result.fail(JsonlFormatError.InvalidJson("truncated escape sequence in JSON string"))
          else
            text.charAt(i + 1) match
              case '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' => loop(i + 2)
              case 'u'                                            =>
                if i + 6 > len ||
                  !isHexDigit(text.charAt(i + 2)) ||
                  !isHexDigit(text.charAt(i + 3)) ||
                  !isHexDigit(text.charAt(i + 4)) ||
                  !isHexDigit(text.charAt(i + 5))
                then
                  Result.fail(JsonlFormatError.InvalidJson("invalid \\uXXXX escape in JSON string"))
                else
                  val code = parseHex4(text, i + 2)
                  if code >= 0xd800 && code <= 0xdbff then
                    // High surrogate escape MUST be followed by a low surrogate \uDC00..\uDFFF escape.
                    if i + 12 <= len &&
                      text.charAt(i + 6) == '\\' &&
                      text.charAt(i + 7) == 'u' &&
                      isHexDigit(text.charAt(i + 8)) &&
                      isHexDigit(text.charAt(i + 9)) &&
                      isHexDigit(text.charAt(i + 10)) &&
                      isHexDigit(text.charAt(i + 11))
                    then
                      val low = parseHex4(text, i + 8)
                      if low >= 0xdc00 && low <= 0xdfff then loop(i + 12)
                      else
                        Result.fail(
                          JsonlFormatError.InvalidJson(
                            "unpaired high surrogate escape in JSON string"
                          )
                        )
                    else
                      Result.fail(
                        JsonlFormatError.InvalidJson(
                          "unpaired high surrogate escape in JSON string"
                        )
                      )
                  else if code >= 0xdc00 && code <= 0xdfff then
                    Result.fail(
                      JsonlFormatError.InvalidJson("unpaired low surrogate escape in JSON string")
                    )
                  else loop(i + 6)
              case other =>
                Result.fail(JsonlFormatError.InvalidJson(s"illegal JSON escape '\\$other'"))
        else loop(i + 1)
    loop(openQuote + 1)

  private def scanJsonNumber(text: String, start: Int): Result[JsonlFormatError, Int] =
    val len = text.length
    val afterSign =
      if start < len && text.charAt(start) == '-' then start + 1 else start
    if afterSign >= len then Result.fail(JsonlFormatError.InvalidJson("incomplete JSON number"))
    else
      val firstDigit = text.charAt(afterSign)
      val afterInt: Result[JsonlFormatError, Int] =
        if firstDigit == '0' then
          val next = afterSign + 1
          if next < len && text.charAt(next) >= '0' && text.charAt(next) <= '9' then
            Result.fail(
              JsonlFormatError.InvalidJson("leading zero is not permitted in RFC 8259 JSON number")
            )
          else Result.succeed(next)
        else if firstDigit >= '1' && firstDigit <= '9' then
          @tailrec
          def scanDigits(i: Int): Int =
            if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then scanDigits(i + 1)
            else i
          Result.succeed(scanDigits(afterSign + 1))
        else Result.fail(JsonlFormatError.InvalidJson("invalid JSON number"))

      afterInt.flatMap { idxAfterInt =>
        val afterFrac: Result[JsonlFormatError, Int] =
          if idxAfterInt < len && text.charAt(idxAfterInt) == '.' then
            val fracStart = idxAfterInt + 1
            if fracStart >= len || text.charAt(fracStart) < '0' || text.charAt(fracStart) > '9' then
              Result.fail(
                JsonlFormatError.InvalidJson("trailing decimal point without fractional digits")
              )
            else
              @tailrec
              def scanFrac(i: Int): Int =
                if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then scanFrac(i + 1)
                else i
              Result.succeed(scanFrac(fracStart + 1))
          else Result.succeed(idxAfterInt)

        afterFrac.flatMap { idxAfterFrac =>
          if idxAfterFrac < len && (text.charAt(idxAfterFrac) == 'e' || text.charAt(
              idxAfterFrac
            ) == 'E')
          then
            val expSignIdx = idxAfterFrac + 1
            val expDigitsStart =
              if expSignIdx < len && (text.charAt(expSignIdx) == '+' || text.charAt(
                  expSignIdx
                ) == '-')
              then expSignIdx + 1
              else expSignIdx
            if expDigitsStart >= len || text.charAt(expDigitsStart) < '0' || text.charAt(
                expDigitsStart
              ) > '9'
            then Result.fail(JsonlFormatError.InvalidJson("missing exponent digits in JSON number"))
            else
              @tailrec
              def scanExp(i: Int, acc: Int): Result[JsonlFormatError, Int] =
                if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then
                  val nextAcc =
                    if acc > maxExponentAbs then acc
                    else acc * 10 + (text.charAt(i) - '0')
                  scanExp(i + 1, nextAcc)
                else if acc > maxExponentAbs then
                  Result.fail(
                    JsonlFormatError.InvalidJson(
                      s"JSON number exponent exceeds maximum supported magnitude $maxExponentAbs"
                    )
                  )
                else Result.succeed(i)
              scanExp(expDigitsStart, 0)
          else Result.succeed(idxAfterFrac)
        }
      }

  private[jsonl] def validateRfc8259Json(
      text: String,
      maxDepth: Int = maxJsonDepth,
      maxCollectionEntries: Int = maxJsonCollectionEntries
  ): Result[JsonlFormatError, Unit] =
    val len = text.length

    @tailrec
    def loop(
        pos: Int,
        expect: ScanExpect,
        stack: List[ScanContainer],
        depth: Int
    ): Result[JsonlFormatError, Unit] =
      val i = skipWs(text, pos)
      expect match
        case ScanExpect.Value =>
          if i >= len then Result.fail(JsonlFormatError.InvalidJson("unexpected end of JSON input"))
          else
            text.charAt(i) match
              case '{' =>
                val nextDepth = depth + 1
                if nextDepth > maxDepth then
                  Result.fail(
                    JsonlFormatError.InvalidJson(s"JSON nesting depth exceeds limit $maxDepth")
                  )
                else loop(i + 1, ScanExpect.ObjKeyOrEnd(0), stack, nextDepth)
              case '[' =>
                val nextDepth = depth + 1
                if nextDepth > maxDepth then
                  Result.fail(
                    JsonlFormatError.InvalidJson(s"JSON nesting depth exceeds limit $maxDepth")
                  )
                else
                  val afterWs = skipWs(text, i + 1)
                  if afterWs < len && text.charAt(afterWs) == ']' then
                    loop(afterWs + 1, ScanExpect.AfterValue, stack, depth)
                  else loop(afterWs, ScanExpect.Value, ScanContainer.Arr(1) :: stack, nextDepth)
              case '"' =>
                scanJsonString(text, i) match
                  case Result.Failure(err)  => Result.fail(err)
                  case panic: Result.Panic  => panic
                  case Result.Success(next) => loop(next, ScanExpect.AfterValue, stack, depth)
              case 't' =>
                if text.startsWith("true", i) then loop(i + 4, ScanExpect.AfterValue, stack, depth)
                else Result.fail(JsonlFormatError.InvalidJson("invalid JSON literal"))
              case 'f' =>
                if text.startsWith("false", i) then loop(i + 5, ScanExpect.AfterValue, stack, depth)
                else Result.fail(JsonlFormatError.InvalidJson("invalid JSON literal"))
              case 'n' =>
                if text.startsWith("null", i) then loop(i + 4, ScanExpect.AfterValue, stack, depth)
                else Result.fail(JsonlFormatError.InvalidJson("invalid JSON literal"))
              case c if c == '-' || (c >= '0' && c <= '9') =>
                scanJsonNumber(text, i) match
                  case Result.Failure(err)  => Result.fail(err)
                  case panic: Result.Panic  => panic
                  case Result.Success(next) => loop(next, ScanExpect.AfterValue, stack, depth)
              case other =>
                Result.fail(JsonlFormatError.InvalidJson(s"unexpected token '$other' at index $i"))

        case ScanExpect.ObjKeyOrEnd(entries) =>
          if i >= len then Result.fail(JsonlFormatError.InvalidJson("unterminated JSON object"))
          else if text.charAt(i) == '}' then loop(i + 1, ScanExpect.AfterValue, stack, depth - 1)
          else if text.charAt(i) == '"' then
            val nextEntries = entries + 1
            if nextEntries > maxCollectionEntries then
              Result.fail(
                JsonlFormatError.InvalidJson(
                  s"JSON object entry count exceeds limit $maxCollectionEntries"
                )
              )
            else
              scanJsonString(text, i) match
                case Result.Failure(err)  => Result.fail(err)
                case panic: Result.Panic  => panic
                case Result.Success(next) =>
                  loop(next, ScanExpect.ObjColon(nextEntries), stack, depth)
          else Result.fail(JsonlFormatError.InvalidJson(s"expected object key string at index $i"))

        case ScanExpect.ObjKeyAfterComma(entries) =>
          if i >= len then
            Result.fail(JsonlFormatError.InvalidJson("unterminated JSON object after comma"))
          else if text.charAt(i) == '"' then
            val nextEntries = entries + 1
            if nextEntries > maxCollectionEntries then
              Result.fail(
                JsonlFormatError.InvalidJson(
                  s"JSON object entry count exceeds limit $maxCollectionEntries"
                )
              )
            else
              scanJsonString(text, i) match
                case Result.Failure(err)  => Result.fail(err)
                case panic: Result.Panic  => panic
                case Result.Success(next) =>
                  loop(next, ScanExpect.ObjColon(nextEntries), stack, depth)
          else
            Result.fail(
              JsonlFormatError.InvalidJson(s"expected object key string after comma at index $i")
            )

        case ScanExpect.ObjColon(entries) =>
          if i < len && text.charAt(i) == ':' then
            loop(i + 1, ScanExpect.Value, ScanContainer.Obj(entries) :: stack, depth)
          else
            Result.fail(JsonlFormatError.InvalidJson(s"expected ':' after object key at index $i"))

        case ScanExpect.AfterValue =>
          stack match
            case Nil =>
              if i == len then Result.unit
              else
                Result.fail(JsonlFormatError.InvalidJson(s"unexpected trailing data at index $i"))
            case ScanContainer.Obj(entries) :: tail =>
              if i >= len then Result.fail(JsonlFormatError.InvalidJson("unterminated JSON object"))
              else if text.charAt(i) == ',' then
                loop(i + 1, ScanExpect.ObjKeyAfterComma(entries), tail, depth)
              else if text.charAt(i) == '}' then loop(i + 1, ScanExpect.AfterValue, tail, depth - 1)
              else Result.fail(JsonlFormatError.InvalidJson(s"expected ',' or '}' at index $i"))
            case ScanContainer.Arr(entries) :: tail =>
              if i >= len then Result.fail(JsonlFormatError.InvalidJson("unterminated JSON array"))
              else if text.charAt(i) == ',' then
                val nextEntries = entries + 1
                if nextEntries > maxCollectionEntries then
                  Result.fail(
                    JsonlFormatError.InvalidJson(
                      s"JSON array entry count exceeds limit $maxCollectionEntries"
                    )
                  )
                else loop(i + 1, ScanExpect.Value, ScanContainer.Arr(nextEntries) :: tail, depth)
              else if text.charAt(i) == ']' then loop(i + 1, ScanExpect.AfterValue, tail, depth - 1)
              else Result.fail(JsonlFormatError.InvalidJson(s"expected ',' or ']' at index $i"))

    loop(0, ScanExpect.Value, Nil, 0)

  // ---------------------------------------------------------------------------
  // Persistable RFC 8259 Structure.Value validation
  // ---------------------------------------------------------------------------

  /** Validates that `value` lies within the persistable JSONL v1 RFC 8259 value domain.
    *
    * Allows `Null`, `Bool`, `Integer`, finite `Decimal`, `BigNum`, scalar-valid `Str` (no lone
    * UTF-16 surrogates), `Sequence`, and `Record` (with scalar-valid keys) within configured depth
    * and collection limits. Rejects `Bytes`, `MapEntries`, `VariantCase`, `Instant`, `Duration`,
    * non-finite `Decimal`, and lone UTF-16 surrogates.
    */
  def validatePersistableJson(
      value: Structure.Value
  ): Result[JsonlFormatError, Unit] =
    validatePersistableJsonWith(value, maxJsonDepth, maxJsonCollectionEntries)

  private[jsonl] def validatePersistableJsonWith(
      root: Structure.Value,
      maxDepth: Int,
      maxCollectionEntries: Int
  ): Result[JsonlFormatError, Unit] =
    @tailrec
    def loop(work: List[(Structure.Value, Int)]): Result[JsonlFormatError, Unit] =
      work match
        case Nil                   => Result.unit
        case (node, depth) :: rest =>
          if depth > maxDepth then
            Result.fail(
              JsonlFormatError.InvalidField(
                "payload.json",
                s"JSON nesting depth exceeds limit $maxDepth"
              )
            )
          else
            node match
              case Structure.Value.Null       => loop(rest)
              case Structure.Value.Bool(_)    => loop(rest)
              case Structure.Value.Integer(_) => loop(rest)
              case Structure.Value.BigNum(bd) =>
                val sciExp = bd.precision.toLong - 1L - bd.scale.toLong
                if math.abs(sciExp) > maxExponentAbs.toLong ||
                  math.abs(bd.scale.toLong) > maxExponentAbs.toLong
                then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"JSON number exponent exceeds maximum supported magnitude $maxExponentAbs"
                    )
                  )
                else loop(rest)
              case Structure.Value.Decimal(d) =>
                if d.isNaN || d.isInfinite then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"non-finite decimal value ($d) is not valid RFC 8259 JSON"
                    )
                  )
                else loop(rest)
              case Structure.Value.Str(s) =>
                if SafeFileStem.hasLoneSurrogate(s) then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      "JSON string contains an unpaired UTF-16 surrogate"
                    )
                  )
                else loop(rest)
              case Structure.Value.Sequence(items) =>
                val nextDepth = depth + 1
                if nextDepth > maxDepth then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"JSON nesting depth exceeds limit $maxDepth"
                    )
                  )
                else if items.size > maxCollectionEntries then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"JSON array entry count (${items.size}) exceeds limit $maxCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def pushItems(
                      idx: Int,
                      acc: List[(Structure.Value, Int)]
                  ): List[(Structure.Value, Int)] =
                    if idx < 0 then acc
                    else pushItems(idx - 1, (items(idx), nextDepth) :: acc)
                  loop(pushItems(items.size - 1, rest))
              case Structure.Value.Record(fields) =>
                val nextDepth = depth + 1
                if nextDepth > maxDepth then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"JSON nesting depth exceeds limit $maxDepth"
                    )
                  )
                else if fields.size > maxCollectionEntries then
                  Result.fail(
                    JsonlFormatError.InvalidField(
                      "payload.json",
                      s"JSON object entry count (${fields.size}) exceeds limit $maxCollectionEntries"
                    )
                  )
                else
                  @tailrec
                  def pushFields(
                      idx: Int,
                      acc: List[(Structure.Value, Int)]
                  ): Result[JsonlFormatError, List[(Structure.Value, Int)]] =
                    if idx < 0 then Result.succeed(acc)
                    else
                      val (k, v) = fields(idx)
                      if SafeFileStem.hasLoneSurrogate(k) then
                        Result.fail(
                          JsonlFormatError.InvalidField(
                            "payload.json",
                            "JSON object key contains an unpaired UTF-16 surrogate"
                          )
                        )
                      else pushFields(idx - 1, (v, nextDepth) :: acc)
                  pushFields(fields.size - 1, rest) match
                    case Result.Failure(err)  => Result.fail(err)
                    case panic: Result.Panic  => panic
                    case Result.Success(next) => loop(next)
              case Structure.Value.Bytes(_) =>
                Result.fail(
                  JsonlFormatError.InvalidField(
                    "payload.json",
                    "Structure.Value.Bytes is not persistable in Payload.Json; use Payload.Binary"
                  )
                )
              case Structure.Value.MapEntries(_) =>
                Result.fail(
                  JsonlFormatError.InvalidField(
                    "payload.json",
                    "Structure.Value.MapEntries is not persistable in RFC 8259 Payload.Json"
                  )
                )
              case Structure.Value.VariantCase(_, _) =>
                Result.fail(
                  JsonlFormatError.InvalidField(
                    "payload.json",
                    "Structure.Value.VariantCase is not persistable in RFC 8259 Payload.Json"
                  )
                )
              case Structure.Value.Instant(_) =>
                Result.fail(
                  JsonlFormatError.InvalidField(
                    "payload.json",
                    "Structure.Value.Instant is not persistable in RFC 8259 Payload.Json"
                  )
                )
              case Structure.Value.Duration(_) =>
                Result.fail(
                  JsonlFormatError.InvalidField(
                    "payload.json",
                    "Structure.Value.Duration is not persistable in RFC 8259 Payload.Json"
                  )
                )

    loop(List((root, 0)))

  private def checkScalarText(text: String, field: String): Result[JsonlFormatError, Unit] =
    if SafeFileStem.hasLoneSurrogate(text) then
      Result.fail(
        JsonlFormatError.InvalidField(field, "string contains an unpaired UTF-16 surrogate")
      )
    else Result.unit

  // Envelope wraps {"payload":{"json":<value>}}, adding 2 nesting levels above the payload value.
  private val maxPayloadJsonDepth: Int = maxJsonDepth - 2

  private def validatePayloadForEncode(payload: Payload): Result[JsonlFormatError, Unit] =
    payload match
      case Payload.Json(value) =>
        validatePersistableJsonWith(value, maxPayloadJsonDepth, maxJsonCollectionEntries)
      case Payload.Binary(_, contentType) =>
        checkScalarText(contentType.value, "payload.binary.content_type")

  private[jsonl] def validateMetadataForEncode(
      metadata: EventMetadata
  ): Result[JsonlFormatError, Unit] =
    validateMetadataForEncodeWith(metadata, maxJsonCollectionEntries)

  private[jsonl] def validateMetadataForEncodeWith(
      metadata: EventMetadata,
      maxCollectionEntries: Int
  ): Result[JsonlFormatError, Unit] =
    for
      _ <- metadata.correlationId match
        case Maybe.Present(cid) => checkScalarText(cid.value, "metadata.correlation_id")
        case Maybe.Absent       => Result.unit
      _ <- metadata.causationId match
        case Maybe.Present(cid) => checkScalarText(cid.value, "metadata.causation_id")
        case Maybe.Absent       => Result.unit
      entries = metadata.entries
      _ <-
        if entries.size > maxCollectionEntries then
          Result.fail(
            JsonlFormatError.InvalidField(
              "metadata.custom",
              s"custom metadata entries (${entries.size}) exceed maximum allowed collection size ($maxCollectionEntries)"
            )
          )
        else Result.unit
      _ <-
        @tailrec
        def loop(i: Int): Result[JsonlFormatError, Unit] =
          if i >= entries.size then Result.unit
          else
            val (k, v) = entries(i)
            if SafeFileStem.hasLoneSurrogate(k) || SafeFileStem.hasLoneSurrogate(v) then
              Result.fail(
                JsonlFormatError.InvalidField(
                  "metadata.custom",
                  "metadata contains an unpaired UTF-16 surrogate"
                )
              )
            else loop(i + 1)
        loop(0)
    yield ()

  // ---------------------------------------------------------------------------
  // Internal JSON object helpers
  // ---------------------------------------------------------------------------

  private def parseStrictJsonValue(text: String): Result[JsonlFormatError, Structure.Value] =
    validateRfc8259Json(text, maxJsonDepth, maxJsonCollectionEntries).flatMap { _ =>
      Json.decode[Structure.Value](
        text,
        maxDepth = maxJsonDepth,
        maxCollectionSize = maxJsonCollectionEntries
      ) match
        case Result.Success(value) =>
          validatePersistableJson(value)
            .mapFailure(err =>
              JsonlFormatError.InvalidJson(s"decoded JSON failed validation: $err")
            )
            .map(_ => value)
        case Result.Failure(err) =>
          Result.fail(JsonlFormatError.InvalidJson(err.toString))
        case Result.Panic(err) =>
          Result.fail(JsonlFormatError.InvalidJson(s"JSON decoder panic: ${err.getMessage}"))
    }

  private def parseUniqueObject(
      value: Structure.Value,
      context: String
  ): Result[JsonlFormatError, Map[String, Structure.Value]] =
    value match
      case Structure.Value.Record(fields) =>
        @tailrec
        def loop(
            i: Int,
            acc: Map[String, Structure.Value]
        ): Result[JsonlFormatError, Map[String, Structure.Value]] =
          if i >= fields.size then Result.succeed(acc)
          else
            val (k, v) = fields(i)
            if acc.contains(k) then
              Result.fail(JsonlFormatError.InvalidField(k, s"duplicate JSON key '$k' in $context"))
            else loop(i + 1, acc.updated(k, v))
        loop(0, Map.empty)
      case _ =>
        Result.fail(JsonlFormatError.ExpectedObject(context))

  private def parseJsonObject(
      text: String,
      context: String
  ): Result[JsonlFormatError, Map[String, Structure.Value]] =
    parseStrictJsonValue(text).flatMap(v => parseUniqueObject(v, context))

  private def requireField(
      obj: Map[String, Structure.Value],
      field: String
  ): Result[JsonlFormatError, Structure.Value] =
    obj.get(field) match
      case Some(v) => Result.succeed(v)
      case None    => Result.fail(JsonlFormatError.MissingField(field))

  private def requireStringField(
      obj: Map[String, Structure.Value],
      field: String
  ): Result[JsonlFormatError, String] =
    requireField(obj, field).flatMap {
      case Structure.Value.Str(s) => Result.succeed(s)
      case _ => Result.fail(JsonlFormatError.InvalidField(field, "expected JSON string"))
    }

  private def optionalStringField(
      obj: Map[String, Structure.Value],
      field: String
  ): Result[JsonlFormatError, Maybe[String]] =
    obj.get(field) match
      case None | Some(Structure.Value.Null) => Result.succeed(Maybe.empty)
      case Some(Structure.Value.Str(s))      => Result.succeed(Maybe.Present(s))
      case Some(_)                           =>
        Result.fail(JsonlFormatError.InvalidField(field, "expected JSON string or null"))

  private def parseJsonInt64(
      value: Structure.Value,
      field: String
  ): Result[JsonlFormatError, Long] =
    value match
      case Structure.Value.Integer(n) => Result.succeed(n)
      case _                          =>
        Result.fail(JsonlFormatError.InvalidField(field, "expected exact 64-bit integer token"))

  private def parseJsonInt32(
      value: Structure.Value,
      field: String
  ): Result[JsonlFormatError, Int] =
    value match
      case Structure.Value.Integer(n) if n >= Int.MinValue.toLong && n <= Int.MaxValue.toLong =>
        Result.succeed(n.toInt)
      case _ =>
        Result.fail(JsonlFormatError.InvalidField(field, "expected exact 32-bit integer token"))

  private def checkRecordVersion(
      obj: Map[String, Structure.Value]
  ): Result[JsonlFormatError, Unit] =
    requireField(obj, "v").flatMap(parseJsonInt32(_, "v")).flatMap { v =>
      if v <= 0 || v > currentRecordVersion then
        Result.fail(JsonlFormatError.UnsupportedRecordVersion(v, currentRecordVersion))
      else Result.unit
    }

  // ---------------------------------------------------------------------------
  // Payload & metadata encoding / decoding
  // ---------------------------------------------------------------------------

  private def encodePayloadValue(payload: Payload): Structure.Value =
    payload match
      case Payload.Json(value) =>
        Structure.Value.Record(Chunk("json" -> value))
      case Payload.Binary(bytes, contentType) =>
        Structure.Value.Record(
          Chunk(
            "binary" -> Structure.Value.Record(
              Chunk(
                "content_type" -> Structure.Value.Str(contentType.value),
                "data_base64" -> Structure.Value.Str(encodeBase64(bytes))
              )
            )
          )
        )

  private def decodePayloadValue(value: Structure.Value): Result[JsonlFormatError, Payload] =
    value match
      case Structure.Value.Record(fields) =>
        if fields.size != 1 then
          Result.fail(
            JsonlFormatError.InvalidPayloadUnion(
              s"externally tagged payload must have exactly 1 variant key (got ${fields.size})"
            )
          )
        else
          val (tag, inner) = fields(0)
          tag match
            case "json"   => Result.succeed(Payload.Json(inner))
            case "binary" =>
              parseUniqueObject(inner, "payload.binary")
                .mapFailure {
                  case JsonlFormatError.ExpectedObject(_) =>
                    JsonlFormatError.InvalidPayloadUnion(
                      "binary payload variant must be a JSON object"
                    )
                  case other => other
                }
                .flatMap { binObj =>
                  for
                    ctRaw <- requireStringField(binObj, "content_type")
                    b64Raw <- requireStringField(binObj, "data_base64")
                    _ <-
                      if binObj.size != 2 then
                        Result.fail(
                          JsonlFormatError.InvalidPayloadUnion(
                            "binary payload object contains unexpected extra fields"
                          )
                        )
                      else Result.unit
                    ct <- ContentType
                      .parse(ctRaw)
                      .mapFailure(err =>
                        JsonlFormatError.InvalidField("payload.binary.content_type", err.toString)
                      )
                    bytes <- decodeBase64Strict(b64Raw)
                  yield Payload.Binary(bytes, ct)
                }
            case _ =>
              Result.fail(
                JsonlFormatError.InvalidPayloadUnion(
                  "unknown payload variant key; expected \"json\" or \"binary\""
                )
              )
      case _ =>
        Result.fail(JsonlFormatError.InvalidPayloadUnion("expected JSON object"))

  private def encodeMetadataOpt(metadata: EventMetadata): Maybe[Structure.Value] =
    val entries = metadata.entries
    val corrField = metadata.correlationId match
      case Maybe.Present(cid) => Chunk("correlation_id" -> Structure.Value.Str(cid.value))
      case Maybe.Absent       => Chunk.empty
    val causField = metadata.causationId match
      case Maybe.Present(cid) => Chunk("causation_id" -> Structure.Value.Str(cid.value))
      case Maybe.Absent       => Chunk.empty
    val customField =
      if entries.isEmpty then Chunk.empty
      else
        val customPairs = entries.map((k, v) => k -> Structure.Value.Str(v))
        Chunk("custom" -> Structure.Value.Record(customPairs))
    val allFields = corrField ++ causField ++ customField
    if allFields.isEmpty then Maybe.empty
    else Maybe.Present(Structure.Value.Record(allFields))

  private def decodeMetadataOpt(
      obj: Map[String, Structure.Value]
  ): Result[JsonlFormatError, EventMetadata] =
    obj.get("metadata") match
      case None | Some(Structure.Value.Null) => Result.succeed(EventMetadata.empty)
      case Some(metaVal)                     =>
        parseUniqueObject(metaVal, "metadata")
          .mapFailure {
            case JsonlFormatError.ExpectedObject(_) =>
              JsonlFormatError.InvalidField("metadata", "expected JSON object")
            case other => other
          }
          .flatMap { metaObj =>
            for
              corrOpt <- optionalStringField(metaObj, "correlation_id").flatMap {
                case Maybe.Absent        => Result.succeed(Maybe.empty)
                case Maybe.Present(text) =>
                  CorrelationId
                    .parse(text)
                    .mapFailure(err =>
                      JsonlFormatError.InvalidField("metadata.correlation_id", err.toString)
                    )
                    .map(Maybe.Present(_))
              }
              causOpt <- optionalStringField(metaObj, "causation_id").flatMap {
                case Maybe.Absent        => Result.succeed(Maybe.empty)
                case Maybe.Present(text) =>
                  CausationId
                    .parse(text)
                    .mapFailure(err =>
                      JsonlFormatError.InvalidField("metadata.causation_id", err.toString)
                    )
                    .map(Maybe.Present(_))
              }
              customMap <- metaObj.get("custom") match
                case None | Some(Structure.Value.Null) => Result.succeed(Map.empty[String, String])
                case Some(customVal)                   =>
                  parseUniqueObject(customVal, "metadata.custom")
                    .mapFailure {
                      case JsonlFormatError.ExpectedObject(_) =>
                        JsonlFormatError.InvalidField("metadata.custom", "expected JSON object")
                      case other => other
                    }
                    .flatMap { customObj =>
                      val pairs = customObj.toVector
                      @tailrec
                      def loop(
                          i: Int,
                          acc: Map[String, String]
                      ): Result[JsonlFormatError, Map[String, String]] =
                        if i >= pairs.size then Result.succeed(acc)
                        else
                          val (k, v) = pairs(i)
                          v match
                            case Structure.Value.Str(text) => loop(i + 1, acc.updated(k, text))
                            case _                         =>
                              Result.fail(
                                JsonlFormatError.InvalidField(
                                  "metadata.custom",
                                  s"expected string value for key '$k'"
                                )
                              )
                      loop(0, Map.empty)
                    }
            yield EventMetadata(
              correlationId = corrOpt,
              causationId = causOpt,
              custom = customMap
            )
          }

  // ---------------------------------------------------------------------------
  // Public codecs: Event line, Event batch, Manifest, Checkpoint, Snapshot
  // ---------------------------------------------------------------------------

  /** Encodes a persisted `StoredEvent[Payload]` as a single-line JSON string (without trailing
    * `\n`), validating persistable JSON payloads and scalar-valid text before serializing.
    */
  def encodeEventLine(
      event: StoredEvent[Payload],
      batch: Maybe[BatchPosition] = Maybe.empty
  ): Result[JsonlFormatError, String] =
    for
      _ <- checkScalarText(event.streamId.value, "stream_id")
      _ <- event.streamType match
        case Maybe.Present(st) => checkScalarText(st.value, "stream_type")
        case Maybe.Absent      => Result.unit
      _ <- checkScalarText(event.eventId.value, "event_id")
      _ <- checkScalarText(event.eventType.value, "event_type")
      _ <- validateMetadataForEncode(event.metadata)
      _ <- validatePayloadForEncode(event.data)
    yield
      val base = Chunk[(String, Structure.Value)](
        "v" -> Structure.Value.Integer(currentRecordVersion.toLong),
        "global_position" -> Structure.Value.Integer(event.globalPosition.toLong),
        "stream_id" -> Structure.Value.Str(event.streamId.value)
      )
      val withType = event.streamType match
        case Maybe.Present(st) => base.append("stream_type" -> Structure.Value.Str(st.value))
        case Maybe.Absent      => base
      val mid = withType ++ Chunk[(String, Structure.Value)](
        "stream_version" -> Structure.Value.Integer(event.streamVersion.toLong),
        "event_id" -> Structure.Value.Str(event.eventId.value),
        "event_type" -> Structure.Value.Str(event.eventType.value),
        "schema_version" -> Structure.Value.Integer(event.schemaVersion.toInt.toLong),
        "recorded_at" -> Structure.Value.Integer(event.recordedAt.epochMillis)
      )
      val withMeta = encodeMetadataOpt(event.metadata) match
        case Maybe.Present(metaVal) => mid.append("metadata" -> metaVal)
        case Maybe.Absent           => mid
      val withBatch = batch match
        case Maybe.Present(bp) =>
          withMeta.append(
            "batch" -> Structure.Value.Record(
              Chunk(
                "index" -> Structure.Value.Integer(bp.index.toLong),
                "size" -> Structure.Value.Integer(bp.size.toLong)
              )
            )
          )
        case Maybe.Absent => withMeta
      val complete = withBatch.append("payload" -> encodePayloadValue(event.data))
      Json.encode(Structure.Value.Record(complete))

  /** Encodes a same-stream batch of committed `StoredEvent[Payload]` records into a contiguous
    * UTF-8 byte buffer with `\n`-terminated lines and grouped `"batch"` framing when
    * `events.size > 1`.
    */
  def encodeEventBatch(
      events: Chunk[StoredEvent[Payload]]
  ): Result[JsonlFormatError, Chunk[Byte]] =
    val len = events.size
    if len == 0 then Result.succeed(Chunk.empty)
    else
      val expectedStream = events(0).streamId
      @tailrec
      def loop(
          index: Int,
          acc: Vector[Byte]
      ): Result[JsonlFormatError, Chunk[Byte]] =
        if index >= len then Result.succeed(Chunk.from(acc))
        else
          val evt = events(index)
          if evt.streamId != expectedStream then
            Result.fail(
              JsonlFormatError.InvalidBatchFraming(
                s"mixed stream IDs in event batch: expected '${expectedStream.value}', found '${evt.streamId.value}'"
              )
            )
          else
            val batchOptRes: Result[JsonlFormatError, Maybe[BatchPosition]] =
              if len > 1 then BatchPosition.parse(index, len).map(Maybe.Present(_))
              else Result.succeed(Maybe.empty)
            val lineRes: Result[JsonlFormatError, String] =
              batchOptRes.flatMap(batchOpt => encodeEventLine(evt, batchOpt))
            lineRes match
              case Result.Failure(err)  => Result.fail(err)
              case panic: Result.Panic  => panic
              case Result.Success(line) =>
                val lineBytes = line.getBytes(StandardCharsets.UTF_8)
                val nextAcc = (acc ++ lineBytes) :+ '\n'.toByte
                loop(index + 1, nextAcc)
      loop(0, Vector.empty)

  /** Decodes a single JSONL event line (without trailing `\n`) into a validated `DecodedEventLine`.
    */
  def decodeEventLine(line: String): Result[JsonlFormatError, DecodedEventLine] =
    for
      obj <- parseJsonObject(line, "event line")
      _ <- checkRecordVersion(obj)
      rawGp <- requireField(obj, "global_position").flatMap(parseJsonInt64(_, "global_position"))
      globalPosition <- GlobalPosition
        .parse(rawGp)
        .mapFailure(err => JsonlFormatError.InvalidField("global_position", err.toString))
      rawStreamId <- requireStringField(obj, "stream_id")
      streamId <- StreamId
        .parse(rawStreamId)
        .mapFailure(err => JsonlFormatError.InvalidField("stream_id", err.toString))
      streamType <- optionalStringField(obj, "stream_type").flatMap {
        case Maybe.Absent        => Result.succeed(Maybe.empty)
        case Maybe.Present(text) =>
          StreamType
            .parse(text)
            .mapFailure(err => JsonlFormatError.InvalidField("stream_type", err.toString))
            .map(Maybe.Present(_))
      }
      rawSv <- requireField(obj, "stream_version").flatMap(parseJsonInt64(_, "stream_version"))
      streamVersion <- StreamVersion
        .parse(rawSv)
        .mapFailure(err => JsonlFormatError.InvalidField("stream_version", err.toString))
      rawEventId <- requireStringField(obj, "event_id")
      eventId <- EventId
        .parse(rawEventId)
        .mapFailure(err => JsonlFormatError.InvalidField("event_id", err.toString))
      rawEventType <- requireStringField(obj, "event_type")
      eventType <- EventType
        .parse(rawEventType)
        .mapFailure(err => JsonlFormatError.InvalidField("event_type", err.toString))
      rawSchema <- requireField(obj, "schema_version").flatMap(parseJsonInt32(_, "schema_version"))
      schemaVersion <- SchemaVersion
        .parse(rawSchema)
        .mapFailure(err => JsonlFormatError.InvalidField("schema_version", err.toString))
      rawTs <- requireField(obj, "recorded_at").flatMap(parseJsonInt64(_, "recorded_at"))
      recordedAt <- Timestamp
        .parse(rawTs)
        .mapFailure(err => JsonlFormatError.InvalidField("recorded_at", err.toString))
      metadata <- decodeMetadataOpt(obj)
      batch <- obj.get("batch") match
        case None | Some(Structure.Value.Null) => Result.succeed(Maybe.empty)
        case Some(batchVal)                    =>
          parseUniqueObject(batchVal, "batch")
            .mapFailure {
              case JsonlFormatError.ExpectedObject(_) =>
                JsonlFormatError.InvalidBatchFraming("batch field must be a JSON object")
              case other => other
            }
            .flatMap { bObj =>
              for
                idx <- requireField(bObj, "index").flatMap(parseJsonInt32(_, "batch.index"))
                sz <- requireField(bObj, "size").flatMap(parseJsonInt32(_, "batch.size"))
                bp <- BatchPosition.parse(idx, sz)
              yield Maybe.Present(bp)
            }
      payload <- requireField(obj, "payload").flatMap(decodePayloadValue)
    yield DecodedEventLine.create(
      event = StoredEvent(
        eventId = eventId,
        streamId = streamId,
        streamType = streamType,
        streamVersion = streamVersion,
        globalPosition = globalPosition,
        eventType = eventType,
        schemaVersion = schemaVersion,
        recordedAt = recordedAt,
        metadata = metadata,
        data = payload
      ),
      batch = batch
    )

  /** Encodes a `StoreManifest` as compact JSON text for `manifest.json`. */
  def encodeManifest(manifest: StoreManifest): String =
    Json.encode(
      Structure.Value.Record(
        Chunk(
          "format_version" -> Structure.Value.Integer(manifest.formatVersion.toLong),
          "layout" -> Structure.Value.Str(manifest.layout.asString)
        )
      )
    )

  /** Decodes `manifest.json` text into a `StoreManifest`.
    *
    * Checks `format_version > currentFormatVersion` BEFORE parsing version-specific `layout` tokens
    * so future manifests with new layout names report `UnsupportedRecordVersion`.
    */
  def decodeManifest(text: String): Result[JsonlFormatError, StoreManifest] =
    for
      obj <- parseJsonObject(text, "manifest")
      formatVersion <- requireField(obj, "format_version").flatMap(
        parseJsonInt32(_, "format_version")
      )
      _ <-
        if formatVersion <= 0 then
          Result.fail(
            JsonlFormatError.InvalidField("format_version", s"must be >= 1 (got $formatVersion)")
          )
        else if formatVersion > currentFormatVersion then
          Result.fail(
            JsonlFormatError.UnsupportedRecordVersion(formatVersion, currentFormatVersion)
          )
        else Result.unit
      layoutRaw <- requireStringField(obj, "layout")
      layout <- JsonlLayout.parse(layoutRaw) match
        case Maybe.Present(parsed) => Result.succeed(parsed)
        case Maybe.Absent          =>
          Result.fail(JsonlFormatError.InvalidField("layout", s"unknown layout '$layoutRaw'"))
      manifest <- StoreManifest.parse(layout, formatVersion)
    yield manifest

  /** Encodes a `CheckpointRecord` as compact JSON text for `checkpoints/<SafeFileStem>.json`. */
  def encodeCheckpoint(record: CheckpointRecord): Result[JsonlFormatError, String] =
    checkScalarText(record.projectionName.value, "projection_name").map { _ =>
      Json.encode(
        Structure.Value.Record(
          Chunk(
            "v" -> Structure.Value.Integer(currentRecordVersion.toLong),
            "projection_name" -> Structure.Value.Str(record.projectionName.value),
            "global_position" -> Structure.Value.Integer(record.globalPosition.toLong),
            "updated_at" -> Structure.Value.Integer(record.updatedAt.epochMillis)
          )
        )
      )
    }

  /** Decodes checkpoint JSON text into a validated `CheckpointRecord`. */
  def decodeCheckpoint(text: String): Result[JsonlFormatError, CheckpointRecord] =
    for
      obj <- parseJsonObject(text, "checkpoint")
      _ <- checkRecordVersion(obj)
      rawProj <- requireStringField(obj, "projection_name")
      projectionName <- ProjectionName
        .parse(rawProj)
        .mapFailure(err => JsonlFormatError.InvalidField("projection_name", err.toString))
      rawGp <- requireField(obj, "global_position").flatMap(parseJsonInt64(_, "global_position"))
      globalPosition <- GlobalPosition
        .parse(rawGp)
        .mapFailure(err => JsonlFormatError.InvalidField("global_position", err.toString))
      rawTs <- requireField(obj, "updated_at").flatMap(parseJsonInt64(_, "updated_at"))
      updatedAt <- Timestamp
        .parse(rawTs)
        .mapFailure(err => JsonlFormatError.InvalidField("updated_at", err.toString))
    yield CheckpointRecord(projectionName, globalPosition, updatedAt)

  /** Encodes a `Snapshot` as compact JSON text using an externally tagged `payload` union. */
  def encodeSnapshot(snapshot: Snapshot): Result[JsonlFormatError, String] =
    for
      _ <- checkScalarText(snapshot.streamId.value, "stream_id")
      _ <- validatePayloadForEncode(snapshot.payload)
    yield Json.encode(
      Structure.Value.Record(
        Chunk(
          "v" -> Structure.Value.Integer(currentRecordVersion.toLong),
          "stream_id" -> Structure.Value.Str(snapshot.streamId.value),
          "stream_version" -> Structure.Value.Integer(snapshot.streamVersion.toLong),
          "schema_version" -> Structure.Value.Integer(snapshot.schemaVersion.toInt.toLong),
          "recorded_at" -> Structure.Value.Integer(snapshot.recordedAt.epochMillis),
          "payload" -> encodePayloadValue(snapshot.payload)
        )
      )
    )

  /** Decodes snapshot JSON text into a validated `Snapshot`. */
  def decodeSnapshot(text: String): Result[JsonlFormatError, Snapshot] =
    for
      obj <- parseJsonObject(text, "snapshot")
      _ <- checkRecordVersion(obj)
      rawStreamId <- requireStringField(obj, "stream_id")
      streamId <- StreamId
        .parse(rawStreamId)
        .mapFailure(err => JsonlFormatError.InvalidField("stream_id", err.toString))
      rawSv <- requireField(obj, "stream_version").flatMap(parseJsonInt64(_, "stream_version"))
      streamVersion <- StreamVersion
        .parse(rawSv)
        .mapFailure(err => JsonlFormatError.InvalidField("stream_version", err.toString))
      rawSchema <- requireField(obj, "schema_version").flatMap(parseJsonInt32(_, "schema_version"))
      schemaVersion <- SchemaVersion
        .parse(rawSchema)
        .mapFailure(err => JsonlFormatError.InvalidField("schema_version", err.toString))
      rawTs <- requireField(obj, "recorded_at").flatMap(parseJsonInt64(_, "recorded_at"))
      recordedAt <- Timestamp
        .parse(rawTs)
        .mapFailure(err => JsonlFormatError.InvalidField("recorded_at", err.toString))
      payload <- requireField(obj, "payload").flatMap(decodePayloadValue)
    yield Snapshot(
      streamId = streamId,
      streamVersion = streamVersion,
      schemaVersion = schemaVersion,
      payload = payload,
      recordedAt = recordedAt
    )
end JsonlCodec
