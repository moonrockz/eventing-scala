package moonrockz.eventing.postgres

import java.nio.charset.StandardCharsets
import kyo.Chunk
import kyo.Json
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.SqlException
import kyo.SqlRow
import kyo.Structure
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.CausationId
import moonrockz.eventing.CodecError
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.Payload
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.Snapshot
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp
import scala.annotation.tailrec

/** Three-way PostgreSQL payload storage discriminator mirroring the `payload_kind` CHECK constraint
  * on `events` and `snapshots`.
  */
enum PgPayloadKind derives CanEqual:
  /** Standard `Payload.Json` without `U+0000`, persisted natively in `data JSONB`. */
  case Jsonb

  /** Valid RFC 8259 `Payload.Json` containing `U+0000`, persisted losslessly in
    * `data_binary BYTEA`.
    */
  case JsonRaw

  /** `Payload.Binary` with a `ContentType`, persisted in `data_binary BYTEA` + `content_type TEXT`.
    */
  case Binary

  /** Returns the canonical SQL discriminator text (`'jsonb'`, `'json_raw'`, or `'binary'`). */
  def asString: String =
    this match
      case PgPayloadKind.Jsonb   => "jsonb"
      case PgPayloadKind.JsonRaw => "json_raw"
      case PgPayloadKind.Binary  => "binary"
end PgPayloadKind

object PgPayloadKind:
  /** Parses a SQL `payload_kind` discriminator string into `PgPayloadKind`. */
  def parse(raw: String): Result[EventStoreError, PgPayloadKind] =
    raw match
      case "jsonb"    => Result.succeed(PgPayloadKind.Jsonb)
      case "json_raw" => Result.succeed(PgPayloadKind.JsonRaw)
      case "binary"   => Result.succeed(PgPayloadKind.Binary)
      case _          =>
        Result.fail(EventStoreError.StorageError(s"unknown payload_kind in PostgreSQL row: $raw"))
end PgPayloadKind

/** Immutable PostgreSQL boundary DTO for an encoded `Payload` satisfying the 3-way mutually
  * exclusive `payload_kind` CHECK constraint, paired with its canonicalized `Payload`.
  */
final case class PgEncodedPayload private[postgres] (
    kind: PgPayloadKind,
    dataJson: Maybe[String],
    dataBinary: Maybe[Chunk[Byte]],
    contentType: Maybe[String],
    canonicalPayload: Payload
) derives CanEqual

object PgEncodedPayload:
  /** Validates, canonicalizes, and encodes a domain `Payload` into a `PgEncodedPayload` DTO. */
  def fromPayload(payload: Payload): Result[EventStoreError, PgEncodedPayload] =
    PgCodec.encodePayload(payload)

  private[postgres] def apply(
      kind: PgPayloadKind,
      dataJson: Maybe[String],
      dataBinary: Maybe[Chunk[Byte]],
      contentType: Maybe[String],
      canonicalPayload: Payload
  ): PgEncodedPayload =
    new PgEncodedPayload(kind, dataJson, dataBinary, contentType, canonicalPayload)
end PgEncodedPayload

/** Immutable PostgreSQL boundary DTO for an encoded `EventMetadata`.
  *
  * Stores custom metadata natively in `metadata JSONB` unless any key or value contains `U+0000`,
  * in which case `metadataJson` is `"{}"` and lossless UTF-8 JSON bytes are stored in
  * `metadataRaw`.
  */
final case class PgEncodedMetadata private[postgres] (
    correlationId: Maybe[String],
    causationId: Maybe[String],
    metadataJson: String,
    metadataRaw: Maybe[Chunk[Byte]]
) derives CanEqual

object PgEncodedMetadata:
  /** Validates and encodes a domain `EventMetadata` into a `PgEncodedMetadata` DTO. */
  def fromMetadata(metadata: EventMetadata): Result[EventStoreError, PgEncodedMetadata] =
    PgCodec.encodeMetadata(metadata)

  private[postgres] def apply(
      correlationId: Maybe[String],
      causationId: Maybe[String],
      metadataJson: String,
      metadataRaw: Maybe[Chunk[Byte]]
  ): PgEncodedMetadata =
    new PgEncodedMetadata(correlationId, causationId, metadataJson, metadataRaw)
end PgEncodedMetadata

/** Pure PostgreSQL payload, metadata, timestamp, and `SqlRow` codec matching `moonrockz/eventing`
  * `v0.5.0` with canonical JSON key-order normalization and checked finite `TIMESTAMPTZ` bounds.
  */
object PgCodec:
  /** Maximum JSON nesting depth aligned with Wave C/D.1 for cross-target stack safety. */
  val maxJsonDepth: Int = 512

  /** Maximum JSON array elements or object entries per container aligned with Wave C/D.1. */
  val maxJsonCollectionEntries: Int = 1_000_000

  /** Maximum decimal scientific exponent magnitude (IEEE-754 finite double range). */
  val maxJsonExponentAbs: Int = 308

  /** Maximum finite UTC epoch milliseconds representable in PostgreSQL `TIMESTAMPTZ`
    * (`294276-12-31T23:59:59.999Z`), preventing `TIMESTAMPTZ` overflow and wraparound.
    */
  val maxPgTimestampMillis: Long = 9_224_318_015_999_999L

  private def encodeError(reason: String): EventStoreError =
    EventStoreError.CodecError(CodecError.EncodeFailed(reason))

  /** Returns whether `text` contains the ASCII NUL code point (`U+0000`). */
  def stringContainsNul(text: String): Boolean =
    text.indexOf('\u0000') >= 0

  /** Returns whether `text` contains any unpaired UTF-16 surrogate code unit. */
  def hasLoneSurrogate(text: String): Boolean =
    val len = text.length
    @tailrec
    def loop(idx: Int): Boolean =
      if idx >= len then false
      else
        val c = text.charAt(idx)
        if Character.isHighSurrogate(c) then
          if idx + 1 < len && Character.isLowSurrogate(text.charAt(idx + 1)) then loop(idx + 2)
          else true
        else if Character.isLowSurrogate(c) then true
        else loop(idx + 1)
    loop(0)

  /** Returns whether a `Structure.Value` contains any string or object key with `U+0000`. */
  def jsonContainsNul(root: Structure.Value): Boolean =
    @tailrec
    def loop(stack: List[Structure.Value]): Boolean =
      stack match
        case Nil          => false
        case node :: rest =>
          node match
            case Structure.Value.Str(s) =>
              if stringContainsNul(s) then true else loop(rest)
            case Structure.Value.Sequence(items) =>
              loop(items.toList ::: rest)
            case Structure.Value.Record(fields) =>
              if fields.exists((k, _) => stringContainsNul(k)) then true
              else loop(fields.map(_._2).toList ::: rest)
            case Structure.Value.Null | Structure.Value.Bool(_) | Structure.Value.Integer(_) |
                Structure.Value.Decimal(_) | Structure.Value.BigNum(_) | Structure.Value.Bytes(_) |
                Structure.Value.MapEntries(_) | Structure.Value.VariantCase(_, _) |
                Structure.Value.Instant(_) | Structure.Value.Duration(_) =>
              loop(rest)
    loop(List(root))

  /** Validates that `text` contains neither NUL (`\u0000`) nor lone UTF-16 surrogates for
    * PostgreSQL `TEXT` columns.
    */
  def validatePgText(field: String, text: String): Result[EventStoreError, String] =
    if stringContainsNul(text) then
      Result.fail(encodeError(s"$field cannot contain NUL (\\u0000) in PostgreSQL TEXT"))
    else if hasLoneSurrogate(text) then
      Result.fail(encodeError(s"$field contains a lone UTF-16 surrogate"))
    else Result.succeed(text)

  /** Validates an optional PostgreSQL `TEXT` field. */
  def validateOptionalPgText(
      field: String,
      value: Maybe[String]
  ): Result[EventStoreError, Maybe[String]] =
    value match
      case Maybe.Absent     => Result.succeed(Maybe.empty)
      case Maybe.Present(s) => validatePgText(field, s).map(Maybe.Present(_))

  /** Validates that `timestamp` lies within PostgreSQL's finite non-negative `TIMESTAMPTZ` range.
    */
  def validatePgTimestamp(timestamp: Timestamp): Result[EventStoreError, Long] =
    val ms = timestamp.epochMillis
    if ms < 0L || ms > maxPgTimestampMillis then
      Result.fail(
        encodeError(
          s"timestamp $ms ms is outside PostgreSQL finite TIMESTAMPTZ range [0, $maxPgTimestampMillis]"
        )
      )
    else Result.succeed(ms)

  /** Encodes an `ExpectedVersion` into `(expectedKind, optionalExpectedVersion)` for
    * `append_events`.
    */
  def encodeExpectedVersion(expected: ExpectedVersion): (String, Maybe[Long]) =
    expected match
      case ExpectedVersion.Any          => ("any", Maybe.empty)
      case ExpectedVersion.NoStream     => ("no_stream", Maybe.empty)
      case ExpectedVersion.StreamExists => ("stream_exists", Maybe.empty)
      case ExpectedVersion.Exact(ver)   => ("exact", Maybe.Present(ver.toLong))

  /** Canonicalizes `Structure.Value` recursively by sorting `Record` fields lexicographically by
    * key so PostgreSQL `JSONB` key reordering never causes structural inequality between fresh
    * `AppendResult`, `readStream`, `readAll`, and idempotent retries.
    */
  def canonicalizeJsonValue(root: Structure.Value): Structure.Value =
    // Stack-safe post-order canonicalization with sorted record keys.
    enum Frame:
      case Enter(node: Structure.Value)
      case BuildSeq(count: Int)
      case BuildRec(keys: Chunk[String])

    @tailrec
    def loop(frames: List[Frame], values: List[Structure.Value]): Structure.Value =
      frames match
        case Nil =>
          values.headOption.getOrElse(Structure.Value.Null)
        case Frame.Enter(node) :: rest =>
          node match
            case Structure.Value.Sequence(items) =>
              val childFrames = items.foldRight[List[Frame]](Frame.BuildSeq(items.length) :: rest) {
                (item, acc) => Frame.Enter(item) :: acc
              }
              loop(childFrames, values)
            case Structure.Value.Record(fields) =>
              val sorted = Chunk.from(fields.toList.sortBy(_._1))
              val keys = sorted.map(_._1)
              val childFrames = sorted.foldRight[List[Frame]](Frame.BuildRec(keys) :: rest) {
                (entry, acc) => Frame.Enter(entry._2) :: acc
              }
              loop(childFrames, values)
            case Structure.Value.Decimal(d) =>
              val normalized = if d == 0.0 then 0.0 else d
              loop(rest, Structure.Value.Decimal(normalized) :: values)
            case leaf @ (Structure.Value.Null | Structure.Value.Bool(_) |
                Structure.Value.Integer(_) | Structure.Value.BigNum(_) | Structure.Value.Str(_) |
                Structure.Value.Bytes(_) | Structure.Value.MapEntries(_) |
                Structure.Value.VariantCase(_, _) | Structure.Value.Instant(_) |
                Structure.Value.Duration(_)) =>
              loop(rest, leaf :: values)
        case Frame.BuildSeq(count) :: rest =>
          val (taken, remaining) = values.splitAt(count)
          loop(rest, Structure.Value.Sequence(Chunk.from(taken.reverse)) :: remaining)
        case Frame.BuildRec(keys) :: rest =>
          val (taken, remaining) = values.splitAt(keys.length)
          val rebuilt = keys.zip(Chunk.from(taken.reverse))
          loop(rest, Structure.Value.Record(rebuilt) :: remaining)

    loop(List(Frame.Enter(root)), Nil)
  end canonicalizeJsonValue

  /** Validates that `root` contains only RFC 8259 persistable JSON nodes within depth, collection,
    * exponent, duplicate-key, and UTF-16 surrogate bounds.
    */
  def validatePersistableJson(root: Structure.Value): Result[EventStoreError, Unit] =
    @tailrec
    def loop(stack: List[(Structure.Value, Int)]): Result[EventStoreError, Unit] =
      stack match
        case Nil                   => Result.unit
        case (node, depth) :: rest =>
          if depth > maxJsonDepth then
            Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
          else
            node match
              case Structure.Value.Null | Structure.Value.Bool(_) | Structure.Value.Integer(_) =>
                loop(rest)
              case Structure.Value.Decimal(d) =>
                if d.isNaN || d.isInfinite then
                  Result.fail(
                    encodeError(s"non-finite decimal value ($d) is not valid RFC 8259 JSON")
                  )
                else loop(rest)
              case Structure.Value.BigNum(bd) =>
                val sciExp = bd.precision.toLong - 1L - bd.scale.toLong
                if math.abs(sciExp) > maxJsonExponentAbs.toLong ||
                  math.abs(bd.scale.toLong) > maxJsonExponentAbs.toLong
                then
                  Result.fail(
                    encodeError(
                      s"JSON number exponent exceeds maximum supported magnitude $maxJsonExponentAbs"
                    )
                  )
                else loop(rest)
              case Structure.Value.Str(s) =>
                if hasLoneSurrogate(s) then
                  Result.fail(encodeError("JSON string contains a lone UTF-16 surrogate"))
                else loop(rest)
              case Structure.Value.Sequence(items) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
                else if items.length > maxJsonCollectionEntries then
                  Result.fail(
                    encodeError(
                      s"JSON array length ${items.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  val pushed = items.foldRight(rest)((item, acc) => (item, nextDepth) :: acc)
                  loop(pushed)
              case Structure.Value.Record(fields) =>
                val nextDepth = depth + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(encodeError(s"JSON nesting depth exceeds maximum $maxJsonDepth"))
                else if fields.length > maxJsonCollectionEntries then
                  Result.fail(
                    encodeError(
                      s"JSON object entry count ${fields.length} exceeds maximum $maxJsonCollectionEntries"
                    )
                  )
                else
                  checkRecordKeys(fields, 0, Set.empty) match
                    case Result.Failure(err) => Result.fail(err)
                    case panic: Result.Panic => panic
                    case Result.Success(_)   =>
                      val pushed =
                        fields.foldRight(rest)((entry, acc) => (entry._2, nextDepth) :: acc)
                      loop(pushed)
              case Structure.Value.Bytes(_) =>
                Result.fail(encodeError("Structure.Value.Bytes is not valid RFC 8259 JSON"))
              case Structure.Value.MapEntries(_) =>
                Result.fail(encodeError("Structure.Value.MapEntries is not valid RFC 8259 JSON"))
              case Structure.Value.VariantCase(_, _) =>
                Result.fail(encodeError("Structure.Value.VariantCase is not valid RFC 8259 JSON"))
              case Structure.Value.Instant(_) =>
                Result.fail(encodeError("Structure.Value.Instant is not valid RFC 8259 JSON"))
              case Structure.Value.Duration(_) =>
                Result.fail(encodeError("Structure.Value.Duration is not valid RFC 8259 JSON"))

    loop(List((root, 0)))
  end validatePersistableJson

  @tailrec
  private def checkRecordKeys(
      fields: Chunk[(String, Structure.Value)],
      idx: Int,
      seen: Set[String]
  ): Result[EventStoreError, Unit] =
    if idx >= fields.length then Result.unit
    else
      val key = fields(idx)._1
      if hasLoneSurrogate(key) then
        Result.fail(encodeError("JSON object key contains a lone UTF-16 surrogate"))
      else if seen.contains(key) then Result.fail(encodeError(s"duplicate JSON object key '$key'"))
      else checkRecordKeys(fields, idx + 1, seen + key)

  /** Strict RFC 8259 JSON syntax validator checking depth, collection bounds, duplicate keys,
    * exponents, leading zeros, and unescaped control chars before handing text to `Json.decode`.
    */
  private[postgres] def validateStrictJsonText(text: String): Result[String, Unit] =
    val len = text.length

    @tailrec
    def skipWs(i: Int): Int =
      if i < len then
        text.charAt(i) match
          case ' ' | '\t' | '\n' | '\r' => skipWs(i + 1)
          case _                        => i
      else i

    def parseHex4(i: Int): Result[String, Int] =
      if i + 4 > len then Result.fail("truncated \\uXXXX escape")
      else
        @tailrec
        def loop(k: Int, acc: Int): Result[String, Int] =
          if k == 4 then Result.succeed(acc)
          else
            val c = text.charAt(i + k)
            val digit =
              if c >= '0' && c <= '9' then c - '0'
              else if c >= 'a' && c <= 'f' then 10 + (c - 'a')
              else if c >= 'A' && c <= 'F' then 10 + (c - 'A')
              else -1
            if digit < 0 then Result.fail(s"invalid hex digit '$c' in \\u escape")
            else loop(k + 1, (acc << 4) | digit)
        loop(0, 0)

    def scanString(start: Int): Result[String, (String, Int)] =
      // Local StringBuilder for O(n) string unescaping; never escapes this method.
      val sb = new java.lang.StringBuilder()
      @tailrec
      def loop(i: Int): Result[String, (String, Int)] =
        if i >= len then Result.fail("unterminated JSON string")
        else
          val c = text.charAt(i)
          if c == '"' then Result.succeed((sb.toString, i + 1))
          else if c < 0x20 then Result.fail("unescaped control character in JSON string")
          else if c == '\\' then
            if i + 1 >= len then Result.fail("truncated escape sequence in JSON string")
            else
              text.charAt(i + 1) match
                case '"'  => sb.append('"'); loop(i + 2)
                case '\\' => sb.append('\\'); loop(i + 2)
                case '/'  => sb.append('/'); loop(i + 2)
                case 'b'  => sb.append('\b'); loop(i + 2)
                case 'f'  => sb.append('\f'); loop(i + 2)
                case 'n'  => sb.append('\n'); loop(i + 2)
                case 'r'  => sb.append('\r'); loop(i + 2)
                case 't'  => sb.append('\t'); loop(i + 2)
                case 'u'  =>
                  parseHex4(i + 2) match
                    case Result.Failure(err)  => Result.fail(err)
                    case panic: Result.Panic  => panic
                    case Result.Success(code) =>
                      val ch = code.toChar
                      if Character.isHighSurrogate(ch) then
                        if i + 12 <= len && text.charAt(i + 6) == '\\' && text.charAt(i + 7) == 'u'
                        then
                          parseHex4(i + 8) match
                            case Result.Failure(err) => Result.fail(err)
                            case panic: Result.Panic => panic
                            case Result.Success(low) if Character.isLowSurrogate(low.toChar) =>
                              sb.append(ch).append(low.toChar)
                              loop(i + 12)
                            case Result.Success(_) =>
                              Result.fail("unpaired high surrogate in JSON string")
                        else Result.fail("unpaired high surrogate in JSON string")
                      else if Character.isLowSurrogate(ch) then
                        Result.fail("unpaired low surrogate in JSON string")
                      else
                        sb.append(ch)
                        loop(i + 6)
                case bad => Result.fail(s"invalid escape character '\\$bad'")
          else if Character.isHighSurrogate(c) then
            if i + 1 < len && Character.isLowSurrogate(text.charAt(i + 1)) then
              sb.append(c).append(text.charAt(i + 1))
              loop(i + 2)
            else Result.fail("unpaired high surrogate in JSON string")
          else if Character.isLowSurrogate(c) then
            Result.fail("unpaired low surrogate in JSON string")
          else
            sb.append(c)
            loop(i + 1)
      loop(start + 1)

    def scanNumber(start: Int): Result[String, Int] =
      val i0 = if start < len && text.charAt(start) == '-' then start + 1 else start
      if i0 >= len then Result.fail("expected digit after '-'")
      else
        val first = text.charAt(i0)
        if first < '0' || first > '9' then Result.fail("invalid JSON number")
        else
          @tailrec
          def scanDigits(i: Int): Int =
            if i < len && text.charAt(i) >= '0' && text.charAt(i) <= '9' then scanDigits(i + 1)
            else i

          val intEnd =
            if first == '0' then
              if i0 + 1 < len && text.charAt(i0 + 1) >= '0' && text.charAt(i0 + 1) <= '9' then -1
              else i0 + 1
            else scanDigits(i0 + 1)
          if intEnd < 0 then Result.fail("leading zeros are not allowed in JSON numbers")
          else
            val fracEndResult: Result[String, Int] =
              if intEnd < len && text.charAt(intEnd) == '.' then
                val afterDot = scanDigits(intEnd + 1)
                if afterDot == intEnd + 1 then Result.fail("expected digit after '.'")
                else Result.succeed(afterDot)
              else Result.succeed(intEnd)
            fracEndResult.flatMap { fracEnd =>
              if fracEnd < len && (text.charAt(fracEnd) == 'e' || text.charAt(fracEnd) == 'E') then
                val signIdx =
                  if fracEnd + 1 < len &&
                    (text.charAt(fracEnd + 1) == '+' || text.charAt(fracEnd + 1) == '-')
                  then fracEnd + 2
                  else fracEnd + 1
                val expEnd = scanDigits(signIdx)
                if expEnd == signIdx then Result.fail("expected digit in JSON exponent")
                else
                  val expDigits = text.substring(signIdx, expEnd).dropWhile(_ == '0')
                  if expDigits.length > 4 then
                    Result.fail(
                      s"JSON number exponent exceeds maximum magnitude $maxJsonExponentAbs"
                    )
                  else if expDigits.nonEmpty && expDigits.toInt > maxJsonExponentAbs then
                    Result.fail(
                      s"JSON number exponent exceeds maximum magnitude $maxJsonExponentAbs"
                    )
                  else Result.succeed(expEnd)
              else Result.succeed(fracEnd)
            }

    enum Container:
      case Arr(count: Int)
      case Obj(count: Int, keys: Set[String])

    enum State:
      case ExpectValue
      case AfterValue

    @tailrec
    def loop(i: Int, state: State, stack: List[Container]): Result[String, Unit] =
      val pos = skipWs(i)
      state match
        case State.ExpectValue =>
          if pos >= len then Result.fail("unexpected end of JSON input")
          else
            text.charAt(pos) match
              case '{' =>
                val nextDepth = stack.length + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(s"JSON depth exceeds maximum $maxJsonDepth")
                else
                  val afterBrace = skipWs(pos + 1)
                  if afterBrace < len && text.charAt(afterBrace) == '}' then
                    loop(afterBrace + 1, State.AfterValue, stack)
                  else if afterBrace < len && text.charAt(afterBrace) == '"' then
                    scanString(afterBrace) match
                      case Result.Failure(err)             => Result.fail(err)
                      case panic: Result.Panic             => panic
                      case Result.Success((key, afterKey)) =>
                        val colon = skipWs(afterKey)
                        if colon >= len || text.charAt(colon) != ':' then
                          Result.fail("expected ':' after JSON object key")
                        else loop(colon + 1, State.ExpectValue, Container.Obj(1, Set(key)) :: stack)
                  else Result.fail("expected string key or '}' in JSON object")
              case '[' =>
                val nextDepth = stack.length + 1
                if nextDepth > maxJsonDepth then
                  Result.fail(s"JSON depth exceeds maximum $maxJsonDepth")
                else
                  val afterBracket = skipWs(pos + 1)
                  if afterBracket < len && text.charAt(afterBracket) == ']' then
                    loop(afterBracket + 1, State.AfterValue, stack)
                  else loop(afterBracket, State.ExpectValue, Container.Arr(1) :: stack)
              case '"' =>
                scanString(pos) match
                  case Result.Failure(err)       => Result.fail(err)
                  case panic: Result.Panic       => panic
                  case Result.Success((_, next)) => loop(next, State.AfterValue, stack)
              case 't' =>
                if text.startsWith("true", pos) then loop(pos + 4, State.AfterValue, stack)
                else Result.fail("invalid JSON token starting with 't'")
              case 'f' =>
                if text.startsWith("false", pos) then loop(pos + 5, State.AfterValue, stack)
                else Result.fail("invalid JSON token starting with 'f'")
              case 'n' =>
                if text.startsWith("null", pos) then loop(pos + 4, State.AfterValue, stack)
                else Result.fail("invalid JSON token starting with 'n'")
              case c if c == '-' || (c >= '0' && c <= '9') =>
                scanNumber(pos) match
                  case Result.Failure(err)  => Result.fail(err)
                  case panic: Result.Panic  => panic
                  case Result.Success(next) => loop(next, State.AfterValue, stack)
              case bad => Result.fail(s"unexpected character '$bad' in JSON")
        case State.AfterValue =>
          stack match
            case Nil =>
              if pos == len then Result.unit
              else Result.fail("trailing characters after JSON value")
            case Container.Arr(count) :: rest =>
              if pos >= len then Result.fail("unterminated JSON array")
              else
                text.charAt(pos) match
                  case ']' => loop(pos + 1, State.AfterValue, rest)
                  case ',' =>
                    if count + 1 > maxJsonCollectionEntries then
                      Result.fail(s"JSON array exceeds maximum $maxJsonCollectionEntries elements")
                    else loop(pos + 1, State.ExpectValue, Container.Arr(count + 1) :: rest)
                  case bad => Result.fail(s"expected ',' or ']' in JSON array, got '$bad'")
            case Container.Obj(count, keys) :: rest =>
              if pos >= len then Result.fail("unterminated JSON object")
              else
                text.charAt(pos) match
                  case '}' => loop(pos + 1, State.AfterValue, rest)
                  case ',' =>
                    if count + 1 > maxJsonCollectionEntries then
                      Result.fail(s"JSON object exceeds maximum $maxJsonCollectionEntries entries")
                    else
                      val keyPos = skipWs(pos + 1)
                      if keyPos >= len || text.charAt(keyPos) != '"' then
                        Result.fail("expected string key after ',' in JSON object")
                      else
                        scanString(keyPos) match
                          case Result.Failure(err)             => Result.fail(err)
                          case panic: Result.Panic             => panic
                          case Result.Success((key, afterKey)) =>
                            if keys.contains(key) then
                              Result.fail(s"duplicate JSON object key '$key'")
                            else
                              val colon = skipWs(afterKey)
                              if colon >= len || text.charAt(colon) != ':' then
                                Result.fail("expected ':' after JSON object key")
                              else
                                loop(
                                  colon + 1,
                                  State.ExpectValue,
                                  Container.Obj(count + 1, keys + key) :: rest
                                )
                  case bad => Result.fail(s"expected ',' or '}' in JSON object, got '$bad'")

    loop(0, State.ExpectValue, Nil)
  end validateStrictJsonText

  /** Decodes a strict RFC 8259 JSON string into a canonicalized `Structure.Value` (sorted keys). */
  private[postgres] def decodeCanonicalJson(text: String): Result[String, Structure.Value] =
    validateStrictJsonText(text).flatMap { _ =>
      Json.decode[Structure.Value](text) match
        case Result.Success(v)   => Result.succeed(canonicalizeJsonValue(v))
        case Result.Failure(err) => Result.fail(s"JSON decode failed: $err")
        case Result.Panic(err)   =>
          Result.fail(s"JSON decode failed: ${Option(err.getMessage).getOrElse(err.toString)}")
    }

  /** Decodes strict RFC 3629 UTF-8 bytes without `try`/`catch` (rejecting overlong sequences,
    * surrogates, truncated sequences, and code points above `U+10FFFF`).
    */
  private[postgres] def decodeStrictUtf8(bytes: Chunk[Byte]): Result[String, String] =
    val len = bytes.length
    @tailrec
    def validate(index: Int): Result[String, Unit] =
      if index >= len then Result.unit
      else
        val b0 = bytes(index) & 0xff
        if b0 <= 0x7f then validate(index + 1)
        else if b0 >= 0xc2 && b0 <= 0xdf then
          if index + 1 >= len then Result.fail(s"truncated 2-byte UTF-8 sequence at byte $index")
          else
            val b1 = bytes(index + 1) & 0xff
            if (b1 & 0xc0) != 0x80 then
              Result.fail(s"invalid continuation byte at byte ${index + 1}")
            else validate(index + 2)
        else if b0 >= 0xe0 && b0 <= 0xef then
          if index + 2 >= len then Result.fail(s"truncated 3-byte UTF-8 sequence at byte $index")
          else
            val b1 = bytes(index + 1) & 0xff
            val b2 = bytes(index + 2) & 0xff
            val validB1 =
              if b0 == 0xe0 then b1 >= 0xa0 && b1 <= 0xbf
              else if b0 == 0xed then b1 >= 0x80 && b1 <= 0x9f
              else (b1 & 0xc0) == 0x80
            if !validB1 || (b2 & 0xc0) != 0x80 then
              Result.fail(s"invalid 3-byte UTF-8 sequence at byte $index")
            else validate(index + 3)
        else if b0 >= 0xf0 && b0 <= 0xf4 then
          if index + 3 >= len then Result.fail(s"truncated 4-byte UTF-8 sequence at byte $index")
          else
            val b1 = bytes(index + 1) & 0xff
            val b2 = bytes(index + 2) & 0xff
            val b3 = bytes(index + 3) & 0xff
            val validB1 =
              if b0 == 0xf0 then b1 >= 0x90 && b1 <= 0xbf
              else if b0 == 0xf4 then b1 >= 0x80 && b1 <= 0x8f
              else (b1 & 0xc0) == 0x80
            if !validB1 || (b2 & 0xc0) != 0x80 || (b3 & 0xc0) != 0x80 then
              Result.fail(s"invalid 4-byte UTF-8 sequence at byte $index")
            else validate(index + 4)
        else Result.fail(s"invalid UTF-8 lead byte 0x${b0.toHexString} at byte $index")

    validate(0).map { _ =>
      if len == 0 then ""
      else new String(bytes.toArray, StandardCharsets.UTF_8)
    }

  /** Encodes a validated `Structure.Value` into strict RFC 8259 canonical JSON text, escaping all
    * control characters (`0x00..0x1F`), `"`, and `\` in BOTH object keys and string values
    * (avoiding unescaped control characters in object keys).
    */
  def encodeCanonicalJson(root: Structure.Value): String =
    // Local StringBuilder for O(n) RFC 8259 encoding; never escapes this method.
    val sb = new java.lang.StringBuilder()

    def appendEscapedString(s: String): Unit =
      sb.append('"')
      val len = s.length
      @tailrec
      def loopChars(idx: Int): Unit =
        if idx < len then
          val c = s.charAt(idx)
          c match
            case '"'             => sb.append("\\\"")
            case '\\'            => sb.append("\\\\")
            case '\b'            => sb.append("\\b")
            case '\f'            => sb.append("\\f")
            case '\n'            => sb.append("\\n")
            case '\r'            => sb.append("\\r")
            case '\t'            => sb.append("\\t")
            case ch if ch < 0x20 =>
              val hex = ch.toInt.toHexString
              sb.append("\\u")
              if hex.length == 1 then sb.append("000")
              else if hex.length == 2 then sb.append("00")
              else if hex.length == 3 then sb.append("0")
              sb.append(hex)
            case ch => sb.append(ch)
          loopChars(idx + 1)
      loopChars(0)
      sb.append('"')
      ()

    enum Emit:
      case Val(v: Structure.Value)
      case Raw(s: String)
      case Key(k: String)

    @tailrec
    def loop(stack: List[Emit]): String =
      stack match
        case Nil                 => sb.toString
        case Emit.Raw(s) :: rest =>
          sb.append(s)
          loop(rest)
        case Emit.Key(k) :: rest =>
          appendEscapedString(k)
          sb.append(':')
          loop(rest)
        case Emit.Val(node) :: rest =>
          node match
            case Structure.Value.Null       => sb.append("null"); loop(rest)
            case Structure.Value.Bool(b)    => sb.append(if b then "true" else "false"); loop(rest)
            case Structure.Value.Integer(n) => sb.append(n); loop(rest)
            case Structure.Value.Decimal(d) =>
              val normalized = if d == 0.0 then 0.0 else d
              sb.append(Json.encode(Structure.Value.Decimal(normalized)))
              loop(rest)
            case Structure.Value.BigNum(bd)      => sb.append(bd.toString); loop(rest)
            case Structure.Value.Str(s)          => appendEscapedString(s); loop(rest)
            case Structure.Value.Sequence(items) =>
              if items.isEmpty then
                sb.append("[]")
                loop(rest)
              else
                sb.append('[')
                @tailrec
                def buildArr(idx: Int, acc: List[Emit]): List[Emit] =
                  if idx < 0 then acc
                  else
                    val withItem = Emit.Val(items(idx)) :: acc
                    val nextAcc = if idx > 0 then Emit.Raw(",") :: withItem else withItem
                    buildArr(idx - 1, nextAcc)
                loop(buildArr(items.length - 1, Emit.Raw("]") :: rest))
            case Structure.Value.Record(fields) =>
              if fields.isEmpty then
                sb.append("{}")
                loop(rest)
              else
                sb.append('{')
                val sorted = Chunk.from(fields.toList.sortBy(_._1))
                @tailrec
                def buildObj(idx: Int, acc: List[Emit]): List[Emit] =
                  if idx < 0 then acc
                  else
                    val (k, v) = sorted(idx)
                    val withEntry = Emit.Key(k) :: Emit.Val(v) :: acc
                    val nextAcc = if idx > 0 then Emit.Raw(",") :: withEntry else withEntry
                    buildObj(idx - 1, nextAcc)
                loop(buildObj(sorted.length - 1, Emit.Raw("}") :: rest))
            case nonJson @ (Structure.Value.Bytes(_) | Structure.Value.MapEntries(_) |
                Structure.Value.VariantCase(_, _) | Structure.Value.Instant(_) |
                Structure.Value.Duration(_)) =>
              sb.append(Json.encode(nonJson))
              loop(rest)

    loop(List(Emit.Val(root)))
  end encodeCanonicalJson

  /** Validates, canonicalizes, and encodes a domain `Payload` into a `PgEncodedPayload` DTO. */
  def encodePayload(payload: Payload): Result[EventStoreError, PgEncodedPayload] =
    payload match
      case Payload.Json(value) =>
        for
          _ <- validatePersistableJson(value)
          canonicalPre = canonicalizeJsonValue(value)
          jsonText = encodeCanonicalJson(canonicalPre)
          canonicalPost <- decodeCanonicalJson(jsonText).mapFailure(msg =>
            encodeError(s"canonical JSON round-trip failed: $msg")
          )
        yield
          val finalText = encodeCanonicalJson(canonicalPost)
          if jsonContainsNul(canonicalPost) then
            PgEncodedPayload(
              kind = PgPayloadKind.JsonRaw,
              dataJson = Maybe.empty,
              dataBinary = Maybe.Present(Chunk.from(finalText.getBytes(StandardCharsets.UTF_8))),
              contentType = Maybe.empty,
              canonicalPayload = Payload.Json(canonicalPost)
            )
          else
            PgEncodedPayload(
              kind = PgPayloadKind.Jsonb,
              dataJson = Maybe.Present(finalText),
              dataBinary = Maybe.empty,
              contentType = Maybe.empty,
              canonicalPayload = Payload.Json(canonicalPost)
            )
      case Payload.Binary(bytes, contentType) =>
        validatePgText("content_type", contentType.value).map { ct =>
          PgEncodedPayload(
            kind = PgPayloadKind.Binary,
            dataJson = Maybe.empty,
            dataBinary = Maybe.Present(bytes),
            contentType = Maybe.Present(ct),
            canonicalPayload = payload
          )
        }

  /** Decodes persisted PostgreSQL payload columns back into a validated canonical `Payload`. */
  def decodePgPayload(
      payloadKind: String,
      dataJson: Maybe[String],
      dataBinary: Maybe[Chunk[Byte]],
      contentType: Maybe[String]
  ): Result[EventStoreError, Payload] =
    PgPayloadKind.parse(payloadKind).flatMap {
      case PgPayloadKind.Jsonb =>
        (dataJson, dataBinary, contentType) match
          case (Maybe.Present(text), Maybe.Absent, Maybe.Absent) =>
            decodeCanonicalJson(text)
              .mapFailure(err =>
                EventStoreError.StorageError(s"corrupt JSONB payload in row: $err")
              )
              .map(Payload.Json.apply)
          case _ =>
            Result.fail(EventStoreError.StorageError("inconsistent payload columns for jsonb row"))
      case PgPayloadKind.JsonRaw =>
        (dataJson, dataBinary, contentType) match
          case (Maybe.Absent, Maybe.Present(bytes), Maybe.Absent) =>
            for
              text <- decodeStrictUtf8(bytes).mapFailure(err =>
                EventStoreError.StorageError(s"corrupt UTF-8 in json_raw payload: $err")
              )
              parsed <- decodeCanonicalJson(text).mapFailure(err =>
                EventStoreError.StorageError(s"corrupt json_raw payload in row: $err")
              )
            yield Payload.Json(parsed)
          case _ =>
            Result.fail(
              EventStoreError.StorageError("inconsistent payload columns for json_raw row")
            )
      case PgPayloadKind.Binary =>
        (dataJson, dataBinary, contentType) match
          case (Maybe.Absent, Maybe.Present(bytes), Maybe.Present(ctText)) =>
            ContentType
              .parse(ctText)
              .mapFailure(err => EventStoreError.StorageError(s"corrupt content_type in row: $err"))
              .map(ct => Payload.Binary(bytes, ct))
          case _ =>
            Result.fail(EventStoreError.StorageError("inconsistent payload columns for binary row"))
    }

  /** Validates and encodes `EventMetadata` into a `PgEncodedMetadata` DTO. */
  def encodeMetadata(metadata: EventMetadata): Result[EventStoreError, PgEncodedMetadata] =
    val entries = metadata.entries
    val corrOpt = metadata.correlationId.map(_.value)
    val causOpt = metadata.causationId.map(_.value)
    if entries.length > maxJsonCollectionEntries then
      Result.fail(
        encodeError(
          s"metadata custom entry count ${entries.length} exceeds maximum $maxJsonCollectionEntries"
        )
      )
    else
      for
        corr <- validateOptionalPgText("correlation_id", corrOpt)
        caus <- validateOptionalPgText("causation_id", causOpt)
        encodedCustom <- encodeCustomEntries(entries)
      yield PgEncodedMetadata(
        correlationId = corr,
        causationId = caus,
        metadataJson = encodedCustom._1,
        metadataRaw = encodedCustom._2
      )

  private def encodeCustomEntries(
      entries: Chunk[(String, String)]
  ): Result[EventStoreError, (String, Maybe[Chunk[Byte]])] =
    @tailrec
    def loop(
        idx: Int,
        hasNul: Boolean,
        acc: List[(String, Structure.Value)]
    ): Result[EventStoreError, (Boolean, Chunk[(String, Structure.Value)])] =
      if idx >= entries.length then Result.succeed((hasNul, Chunk.from(acc.reverse.sortBy(_._1))))
      else
        val (k, v) = entries(idx)
        if hasLoneSurrogate(k) then
          Result.fail(encodeError("metadata custom key contains a lone UTF-16 surrogate"))
        else if hasLoneSurrogate(v) then
          Result.fail(
            encodeError(s"metadata custom value for '$k' contains a lone UTF-16 surrogate")
          )
        else
          val entryHasNul = hasNul || stringContainsNul(k) || stringContainsNul(v)
          loop(idx + 1, entryHasNul, (k -> Structure.Value.Str(v)) :: acc)

    loop(0, hasNul = false, Nil).map { (hasNul, sorted) =>
      val jsonText = encodeCanonicalJson(Structure.Value.Record(sorted))
      if hasNul then ("{}", Maybe.Present(Chunk.from(jsonText.getBytes(StandardCharsets.UTF_8))))
      else (jsonText, Maybe.empty)
    }

  /** Decodes persisted PostgreSQL metadata columns back into a validated `EventMetadata`. */
  def decodePgMetadata(
      correlationId: Maybe[String],
      causationId: Maybe[String],
      metadataJson: String,
      metadataRaw: Maybe[Chunk[Byte]]
  ): Result[EventStoreError, EventMetadata] =
    for
      corr <- correlationId match
        case Maybe.Absent       => Result.succeed(Maybe.empty)
        case Maybe.Present(raw) =>
          CorrelationId
            .parse(raw)
            .mapFailure(err => EventStoreError.StorageError(s"corrupt correlation_id in row: $err"))
            .map(Maybe.Present(_))
      caus <- causationId match
        case Maybe.Absent       => Result.succeed(Maybe.empty)
        case Maybe.Present(raw) =>
          CausationId
            .parse(raw)
            .mapFailure(err => EventStoreError.StorageError(s"corrupt causation_id in row: $err"))
            .map(Maybe.Present(_))
      rawText <- metadataRaw match
        case Maybe.Present(bytes) =>
          decodeStrictUtf8(bytes).mapFailure(err =>
            EventStoreError.StorageError(s"corrupt UTF-8 in metadata_raw: $err")
          )
        case Maybe.Absent => Result.succeed(metadataJson)
      parsed <- decodeCanonicalJson(rawText).mapFailure(err =>
        EventStoreError.StorageError(s"corrupt metadata JSON in row: $err")
      )
      customMap <- parsed match
        case Structure.Value.Record(fields) =>
          extractStringMap(fields, 0, Map.empty)
        case _ =>
          Result.fail(
            EventStoreError.StorageError("corrupt metadata JSON in row: expected JSON object")
          )
    yield EventMetadata(correlationId = corr, causationId = caus, custom = customMap)

  @tailrec
  private def extractStringMap(
      fields: Chunk[(String, Structure.Value)],
      idx: Int,
      acc: Map[String, String]
  ): Result[EventStoreError, Map[String, String]] =
    if idx >= fields.length then Result.succeed(acc)
    else
      fields(idx) match
        case (k, Structure.Value.Str(v)) => extractStringMap(fields, idx + 1, acc.updated(k, v))
        case (k, _)                      =>
          Result.fail(
            EventStoreError.StorageError(s"corrupt metadata value for key '$k': expected string")
          )

  /** Checked SQL expression converting a `TIMESTAMPTZ` column into finite epoch milliseconds,
    * returning `NULL` for `±infinity` so non-finite values fail deterministically as
    * `EventStoreError.StorageError`.
    */
  def finiteEpochMillisSql(columnExpr: String): String =
    s"CASE WHEN isfinite($columnExpr) THEN CAST(ROUND(EXTRACT(EPOCH FROM $columnExpr) * 1000) AS BIGINT) ELSE NULL END"

  /** Reads an optional column from `SqlRow`, mapping `SqlException` into `StorageError`. */
  private[postgres] def decodeCell[A](
      index: Int,
      decodeFn: => A < (Sync & kyo.Abort[SqlException])
  ): Result[EventStoreError, A] < Sync =
    kyo.Abort.run[SqlException](decodeFn).map {
      case Result.Success(v)      => Result.succeed(v)
      case Result.Failure(sqlErr) => Result.fail(PgPool.mapSqlException(sqlErr))
      case Result.Panic(err)      =>
        Result.fail(
          EventStoreError.StorageError(
            s"Failed decoding column $index: ${Option(err.getMessage).getOrElse(err.getClass.getName)}"
          )
        )
    }

  private[postgres] def readRequiredString(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, String] < Sync =
    decodeCell(idx, row.decode[String](idx))

  private[postgres] def readOptionalString(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Maybe[String]] < Sync =
    decodeCell(idx, row.decode[Option[String]](idx)).map(_.map(Maybe.fromOption))

  private[postgres] def readRequiredLong(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Long] < Sync =
    decodeCell(idx, row.decode[Long](idx))

  private[postgres] def readOptionalLong(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Maybe[Long]] < Sync =
    decodeCell(idx, row.decode[Option[Long]](idx)).map(_.map(Maybe.fromOption))

  private[postgres] def readRequiredInt(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Int] < Sync =
    decodeCell(idx, row.decode[Int](idx))

  private[postgres] def readRequiredBool(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Boolean] < Sync =
    decodeCell(idx, row.decode[Boolean](idx))

  private[postgres] def readOptionalBytes(
      row: SqlRow,
      idx: Int
  ): Result[EventStoreError, Maybe[Chunk[Byte]]] < Sync =
    decodeCell(idx, row.decode[Option[Span[Byte]]](idx)).map(
      _.map(opt => Maybe.fromOption(opt.map(span => Chunk.from(span.toArray))))
    )

  /** Decodes a 16-column stored event row starting at column `offset`: `(seq_id, event_id,
    * stream_id, stream_type, stream_version, event_type, schema_version, payload_kind, data::text,
    * data_binary, content_type, correlation_id, causation_id, metadata::text, metadata_raw,
    * finite_epoch_ms)`.
    */
  private[postgres] def decodeStoredEventRowAt(
      row: SqlRow,
      offset: Int
  ): Result[EventStoreError, StoredEvent[Payload]] < Sync =
    for
      seqIdRes <- readRequiredLong(row, offset)
      eventIdRes <- readRequiredString(row, offset + 1)
      streamIdRes <- readRequiredString(row, offset + 2)
      streamTypeRes <- readOptionalString(row, offset + 3)
      streamVerRes <- readRequiredLong(row, offset + 4)
      eventTypeRes <- readRequiredString(row, offset + 5)
      schemaVerRes <- readRequiredInt(row, offset + 6)
      payloadKindRes <- readRequiredString(row, offset + 7)
      dataJsonRes <- readOptionalString(row, offset + 8)
      dataBinRes <- readOptionalBytes(row, offset + 9)
      contentTypeRes <- readOptionalString(row, offset + 10)
      corrIdRes <- readOptionalString(row, offset + 11)
      causIdRes <- readOptionalString(row, offset + 12)
      metaJsonRes <- readRequiredString(row, offset + 13)
      metaRawRes <- readOptionalBytes(row, offset + 14)
      recordedAtMsRes <- readOptionalLong(row, offset + 15)
    yield
      for
        seqIdRaw <- seqIdRes
        eventIdRaw <- eventIdRes
        streamIdRaw <- streamIdRes
        streamTypeRaw <- streamTypeRes
        streamVerRaw <- streamVerRes
        eventTypeRaw <- eventTypeRes
        schemaVerRaw <- schemaVerRes
        payloadKindRaw <- payloadKindRes
        dataJsonRaw <- dataJsonRes
        dataBinRaw <- dataBinRes
        contentTypeRaw <- contentTypeRes
        corrIdRaw <- corrIdRes
        causIdRaw <- causIdRes
        metaJsonRaw <- metaJsonRes
        metaRawRaw <- metaRawRes
        recordedAtMsOpt <- recordedAtMsRes
        recordedAtMs <- recordedAtMsOpt match
          case Maybe.Present(ms) => Result.succeed(ms)
          case Maybe.Absent      =>
            Result.fail(
              EventStoreError.StorageError("corrupt non-finite timestamp in PostgreSQL event row")
            )
        globalPos <- GlobalPosition
          .parse(seqIdRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt seq_id in row: $e"))
        eventId <- EventId
          .parse(eventIdRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt event_id in row: $e"))
        streamId <- StreamId
          .parse(streamIdRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_id in row: $e"))
        streamType <- streamTypeRaw match
          case Maybe.Absent      => Result.succeed(Maybe.empty)
          case Maybe.Present(st) =>
            StreamType
              .parse(st)
              .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_type in row: $e"))
              .map(Maybe.Present(_))
        streamVer <- StreamVersion
          .parse(streamVerRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt stream_version in row: $e"))
        eventType <- EventType
          .parse(eventTypeRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt event_type in row: $e"))
        schemaVer <- SchemaVersion
          .parse(schemaVerRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt schema_version in row: $e"))
        recordedAt <- Timestamp
          .parse(recordedAtMs)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt timestamp in row: $e"))
        _ <-
          if recordedAtMs > maxPgTimestampMillis then
            Result.fail(
              EventStoreError.StorageError(s"out-of-range timestamp $recordedAtMs in event row")
            )
          else Result.unit
        payload <- decodePgPayload(payloadKindRaw, dataJsonRaw, dataBinRaw, contentTypeRaw)
        metadata <- decodePgMetadata(corrIdRaw, causIdRaw, metaJsonRaw, metaRawRaw)
      yield StoredEvent(
        eventId = eventId,
        streamId = streamId,
        streamType = streamType,
        streamVersion = streamVer,
        globalPosition = globalPos,
        eventType = eventType,
        schemaVersion = schemaVer,
        data = payload,
        metadata = metadata,
        recordedAt = recordedAt
      )

  /** Decodes an 8-column snapshot row: `(stream_id, stream_version, schema_version, payload_kind,
    * data::text, data_binary, content_type, finite_epoch_ms)`.
    */
  private[postgres] def decodeSnapshotRow(
      row: SqlRow
  ): Result[EventStoreError, Snapshot] < Sync =
    for
      streamIdRes <- readRequiredString(row, 0)
      streamVerRes <- readRequiredLong(row, 1)
      schemaVerRes <- readRequiredInt(row, 2)
      payloadKindRes <- readRequiredString(row, 3)
      dataJsonRes <- readOptionalString(row, 4)
      dataBinRes <- readOptionalBytes(row, 5)
      contentTypeRes <- readOptionalString(row, 6)
      recordedAtMsRes <- readOptionalLong(row, 7)
    yield
      for
        streamIdRaw <- streamIdRes
        streamVerRaw <- streamVerRes
        schemaVerRaw <- schemaVerRes
        payloadKindRaw <- payloadKindRes
        dataJsonRaw <- dataJsonRes
        dataBinRaw <- dataBinRes
        contentTypeRaw <- contentTypeRes
        recordedAtMsOpt <- recordedAtMsRes
        recordedAtMs <- recordedAtMsOpt match
          case Maybe.Present(ms) => Result.succeed(ms)
          case Maybe.Absent      =>
            Result.fail(
              EventStoreError.StorageError("corrupt non-finite recorded_at in PostgreSQL snapshot")
            )
        streamId <- StreamId
          .parse(streamIdRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt snapshot stream_id: $e"))
        streamVer <- StreamVersion
          .parse(streamVerRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt snapshot stream_version: $e"))
        schemaVer <- SchemaVersion
          .parse(schemaVerRaw)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt snapshot schema_version: $e"))
        recordedAt <- Timestamp
          .parse(recordedAtMs)
          .mapFailure(e => EventStoreError.StorageError(s"corrupt snapshot recorded_at: $e"))
        _ <-
          if recordedAtMs > maxPgTimestampMillis then
            Result.fail(
              EventStoreError.StorageError(s"out-of-range snapshot timestamp $recordedAtMs")
            )
          else Result.unit
        payload <- decodePgPayload(payloadKindRaw, dataJsonRaw, dataBinRaw, contentTypeRaw)
      yield Snapshot(
        streamId = streamId,
        streamVersion = streamVer,
        schemaVersion = schemaVer,
        payload = payload,
        recordedAt = recordedAt
      )
end PgCodec
