package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import moonrockz.eventing.CodecError
import moonrockz.eventing.EventStoreError
import scala.annotation.tailrec

/** Pure PostgreSQL array text literal encoder supporting `NULL` elements, empty arrays, embedded
  * quotes, backslashes, Unicode, JSONB documents, and hex-escaped `BYTEA` values (preventing
  * `\u0000` in `TEXT` parameters).
  *
  * Designed for binding nullable arrays via explicit PostgreSQL casts (`$n::text[]`,
  * `$n::integer[]`, `$n::jsonb[]`, `$n::bytea[]`) when `array_nulls = on` is active on the
  * transaction.
  */
object PgArrayLiteral:
  private val hexDigits: String = "0123456789abcdef"

  private def containsNul(text: String): Boolean = text.indexOf('\u0000') >= 0

  /** Quotes a single non-null array element using PostgreSQL array text syntax (`"..."` with `\`
    * and `"` backslash-escaped).
    */
  private def quoteElement(value: String): String =
    val n = value.length
    // Local StringBuilder for O(n) quoting; never escapes this method.
    val sb = new java.lang.StringBuilder(n + 2)
    sb.append('"')
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then
        sb.append('"')
        sb.toString
      else
        val c = value.charAt(idx)
        if c == '\\' || c == '"' then sb.append('\\')
        sb.append(c)
        loop(idx + 1)
    loop(0)

  /** Encodes raw bytes as a PostgreSQL hex `BYTEA` literal (`\x...`) ready for array element
    * quoting (where the leading backslash is doubled inside `"\\x..."`).
    */
  private def encodeByteaHex(bytes: Chunk[Byte]): String =
    val n = bytes.length
    // Local StringBuilder for O(n) hex encoding; never escapes this method.
    val sb = new java.lang.StringBuilder(2 + n * 2)
    sb.append("\\x")
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then sb.toString
      else
        val b = bytes(idx).toInt & 0xff
        sb.append(hexDigits.charAt((b >>> 4) & 0x0f))
        sb.append(hexDigits.charAt(b & 0x0f))
        loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[String]` into a PostgreSQL `text[]` literal, rejecting `\u0000`. */
  def encodeTextArray(values: Chunk[String]): Result[EventStoreError, String] =
    encodeOptionalTextArray(values.map(Maybe.Present(_)))

  /** Encodes a `Chunk[Maybe[String]]` into a `NULL`-preserving PostgreSQL `text[]` literal,
    * rejecting `\u0000` in any present element.
    */
  def encodeOptionalTextArray(values: Chunk[Maybe[String]]): Result[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): Result[EventStoreError, String] =
      if idx >= n then
        sb.append('}')
        Result.succeed(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("NULL")
            loop(idx + 1)
          case Maybe.Present(v) =>
            if containsNul(v) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL text[] array element cannot contain NUL (\\u0000)"
                  )
                )
              )
            else
              sb.append(quoteElement(v))
              loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Int]` into a PostgreSQL `integer[]` literal. */
  def encodeIntArray(values: Chunk[Int]): String =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then
        sb.append('}')
        sb.toString
      else
        if idx > 0 then sb.append(',')
        sb.append(values(idx))
        loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Maybe[String]]` of JSON documents into a `NULL`-preserving PostgreSQL
    * `jsonb[]` literal, rejecting `\u0000` in any present JSON string.
    */
  def encodeOptionalJsonbArray(values: Chunk[Maybe[String]]): Result[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): Result[EventStoreError, String] =
      if idx >= n then
        sb.append('}')
        Result.succeed(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("NULL")
            loop(idx + 1)
          case Maybe.Present(v) =>
            if containsNul(v) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL jsonb[] array element cannot contain NUL (\\u0000)"
                  )
                )
              )
            else
              sb.append(quoteElement(v))
              loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Maybe[Chunk[Byte]]]` into a `NULL`-preserving PostgreSQL `bytea[]` literal
    * using PostgreSQL hex escaping (`"\\x..."`), safely preserving arbitrary binary bytes including
    * `0x00`.
    */
  def encodeOptionalByteaArray(values: Chunk[Maybe[Chunk[Byte]]]): String =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then
        sb.append('}')
        sb.toString
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("NULL")
            loop(idx + 1)
          case Maybe.Present(bytes) =>
            sb.append(quoteElement(encodeByteaHex(bytes)))
            loop(idx + 1)
    loop(0)

  /** Encodes raw bytes as a bare lowercase hexadecimal string (`"00ff"`) for `decode(v, 'hex')`. */
  private def encodeRawHex(bytes: Chunk[Byte]): String =
    val n = bytes.length
    // Local StringBuilder for O(n) hex encoding; never escapes this method.
    val sb = new java.lang.StringBuilder(n * 2)
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then sb.toString
      else
        val b = bytes(idx).toInt & 0xff
        sb.append(hexDigits.charAt((b >>> 4) & 0x0f))
        sb.append(hexDigits.charAt(b & 0x0f))
        loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Maybe[String]]` as a JSON array (`[null,"a"]`) for `array_nulls`-independent
    * PostgreSQL `ARRAY(SELECT jsonb_array_elements_text($n::jsonb))` unpacking.
    */
  private[postgres] def encodeOptionalTextJsonArray(
      values: Chunk[Maybe[String]]
  ): Result[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) JSON array encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("[")
    @tailrec
    def loop(idx: Int): Result[EventStoreError, String] =
      if idx >= n then
        sb.append(']')
        Result.succeed(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("null")
            loop(idx + 1)
          case Maybe.Present(v) =>
            if containsNul(v) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL text[] array element cannot contain NUL (\\u0000)"
                  )
                )
              )
            else
              sb.append(PgCodec.encodeCanonicalJson(kyo.Structure.Value.Str(v)))
              loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Maybe[Chunk[Byte]]]` as a JSON array of lowercase hex strings/nulls for
    * `array_nulls`-independent
    * `ARRAY(SELECT decode(v, 'hex') FROM jsonb_array_elements_text($n::jsonb) AS t(v))`.
    */
  private[postgres] def encodeOptionalHexByteaJsonArray(
      values: Chunk[Maybe[Chunk[Byte]]]
  ): String =
    val n = values.length
    // Local StringBuilder for O(n) JSON hex array encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("[")
    @tailrec
    def loop(idx: Int): String =
      if idx >= n then
        sb.append(']')
        sb.toString
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("null")
            loop(idx + 1)
          case Maybe.Present(bytes) =>
            sb.append('"').append(encodeRawHex(bytes)).append('"')
            loop(idx + 1)
    loop(0)

  /** Encodes a `Chunk[Maybe[String]]` of JSON documents as a wrapped JSON array (`[null,[<doc>]]`)
    * so SQL `NULL` (`null`) stays distinct from JSON `null` (`[null]`) under
    * `ARRAY(SELECT CASE WHEN jsonb_typeof(e) = 'null' THEN NULL::jsonb ELSE e->0 END FROM jsonb_array_elements($n::jsonb) AS t(e))`
    * independently of PostgreSQL's `array_nulls` setting.
    */
  private[postgres] def encodeWrappedOptionalJsonbJsonArray(
      values: Chunk[Maybe[String]]
  ): Result[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) wrapped JSON array encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("[")
    @tailrec
    def loop(idx: Int): Result[EventStoreError, String] =
      if idx >= n then
        sb.append(']')
        Result.succeed(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("null")
            loop(idx + 1)
          case Maybe.Present(doc) =>
            if containsNul(doc) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL jsonb[] array element cannot contain NUL (\\u0000)"
                  )
                )
              )
            else
              sb.append('[').append(doc).append(']')
              loop(idx + 1)
    loop(0)
end PgArrayLiteral
