package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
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
  def encodeTextArray(values: Chunk[String]): Either[EventStoreError, String] =
    encodeOptionalTextArray(values.map(Maybe.Present(_)))

  /** Encodes a `Chunk[Maybe[String]]` into a `NULL`-preserving PostgreSQL `text[]` literal,
    * rejecting `\u0000` in any present element.
    */
  def encodeOptionalTextArray(values: Chunk[Maybe[String]]): Either[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): Either[EventStoreError, String] =
      if idx >= n then
        sb.append('}')
        Right(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("NULL")
            loop(idx + 1)
          case Maybe.Present(v) =>
            if containsNul(v) then
              Left(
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
  def encodeOptionalJsonbArray(values: Chunk[Maybe[String]]): Either[EventStoreError, String] =
    val n = values.length
    // Local StringBuilder for O(n) array literal encoding; never escapes this method.
    val sb = new java.lang.StringBuilder("{")
    @tailrec
    def loop(idx: Int): Either[EventStoreError, String] =
      if idx >= n then
        sb.append('}')
        Right(sb.toString)
      else
        if idx > 0 then sb.append(',')
        values(idx) match
          case Maybe.Absent =>
            sb.append("NULL")
            loop(idx + 1)
          case Maybe.Present(v) =>
            if containsNul(v) then
              Left(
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
end PgArrayLiteral
