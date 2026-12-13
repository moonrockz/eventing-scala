package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.Sql
import kyo.SqlSchema
import moonrockz.eventing.CodecError
import moonrockz.eventing.EventStoreError
import scala.annotation.tailrec

/** Pure PostgreSQL lexical scanner shared by `escapeJsonbOperators` (and later `PgSqlGuard`).
  *
  * Implements PostgreSQL lexical rules for single-quoted strings (`'...'`), escape strings
  * (`E'...'` / `e'...'`), double-quoted identifiers (`"..."`), full unquoted identifiers (including
  * `$` inside identifiers such as `foo$tag$`), dollar-quoted literals (`$$...$$` and case-sensitive
  * Unicode `$tag$...$tag$`), CR/LF-terminated `--` line comments, and nested `/* /* */ */` block
  * comments.
  */
private[postgres] object PgSqlLexer:
  def isIdentStart(c: Char): Boolean =
    (c >= 'A' && c <= 'Z') ||
      (c >= 'a' && c <= 'z') ||
      c == '_' ||
      c.toInt >= 0x80

  def isIdentContinue(c: Char): Boolean =
    isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'

  def isDollarTagStart(c: Char): Boolean =
    (c >= 'A' && c <= 'Z') ||
      (c >= 'a' && c <= 'z') ||
      c == '_' ||
      c.toInt >= 0x80

  def isDollarTagContinue(c: Char): Boolean =
    isDollarTagStart(c) || (c >= '0' && c <= '9')

  /** Returns the index of the closing `$` of a PostgreSQL dollar-quote opening tag starting at
    * `start`, or `-1` if `sql` at `start` does not begin a valid dollar-quote tag (for example
    * `$1`).
    */
  def dollarQuoteTagEnd(sql: String, start: Int): Int =
    val n = sql.length
    if start + 1 >= n then -1
    else
      val next = sql.charAt(start + 1)
      if next == '$' then start + 1
      else if !isDollarTagStart(next) then -1
      else
        @tailrec
        def scan(idx: Int): Int =
          if idx >= n then -1
          else
            val ch = sql.charAt(idx)
            if ch == '$' then idx
            else if isDollarTagContinue(ch) then scan(idx + 1)
            else -1
        scan(start + 2)

  /** Advances past a standard SQL single-quoted literal starting at `start` (pointing at `'`). */
  def scanSingleQuoted(sql: String, start: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int): Int =
      if idx >= n then n
      else if sql.charAt(idx) == '\'' then
        if idx + 1 < n && sql.charAt(idx + 1) == '\'' then scan(idx + 2)
        else idx + 1
      else scan(idx + 1)
    scan(start + 1)

  /** Advances past a PostgreSQL escape string literal `E'...'` / `e'...'` starting at `quoteStart`
    * (pointing at `'`).
    */
  def scanEscapeQuoted(sql: String, quoteStart: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int): Int =
      if idx >= n then n
      else
        val ch = sql.charAt(idx)
        if ch == '\\' && idx + 1 < n then scan(idx + 2)
        else if ch == '\'' then
          if idx + 1 < n && sql.charAt(idx + 1) == '\'' then scan(idx + 2)
          else idx + 1
        else scan(idx + 1)
    scan(quoteStart + 1)

  /** Advances past a double-quoted identifier `"..."` starting at `start` (pointing at `"`). */
  def scanDoubleQuoted(sql: String, start: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int): Int =
      if idx >= n then n
      else if sql.charAt(idx) == '"' then
        if idx + 1 < n && sql.charAt(idx + 1) == '"' then scan(idx + 2)
        else idx + 1
      else scan(idx + 1)
    scan(start + 1)

  /** Advances past a dollar-quoted literal starting at `start` with opening tag closing at
    * `tagEnd`.
    */
  def scanDollarQuoted(sql: String, start: Int, tagEnd: Int): Int =
    val tag = sql.substring(start, tagEnd + 1)
    val closeIdx = sql.indexOf(tag, tagEnd + 1)
    if closeIdx < 0 then sql.length
    else closeIdx + tag.length

  /** Advances past a `--` line comment starting at `start`, ending at CR (`\r`), LF (`\n`), or EOF.
    */
  def scanLineComment(sql: String, start: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int): Int =
      if idx >= n then n
      else
        val ch = sql.charAt(idx)
        if ch == '\n' || ch == '\r' then idx
        else scan(idx + 1)
    scan(start + 2)

  /** Advances past a nested PostgreSQL block comment `/* ... */` starting at `start`. */
  def scanBlockComment(sql: String, start: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int, depth: Int): Int =
      if idx >= n || depth == 0 then idx
      else if idx + 1 < n && sql.charAt(idx) == '/' && sql.charAt(idx + 1) == '*' then
        scan(idx + 2, depth + 1)
      else if idx + 1 < n && sql.charAt(idx) == '*' && sql.charAt(idx + 1) == '/' then
        scan(idx + 2, depth - 1)
      else scan(idx + 1, depth)
    scan(start + 2, 1)

  /** Advances past an unquoted identifier starting at `start`. */
  def scanIdentifier(sql: String, start: Int): Int =
    val n = sql.length
    @tailrec
    def scan(idx: Int): Int =
      if idx >= n then n
      else if isIdentContinue(sql.charAt(idx)) then scan(idx + 1)
      else idx
    scan(start + 1)
end PgSqlLexer

/** Pure JSONB operator escaping matching `moonrockz/eventing` `v0.5.0` plus PostgreSQL lexical
  * fixes (CR/LF `--` comments, Unicode case-sensitive dollar tags, and identifiers containing `$`).
  */
object PgJsonbEscape:
  /** Escapes unquoted PostgreSQL JSONB existence operators (`?`, `?|`, `?&`) to doubled forms
    * (`??`, `??|`, `??&`) while preserving positional parameters (`$1`, `$2`), quoted literals,
    * identifiers, dollar-quoted blocks, and comments verbatim.
    */
  def escapeJsonbOperators(sql: String): String =
    val n = sql.length
    // Local StringBuilder for O(n) single-pass escaping; never escapes this method.
    val sb = new java.lang.StringBuilder(n)

    @tailrec
    def loop(i: Int, copyFrom: Int): String =
      if i >= n then
        if copyFrom < n then sb.append(sql, copyFrom, n)
        sb.toString
      else
        val c = sql.charAt(i)
        if (c == 'E' || c == 'e') && i + 1 < n && sql.charAt(i + 1) == '\'' then
          loop(PgSqlLexer.scanEscapeQuoted(sql, i + 1), copyFrom)
        else if PgSqlLexer.isIdentStart(c) then
          // Scan full unquoted identifier so `foo$tag$` is never misread as a dollar quote
          // and `xE'...'` is never misread as an escape string.
          loop(PgSqlLexer.scanIdentifier(sql, i), copyFrom)
        else if c == '\'' then loop(PgSqlLexer.scanSingleQuoted(sql, i), copyFrom)
        else if c == '"' then loop(PgSqlLexer.scanDoubleQuoted(sql, i), copyFrom)
        else if c == '$' then
          val tagEnd = PgSqlLexer.dollarQuoteTagEnd(sql, i)
          if tagEnd < 0 then loop(i + 1, copyFrom)
          else loop(PgSqlLexer.scanDollarQuoted(sql, i, tagEnd), copyFrom)
        else if c == '-' && i + 1 < n && sql.charAt(i + 1) == '-' then
          loop(PgSqlLexer.scanLineComment(sql, i), copyFrom)
        else if c == '/' && i + 1 < n && sql.charAt(i + 1) == '*' then
          loop(PgSqlLexer.scanBlockComment(sql, i), copyFrom)
        else if c == '?' then
          if i > copyFrom then sb.append(sql, copyFrom, i)
          if i + 1 < n && sql.charAt(i + 1) == '|' then
            sb.append("??|")
            loop(i + 2, i + 2)
          else if i + 1 < n && sql.charAt(i + 1) == '&' then
            sb.append("??&")
            loop(i + 2, i + 2)
          else
            sb.append("??")
            loop(i + 1, i + 1)
        else loop(i + 1, copyFrom)

    loop(0, 0)
  end escapeJsonbOperators
end PgJsonbEscape

/** Unescaped PostgreSQL SQL text using `$1`, `$2`, ... positional placeholders and native JSONB
  * existence operators (`?`, `?|`, `?&`).
  */
final case class RawSql(text: String) derives CanEqual:
  /** Returns the original unescaped SQL text. */
  def asString: String = text

  /** Crosses the type boundary into `PgSql` exactly once without risk of double-escaping. */
  def prepare: PgSql = PgSql.fromRaw(this)

  override def toString: String = text
end RawSql

/** Prepared PostgreSQL SQL statement carrying both the contract-escaped `asString` form (`??`,
  * `??|`, `??&`) and the native PostgreSQL SQL executed directly over `kyo-sql-postgres`.
  */
final class PgSql private (
    val asString: String,
    private[postgres] val nativeSql: String
) derives CanEqual:
  override def equals(other: Any): Boolean =
    other match
      case that: PgSql => this.asString == that.asString && this.nativeSql == that.nativeSql
      case _           => false

  override def hashCode(): Int =
    31 * asString.hashCode + nativeSql.hashCode

  override def toString: String = asString
end PgSql

object PgSql:
  /** Prepares a `RawSql` value into a `PgSql` value. */
  def fromRaw(raw: RawSql): PgSql =
    new PgSql(
      asString = PgJsonbEscape.escapeJsonbOperators(raw.text),
      nativeSql = raw.text
    )

  /** Prepares raw SQL text directly into a `PgSql` value. */
  def prepare(sql: String): PgSql = fromRaw(RawSql(sql))
end PgSql

/** Immutable SQL parameter value supported by `PgPool`, `PgQuery`, and `PgTx`. */
enum PgParam derives CanEqual:
  case Null
  case Bool(value: Boolean)
  case Int32(value: Int)
  case Int64(value: Long)
  case Float64(value: Double)
  case Text(value: String)
  case Bytes(value: Chunk[Byte])
  case Json(value: String)
end PgParam

object PgParam:
  private val nullableTextSchema: SqlSchema.Column[Option[String]] =
    SqlSchema.option[String](using SqlSchema.string)

  private val jsonStringSchema: SqlSchema.Column[String] =
    Sql.jsonColumn[String](identity)(identity)

  /** Constructs a `PgParam.Text` or `PgParam.Null` from a `Maybe[String]`. */
  def fromMaybeText(value: Maybe[String]): PgParam =
    value.fold(PgParam.Null)(PgParam.Text.apply)

  /** Constructs a `PgParam.Int64` or `PgParam.Null` from a `Maybe[Long]`. */
  def fromMaybeLong(value: Maybe[Long]): PgParam =
    value.fold(PgParam.Null)(PgParam.Int64.apply)

  /** Constructs a `PgParam.Bytes` or `PgParam.Null` from a `Maybe[Chunk[Byte]]`. */
  def fromMaybeBytes(value: Maybe[Chunk[Byte]]): PgParam =
    value.fold(PgParam.Null)(PgParam.Bytes.apply)

  /** Constructs a `PgParam.Json` or `PgParam.Null` from a `Maybe[String]`. */
  def fromMaybeJson(value: Maybe[String]): PgParam =
    value.fold(PgParam.Null)(PgParam.Json.apply)

  private def containsNul(text: String): Boolean = text.indexOf('\u0000') >= 0

  /** Converts a `Chunk[PgParam]` into `kyo-sql` bound values, rejecting non-finite doubles and
    * NUL-bearing text/JSON strings with `EventStoreError.CodecError` before touching PostgreSQL.
    */
  private[postgres] def toBoundValues(
      params: Chunk[PgParam]
  ): Result[EventStoreError, Chunk[Sql.BoundValue[?]]] =
    @tailrec
    def loop(
        idx: Int,
        acc: List[Sql.BoundValue[?]]
    ): Result[EventStoreError, Chunk[Sql.BoundValue[?]]] =
      if idx >= params.length then Result.succeed(Chunk.from(acc.reverse))
      else
        params(idx) match
          case PgParam.Null =>
            loop(idx + 1, Sql.BoundValue(None, nullableTextSchema, "TEXT") :: acc)
          case PgParam.Bool(v) =>
            loop(idx + 1, Sql.BoundValue(v, SqlSchema.boolean, "BOOL") :: acc)
          case PgParam.Int32(v) =>
            loop(idx + 1, Sql.BoundValue(v, SqlSchema.int, "INT4") :: acc)
          case PgParam.Int64(v) =>
            loop(idx + 1, Sql.BoundValue(v, SqlSchema.long, "INT8") :: acc)
          case PgParam.Float64(v) =>
            if v.isNaN || v.isInfinite then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed("PostgreSQL FLOAT8 parameter must be finite")
                )
              )
            else loop(idx + 1, Sql.BoundValue(v, SqlSchema.double, "FLOAT8") :: acc)
          case PgParam.Text(v) =>
            if containsNul(v) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL TEXT parameter cannot contain NUL (\\u0000)"
                  )
                )
              )
            else loop(idx + 1, Sql.BoundValue(v, SqlSchema.string, "TEXT") :: acc)
          case PgParam.Bytes(v) =>
            loop(idx + 1, Sql.BoundValue(Span.from(v.toArray), SqlSchema.spanByte, "BYTEA") :: acc)
          case PgParam.Json(v) =>
            if containsNul(v) then
              Result.fail(
                EventStoreError.CodecError(
                  CodecError.EncodeFailed(
                    "PostgreSQL JSONB parameter cannot contain NUL (\\u0000)"
                  )
                )
              )
            else loop(idx + 1, Sql.BoundValue(v, jsonStringSchema, "JSONB") :: acc)
    loop(0, Nil)
end PgParam

/** Immutable typed PostgreSQL query builder separating SQL fragments from bound `PgParam` values.
  *
  * Positional placeholders (`$1`, `$2`, ...) are assigned automatically in parameter-append order,
  * and JSONB operators (`?`, `?|`, `?&`) are preserved cleanly for both `toPgSql` and execution.
  */
final class PgQuery private (
    private val fragments: Chunk[String],
    val params: Chunk[PgParam]
) derives CanEqual:

  /** Appends a raw SQL fragment to this query, returning a new `PgQuery`. */
  def sql(fragment: String): PgQuery =
    new PgQuery(fragments.append(fragment), params)

  /** Appends a bound parameter and its next positional placeholder (`$n`), returning a new
    * `PgQuery`.
    */
  def param(value: PgParam): PgQuery =
    val placeholder = "$" + (params.length + 1).toString
    new PgQuery(fragments.append(placeholder), params.append(value))

  /** Appends a bound parameter with an explicit PostgreSQL cast (`$n::<castType>`), returning a new
    * `PgQuery`.
    */
  def paramCast(value: PgParam, castType: String): PgQuery =
    val placeholder = "$" + (params.length + 1).toString + "::" + castType
    new PgQuery(fragments.append(placeholder), params.append(value))

  /** Appends another `PgQuery`, renumbering its positional placeholders to follow `this.params`. */
  def append(other: PgQuery): PgQuery =
    val offset = params.length
    val shiftedFragments =
      if offset == 0 then other.fragments
      else other.fragments.map(f => PgQuery.shiftPlaceholders(f, offset))
    new PgQuery(fragments ++ shiftedFragments, params ++ other.params)

  /** Returns the unescaped native PostgreSQL SQL string assembled from this builder. */
  def rawSql: RawSql = RawSql(fragments.mkString)

  /** Prepares the assembled SQL into a `PgSql` carrying both escaped `asString` and native SQL. */
  def toPgSql: PgSql = rawSql.prepare

  override def equals(other: Any): Boolean =
    other match
      case that: PgQuery =>
        this.rawSql == that.rawSql && this.params == that.params
      case _ => false

  override def hashCode(): Int =
    31 * rawSql.hashCode + params.hashCode

  override def toString: String =
    s"PgQuery(${rawSql.asString}, params=${params.length})"
end PgQuery

object PgQuery:
  /** An empty `PgQuery` builder. */
  val empty: PgQuery = new PgQuery(Chunk.empty, Chunk.empty)

  /** Creates a `PgQuery` initialized with a SQL fragment. */
  def sql(fragment: String): PgQuery = empty.sql(fragment)

  /** Creates a `PgQuery` initialized with a SQL string and explicit `PgParam` chunk. */
  def raw(sql: String, params: Chunk[PgParam] = Chunk.empty): PgQuery =
    new PgQuery(Chunk(sql), params)

  private def shiftPlaceholders(fragment: String, offset: Int): String =
    val n = fragment.length
    // Local StringBuilder for O(n) placeholder shifting; never escapes this method.
    val sb = new java.lang.StringBuilder(n)

    @tailrec
    def scanDigits(idx: Int, acc: Int): (Int, Int) =
      if idx < n && fragment.charAt(idx) >= '0' && fragment.charAt(idx) <= '9' then
        scanDigits(idx + 1, acc * 10 + (fragment.charAt(idx) - '0'))
      else (idx, acc)

    @tailrec
    def loop(i: Int, copyFrom: Int): String =
      if i >= n then
        if copyFrom < n then sb.append(fragment, copyFrom, n)
        sb.toString
      else
        val c = fragment.charAt(i)
        if (c == 'E' || c == 'e') && i + 1 < n && fragment.charAt(i + 1) == '\'' then
          loop(PgSqlLexer.scanEscapeQuoted(fragment, i + 1), copyFrom)
        else if PgSqlLexer.isIdentStart(c) then
          loop(PgSqlLexer.scanIdentifier(fragment, i), copyFrom)
        else if c == '\'' then loop(PgSqlLexer.scanSingleQuoted(fragment, i), copyFrom)
        else if c == '"' then loop(PgSqlLexer.scanDoubleQuoted(fragment, i), copyFrom)
        else if c == '$' then
          if i + 1 < n && fragment.charAt(i + 1) >= '1' && fragment.charAt(i + 1) <= '9' then
            val (endIdx, num) = scanDigits(i + 1, 0)
            if i > copyFrom then sb.append(fragment, copyFrom, i)
            sb.append('$').append(num + offset)
            loop(endIdx, endIdx)
          else
            val tagEnd = PgSqlLexer.dollarQuoteTagEnd(fragment, i)
            if tagEnd < 0 then loop(i + 1, copyFrom)
            else loop(PgSqlLexer.scanDollarQuoted(fragment, i, tagEnd), copyFrom)
        else if c == '-' && i + 1 < n && fragment.charAt(i + 1) == '-' then
          loop(PgSqlLexer.scanLineComment(fragment, i), copyFrom)
        else if c == '/' && i + 1 < n && fragment.charAt(i + 1) == '*' then
          loop(PgSqlLexer.scanBlockComment(fragment, i), copyFrom)
        else loop(i + 1, copyFrom)

    loop(0, 0)
  end shiftPlaceholders
end PgQuery
