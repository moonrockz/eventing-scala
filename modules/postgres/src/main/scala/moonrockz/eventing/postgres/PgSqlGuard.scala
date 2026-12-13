package moonrockz.eventing.postgres

import kyo.Result
import moonrockz.eventing.EventStoreError
import scala.annotation.tailrec

/** Pure PostgreSQL lexical scanner and policy guard for `PgTx`.
  *
  * Applied uniformly to every SQL overload on `PgTx` (`PgQuery`, `PgSql`, `RawSql`) on the exact
  * native PostgreSQL SQL text sent on the wire:
  *   - Rejects leading UTF-8 BOM (`\uFEFF`) and NUL (`\u0000`) bytes deterministically.
  *   - Scans PostgreSQL whitespace (`' '`, `'\t'`, `'\r'`, `'\n'`, `'\f'`, `'\u000B'`),
  *     CR/LF-terminated `--` line comments, and arbitrarily nested `/* /* */ */` block comments.
  *   - Scans full unquoted identifiers (including `$` inside identifiers like `foo$tag$` so they
  *     are never misread as dollar quotes).
  *   - Scans `$$...$$` and case-sensitive Unicode `$tag$...$tag$` dollar-quoted literals.
  *   - Scans `'...'` (`''`), `E'...'`/`e'...'` (`\'`, `\\`, `''`, including PostgreSQL
  *     newline-separated `{quotecontinue}` continuations), and `"..."` (`""`) literals and
  *     identifiers (paired with `SET LOCAL standard_conforming_strings = on` on every `PgTx`
  *     transaction).
  *   - Rejects empty/comment-only SQL, leading `;`, and multi-statement `;` batches while allowing
  *     a single optional trailing `;`.
  *   - Rejects leading transaction, prepared-statement, anonymous-block, and session-control
  *     statements (`BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`,
  *     `PREPARE`, `EXECUTE`, `DEALLOCATE`, `DO`, `DISCARD`, `RESET`, and `SET` including
  *     `SET TRANSACTION`, `SET SESSION`, `SET LOCAL`, and session GUC changes).
  */
private[postgres] object PgSqlGuard:
  private val forbiddenLeadingKeywords: Set[String] = Set(
    "BEGIN",
    "START",
    "COMMIT",
    "END",
    "ROLLBACK",
    "ABORT",
    "SAVEPOINT",
    "RELEASE",
    "PREPARE",
    "EXECUTE",
    "DEALLOCATE",
    "DO",
    "DISCARD",
    "RESET",
    "SET"
  )

  /** Validates that `sql` is a single permitted statement inside a `PgTx` transaction. */
  def validate(sql: String): Result[EventStoreError, Unit] =
    val len = sql.length
    if len == 0 then err("SQL statement must not be empty")
    else if sql.charAt(0) == '\uFEFF' then err("leading UTF-8 BOM is not allowed")
    else if sql.indexOf('\u0000') >= 0 then err("NUL byte (\\u0000) is not allowed in SQL")
    else scanLoop(sql, len, 0, firstToken = None, seenSemicolon = false)

  private def err(reason: String): Result[EventStoreError, Unit] =
    Result.fail(EventStoreError.StorageError(s"forbidden SQL in PgTx: $reason"))

  private def isPgWhitespace(c: Char): Boolean =
    c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\u000B'

  @tailrec
  private def scanSingleQuotedStrict(sql: String, len: Int, idx: Int): Int =
    if idx >= len then -1
    else if sql.charAt(idx) == '\'' then
      if idx + 1 < len && sql.charAt(idx + 1) == '\'' then scanSingleQuotedStrict(sql, len, idx + 2)
      else idx + 1
    else scanSingleQuotedStrict(sql, len, idx + 1)

  @tailrec
  private def scanEscapeQuotedStrict(sql: String, len: Int, idx: Int): Int =
    if idx >= len then -1
    else
      val ch = sql.charAt(idx)
      if ch == '\\' then
        if idx + 1 >= len then -1
        else scanEscapeQuotedStrict(sql, len, idx + 2)
      else if ch == '\'' then
        if idx + 1 < len && sql.charAt(idx + 1) == '\'' then
          scanEscapeQuotedStrict(sql, len, idx + 2)
        else
          // PostgreSQL `{quotecontinue}`: if separated by whitespace/comments containing a newline
          // and followed immediately by `'`, the continuation remains in escape-string mode.
          val cont = findEscapeQuoteContinuation(sql, len, idx + 1, seenNewline = false)
          if cont == -2 then -1
          else if cont >= 0 then scanEscapeQuotedStrict(sql, len, cont + 1)
          else idx + 1
      else scanEscapeQuotedStrict(sql, len, idx + 1)

  /** Scans whitespace and comments after a closing `'` of an `E'...'` literal looking for a
    * PostgreSQL `{quotecontinue}` (`'` after at least one `\n` or `\r`). Returns the index of the
    * continuation `'`, `-1` if there is no continuation, or `-2` if an unterminated block comment
    * is encountered.
    */
  @tailrec
  private def findEscapeQuoteContinuation(
      sql: String,
      len: Int,
      idx: Int,
      seenNewline: Boolean
  ): Int =
    if idx >= len then -1
    else
      val c = sql.charAt(idx)
      if c == '\n' || c == '\r' then
        findEscapeQuoteContinuation(sql, len, idx + 1, seenNewline = true)
      else if isPgWhitespace(c) then findEscapeQuoteContinuation(sql, len, idx + 1, seenNewline)
      else if c == '-' && idx + 1 < len && sql.charAt(idx + 1) == '-' then
        val afterComment = PgSqlLexer.scanLineComment(sql, idx)
        findEscapeQuoteContinuation(sql, len, afterComment, seenNewline)
      else if c == '/' && idx + 1 < len && sql.charAt(idx + 1) == '*' then
        val afterComment = scanBlockCommentStrict(sql, len, idx + 2, depth = 1)
        if afterComment < 0 then -2
        else findEscapeQuoteContinuation(sql, len, afterComment, seenNewline)
      else if seenNewline && c == '\'' then idx
      else -1

  @tailrec
  private def scanDoubleQuotedStrict(sql: String, len: Int, idx: Int): Int =
    if idx >= len then -1
    else if sql.charAt(idx) == '"' then
      if idx + 1 < len && sql.charAt(idx + 1) == '"' then scanDoubleQuotedStrict(sql, len, idx + 2)
      else idx + 1
    else scanDoubleQuotedStrict(sql, len, idx + 1)

  @tailrec
  private def scanBlockCommentStrict(sql: String, len: Int, idx: Int, depth: Int): Int =
    if depth == 0 then idx
    else if idx + 1 >= len then -1
    else
      val c1 = sql.charAt(idx)
      val c2 = sql.charAt(idx + 1)
      if c1 == '/' && c2 == '*' then scanBlockCommentStrict(sql, len, idx + 2, depth + 1)
      else if c1 == '*' && c2 == '/' then scanBlockCommentStrict(sql, len, idx + 2, depth - 1)
      else scanBlockCommentStrict(sql, len, idx + 1, depth)

  @tailrec
  private def scanIdentEnd(sql: String, len: Int, idx: Int): Int =
    if idx < len && PgSqlLexer.isIdentContinue(sql.charAt(idx)) then scanIdentEnd(sql, len, idx + 1)
    else idx

  private def scanDollarQuotedStrict(sql: String, start: Int, tagEnd: Int): Int =
    val tag = sql.substring(start, tagEnd + 1)
    val closeIdx = sql.indexOf(tag, tagEnd + 1)
    if closeIdx < 0 then -1
    else closeIdx + tag.length

  @tailrec
  private def scanLoop(
      sql: String,
      len: Int,
      i: Int,
      firstToken: Option[String],
      seenSemicolon: Boolean
  ): Result[EventStoreError, Unit] =
    if i >= len then
      if firstToken.isEmpty then err("SQL statement must not be empty")
      else Result.unit
    else
      val c = sql.charAt(i)
      if isPgWhitespace(c) then scanLoop(sql, len, i + 1, firstToken, seenSemicolon)
      else if c == '-' && i + 1 < len && sql.charAt(i + 1) == '-' then
        val next = PgSqlLexer.scanLineComment(sql, i)
        scanLoop(sql, len, next, firstToken, seenSemicolon)
      else if c == '/' && i + 1 < len && sql.charAt(i + 1) == '*' then
        val next = scanBlockCommentStrict(sql, len, i + 2, depth = 1)
        if next < 0 then err("unterminated block comment")
        else scanLoop(sql, len, next, firstToken, seenSemicolon)
      else if c == ';' then
        if firstToken.isEmpty then err("unexpected leading ';'")
        else if seenSemicolon then err("multiple SQL statements are not allowed")
        else scanLoop(sql, len, i + 1, firstToken, seenSemicolon = true)
      else if seenSemicolon then err("multiple SQL statements are not allowed")
      else if (c == 'E' || c == 'e') && i + 1 < len && sql.charAt(i + 1) == '\'' then
        val next = scanEscapeQuotedStrict(sql, len, i + 2)
        if next < 0 then err("unterminated escape string literal")
        else scanLoop(sql, len, next, firstToken.orElse(Some("<LITERAL>")), seenSemicolon = false)
      else if c == '\'' then
        val next = scanSingleQuotedStrict(sql, len, i + 1)
        if next < 0 then err("unterminated single-quoted literal")
        else scanLoop(sql, len, next, firstToken.orElse(Some("<LITERAL>")), seenSemicolon = false)
      else if c == '"' then
        val next = scanDoubleQuotedStrict(sql, len, i + 1)
        if next < 0 then err("unterminated double-quoted identifier")
        else scanLoop(sql, len, next, firstToken.orElse(Some("<IDENT>")), seenSemicolon = false)
      else if c == '$' then
        val tagEnd = PgSqlLexer.dollarQuoteTagEnd(sql, i)
        if tagEnd >= 0 then
          val next = scanDollarQuotedStrict(sql, i, tagEnd)
          if next < 0 then err("unterminated dollar-quoted literal")
          else scanLoop(sql, len, next, firstToken.orElse(Some("<LITERAL>")), seenSemicolon = false)
        else scanLoop(sql, len, i + 1, firstToken.orElse(Some("$")), seenSemicolon = false)
      else if PgSqlLexer.isIdentStart(c) then
        val end = scanIdentEnd(sql, len, i + 1)
        val upper = sql.substring(i, end).toUpperCase(java.util.Locale.ROOT)
        if firstToken.isEmpty && forbiddenLeadingKeywords.contains(upper) then
          err(s"leading '$upper' statement is not allowed")
        else scanLoop(sql, len, end, firstToken.orElse(Some(upper)), seenSemicolon = false)
      else scanLoop(sql, len, i + 1, firstToken.orElse(Some(c.toString)), seenSemicolon = false)
end PgSqlGuard
