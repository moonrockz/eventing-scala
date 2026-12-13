package moonrockz.eventing.sqlite

import kyo.Result
import moonrockz.eventing.EventStoreError
import scala.annotation.tailrec

/** Pure SQLite lexer and policy guard for `SqliteTransaction`.
  *
  * Rejects multi-statement SQL batches, empty/comment-only SQL, leading transaction or session
  * control statements (`BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `ATTACH`,
  * `DETACH`, `VACUUM`, `PRAGMA`), and statement-level rollback conflict clauses (`OR ROLLBACK`,
  * `ON CONFLICT ROLLBACK`) before SQLite executes the statement so inline projection hooks cannot
  * terminate or escape the enclosing `BEGIN IMMEDIATE` transaction.
  */
private[sqlite] object SqliteSqlGuard:
  private val forbiddenLeadingKeywords: Set[String] = Set(
    "BEGIN",
    "COMMIT",
    "END",
    "ROLLBACK",
    "SAVEPOINT",
    "RELEASE",
    "ATTACH",
    "DETACH",
    "VACUUM",
    "PRAGMA"
  )

  /** Validates that `sql` is a single allowed statement inside an inline projection transaction. */
  def validate(sql: String): Result[EventStoreError, Unit] =
    val len = sql.length

    def err(reason: String): Result[EventStoreError, Unit] =
      Result.fail(EventStoreError.StorageError(s"forbidden SQL in SqliteTransaction: $reason"))

    def isIdentStart(c: Char): Boolean =
      (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'

    def isIdentPart(c: Char): Boolean =
      isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'

    @tailrec
    def skipLineComment(i: Int): Int =
      if i >= len then len
      else if sql.charAt(i) == '\n' then i + 1
      else skipLineComment(i + 1)

    @tailrec
    def skipBlockComment(i: Int): Int =
      if i + 1 >= len then -1
      else if sql.charAt(i) == '*' && sql.charAt(i + 1) == '/' then i + 2
      else skipBlockComment(i + 1)

    @tailrec
    def skipQuoted(i: Int, quote: Char): Int =
      if i >= len then -1
      else if sql.charAt(i) == quote then
        if i + 1 < len && sql.charAt(i + 1) == quote then skipQuoted(i + 2, quote)
        else i + 1
      else skipQuoted(i + 1, quote)

    @tailrec
    def skipBracketed(i: Int): Int =
      if i >= len then -1
      else if sql.charAt(i) == ']' then i + 1
      else skipBracketed(i + 1)

    @tailrec
    def scanWordEnd(i: Int): Int =
      if i < len && isIdentPart(sql.charAt(i)) then scanWordEnd(i + 1)
      else i

    @tailrec
    def loop(
        i: Int,
        firstKeyword: Option[String],
        seenSemicolon: Boolean,
        prevWord: Option[String],
        prevPrevWord: Option[String]
    ): Result[EventStoreError, Unit] =
      if i >= len then
        if firstKeyword.isEmpty then err("SQL statement must not be empty")
        else Result.unit
      else
        val c = sql.charAt(i)
        if c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\uFEFF' then
          loop(i + 1, firstKeyword, seenSemicolon, prevWord, prevPrevWord)
        else if c == '-' && i + 1 < len && sql.charAt(i + 1) == '-' then
          loop(skipLineComment(i + 2), firstKeyword, seenSemicolon, prevWord, prevPrevWord)
        else if c == '/' && i + 1 < len && sql.charAt(i + 1) == '*' then
          val next = skipBlockComment(i + 2)
          if next < 0 then err("unterminated block comment")
          else loop(next, firstKeyword, seenSemicolon, prevWord, prevPrevWord)
        else if c == ';' then
          if firstKeyword.isEmpty then err("unexpected leading ';'")
          else if seenSemicolon then err("multiple SQL statements are not allowed")
          else loop(i + 1, firstKeyword, seenSemicolon = true, None, None)
        else if seenSemicolon then err("multiple SQL statements are not allowed")
        else if c == '\'' || c == '"' || c == '`' then
          val next = skipQuoted(i + 1, c)
          if next < 0 then err(s"unterminated $c literal")
          else
            val nextFirst = firstKeyword.orElse(Some("<LITERAL>"))
            loop(next, nextFirst, seenSemicolon = false, None, prevWord)
        else if c == '[' then
          val next = skipBracketed(i + 1)
          if next < 0 then err("unterminated bracketed identifier")
          else
            val nextFirst = firstKeyword.orElse(Some("<IDENT>"))
            loop(next, nextFirst, seenSemicolon = false, None, prevWord)
        else if isIdentStart(c) then
          val end = scanWordEnd(i + 1)
          val upper = sql.substring(i, end).toUpperCase(java.util.Locale.ROOT)
          if firstKeyword.isEmpty && forbiddenLeadingKeywords.contains(upper) then
            err(s"leading '$upper' statement is not allowed")
          else if upper == "ROLLBACK" && prevWord.contains("OR") then
            err("'OR ROLLBACK' conflict clause is not allowed")
          else if upper == "ROLLBACK" && prevWord.contains("CONFLICT") && prevPrevWord.contains(
              "ON"
            )
          then err("'ON CONFLICT ROLLBACK' clause is not allowed")
          else
            loop(
              end,
              firstKeyword.orElse(Some(upper)),
              seenSemicolon = false,
              Some(upper),
              prevWord
            )
        else
          // Operators, numbers, parentheses, punctuation, bind placeholders
          val nextFirst = firstKeyword.orElse(Some(c.toString))
          loop(i + 1, nextFirst, seenSemicolon = false, None, prevWord)

    loop(0, None, seenSemicolon = false, None, None)
end SqliteSqlGuard
