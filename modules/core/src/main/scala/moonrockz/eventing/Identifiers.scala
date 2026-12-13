package moonrockz.eventing

import kyo.Maybe
import kyo.Result
import scala.annotation.tailrec

/** Orders strings by UTF-16 length first, then by UTF-16 code units, matching the MoonBit source.
  */
private[eventing] object SourceStringOrdering extends Ordering[String]:
  def compare(a: String, b: String): Int =
    val lengthOrder = a.length.compare(b.length)
    if lengthOrder != 0 then lengthOrder
    else a.compareTo(b)

/** Identifies which domain identifier primitive failed parsing. */
enum IdentifierKind:
  case StreamId, StreamType, EventId, EventType, CorrelationId, CausationId, ProjectionName,
    ContentType

/** Names the syntax rule that raw identifier text broke.
  *
  * `InvalidContentTypeFormat` occurs only when `kind` is `IdentifierKind.ContentType`.
  */
enum IdentifierRule:
  /** The input is empty or contains only whitespace characters. */
  case Empty

  /** The input has leading or trailing whitespace. */
  case SurroundingWhitespace

  /** The input contains an ASCII control character (U+0000 to U+001F, or U+007F). */
  case ControlCharacter

  /** The input exceeds the maximum length in UTF-16 code units. */
  case TooLong(maxLength: Int, actualLength: Int)

  /** The input does not have the `type/subtype` structure required for a `ContentType`. */
  case InvalidContentTypeFormat

/** Typed failure returned when raw text cannot parse into an identifier primitive.
  *
  * `InvalidContentTypeFormat` occurs only with `IdentifierKind.ContentType`.
  */
final case class IdentifierError private[eventing] (
    kind: IdentifierKind,
    input: String,
    rule: IdentifierRule
)

private[eventing] object IdentifierText:
  val maxLength: Int = 256

  private val whitespaceCodePoints: Set[Int] = Set(
    0x0009, 0x000a, 0x000b, 0x000c, 0x000d, 0x0020, 0x0085, 0x00a0, 0x1680, 0x2000, 0x2001, 0x2002,
    0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a, 0x2028, 0x2029, 0x202f, 0x205f,
    0x3000
  )

  def isSourceWhitespace(codePoint: Int): Boolean =
    whitespaceCodePoints.contains(codePoint)

  private def isAsciiControl(codePoint: Int): Boolean =
    (codePoint >= 0x0000 && codePoint <= 0x001f) || codePoint == 0x007f

  private def nextCodePoint(text: String, index: Int): (Int, Int) =
    val ch = text.charAt(index)
    if ch >= 0xd800 && ch <= 0xdbff && index + 1 < text.length then
      val low = text.charAt(index + 1)
      if low >= 0xdc00 && low <= 0xdfff then
        val cp = 0x10000 + ((ch.toInt - 0xd800) << 10) + (low.toInt - 0xdc00)
        (cp, index + 2)
      else (ch.toInt, index + 1)
    else (ch.toInt, index + 1)

  def check(kind: IdentifierKind, text: String): Result[IdentifierError, String] =
    @tailrec
    def scan(
        index: Int,
        hasNonWhitespace: Boolean,
        first: Maybe[Int],
        last: Maybe[Int],
        hasControl: Boolean
    ): (Boolean, Maybe[Int], Maybe[Int], Boolean) =
      if index >= text.length then (hasNonWhitespace, first, last, hasControl)
      else
        val (cp, nextIdx) = nextCodePoint(text, index)
        val nextFirst = if first.isEmpty then Maybe.Present(cp) else first
        val nextLast = Maybe.Present(cp)
        val nextHasNonWs = hasNonWhitespace || !isSourceWhitespace(cp)
        val nextHasCtrl = hasControl || isAsciiControl(cp)
        scan(nextIdx, nextHasNonWs, nextFirst, nextLast, nextHasCtrl)

    val (hasNonWhitespace, first, last, hasControl) =
      scan(0, hasNonWhitespace = false, Maybe.empty, Maybe.empty, hasControl = false)

    if !hasNonWhitespace then Result.fail(IdentifierError(kind, text, IdentifierRule.Empty))
    else if first.exists(isSourceWhitespace) || last.exists(isSourceWhitespace) then
      Result.fail(IdentifierError(kind, text, IdentifierRule.SurroundingWhitespace))
    else if hasControl then
      Result.fail(IdentifierError(kind, text, IdentifierRule.ControlCharacter))
    else if text.length > maxLength then
      Result.fail(IdentifierError(kind, text, IdentifierRule.TooLong(maxLength, text.length)))
    else Result.succeed(text)

  def checkContentType(text: String): Result[IdentifierError, String] =
    check(IdentifierKind.ContentType, text).flatMap { valid =>
      @tailrec
      def scanParts(
          index: Int,
          slashCount: Int,
          beforeSlash: Int,
          afterSlash: Int
      ): Result[IdentifierError, String] =
        if index >= valid.length then
          if slashCount == 1 && beforeSlash > 0 && afterSlash > 0 then Result.succeed(valid)
          else
            Result.fail(
              IdentifierError(
                IdentifierKind.ContentType,
                text,
                IdentifierRule.InvalidContentTypeFormat
              )
            )
        else
          val (cp, nextIdx) = nextCodePoint(valid, index)
          if isSourceWhitespace(cp) then
            Result.fail(
              IdentifierError(
                IdentifierKind.ContentType,
                text,
                IdentifierRule.InvalidContentTypeFormat
              )
            )
          else if cp == '/' then scanParts(nextIdx, slashCount + 1, beforeSlash, afterSlash)
          else if slashCount == 0 then scanParts(nextIdx, slashCount, beforeSlash + 1, afterSlash)
          else scanParts(nextIdx, slashCount, beforeSlash, afterSlash + 1)

      scanParts(0, slashCount = 0, beforeSlash = 0, afterSlash = 0)
    }
end IdentifierText

/** A validated, non-empty identifier for an event stream. */
opaque type StreamId = String

object StreamId:
  /** Parses raw text into a `StreamId`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, StreamId] =
    IdentifierText.check(IdentifierKind.StreamId, text)

  extension (id: StreamId)
    /** Returns the canonical text of this `StreamId`. */
    def value: String = id

  /** Orders `StreamId` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[StreamId] = SourceStringOrdering
end StreamId

/** A validated, non-empty category or type name for a group of related event streams. */
opaque type StreamType = String

object StreamType:
  /** Parses raw text into a `StreamType`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, StreamType] =
    IdentifierText.check(IdentifierKind.StreamType, text)

  extension (streamType: StreamType)
    /** Returns the canonical text of this `StreamType`. */
    def value: String = streamType

  /** Orders `StreamType` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[StreamType] = SourceStringOrdering
end StreamType

/** A validated, non-empty identifier for an event. */
opaque type EventId = String

object EventId:
  /** Parses raw text into an `EventId`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, EventId] =
    IdentifierText.check(IdentifierKind.EventId, text)

  extension (id: EventId)
    /** Returns the canonical text of this `EventId`. */
    def value: String = id

  /** Orders `EventId` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[EventId] = SourceStringOrdering
end EventId

/** A validated wire event type name that does not depend on Scala type names. */
opaque type EventType = String

object EventType:
  /** Parses raw text into an `EventType`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, EventType] =
    IdentifierText.check(IdentifierKind.EventType, text)

  extension (eventType: EventType)
    /** Returns the canonical text of this `EventType`. */
    def value: String = eventType

  /** Orders `EventType` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[EventType] = SourceStringOrdering
end EventType

/** A validated, non-empty tracing identifier that links related commands and events. */
opaque type CorrelationId = String

object CorrelationId:
  /** Parses raw text into a `CorrelationId`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, CorrelationId] =
    IdentifierText.check(IdentifierKind.CorrelationId, text)

  extension (id: CorrelationId)
    /** Returns the canonical text of this `CorrelationId`. */
    def value: String = id

  /** Orders `CorrelationId` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[CorrelationId] = SourceStringOrdering
end CorrelationId

/** A validated, non-empty identifier that names the direct cause of an event. */
opaque type CausationId = String

object CausationId:
  /** Parses raw text into a `CausationId`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, CausationId] =
    IdentifierText.check(IdentifierKind.CausationId, text)

  extension (id: CausationId)
    /** Returns the canonical text of this `CausationId`. */
    def value: String = id

  /** Orders `CausationId` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[CausationId] = SourceStringOrdering
end CausationId

/** A validated, non-empty name that identifies a projection and its checkpoint slot. */
opaque type ProjectionName = String

object ProjectionName:
  /** Parses raw text into a `ProjectionName`.
    *
    * Rejects empty or whitespace-only text, leading or trailing whitespace, ASCII control
    * characters, and text longer than 256 UTF-16 code units.
    */
  def parse(text: String): Result[IdentifierError, ProjectionName] =
    IdentifierText.check(IdentifierKind.ProjectionName, text)

  extension (name: ProjectionName)
    /** Returns the canonical text of this `ProjectionName`. */
    def value: String = name

  /** Orders `ProjectionName` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[ProjectionName] = SourceStringOrdering
end ProjectionName

/** A validated media type in `type/subtype` form for binary payloads. */
opaque type ContentType = String

object ContentType:
  /** Parses raw text into a `ContentType`.
    *
    * Applies the identifier rules first, then requires a non-empty `type/subtype` structure with
    * one `/` and no whitespace.
    */
  def parse(text: String): Result[IdentifierError, ContentType] =
    IdentifierText.checkContentType(text)

  extension (contentType: ContentType)
    /** Returns the canonical text of this `ContentType`. */
    def value: String = contentType

  /** Orders `ContentType` values by UTF-16 length first, then by UTF-16 code units. */
  given Ordering[ContentType] = SourceStringOrdering
end ContentType
