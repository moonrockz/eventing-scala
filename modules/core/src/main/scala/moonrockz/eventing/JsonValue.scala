package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import scala.annotation.tailrec
import scala.collection.immutable.ListMap

/** Typed failure returned when raw text is not a valid RFC 8259 JSON number. */
final case class JsonNumberError private[eventing] (input: String)

/** Exact RFC 8259 JSON number text.
  *
  * Equality compares the exact stored text on every target, with no range limit.
  */
opaque type JsonNumber = String

object JsonNumber:
  private def isDigit(ch: Char): Boolean = ch >= '0' && ch <= '9'
  private def isDigit1To9(ch: Char): Boolean = ch >= '1' && ch <= '9'

  @tailrec
  private def skipDigits(text: String, index: Int): Int =
    if index < text.length && isDigit(text.charAt(index)) then skipDigits(text, index + 1)
    else index

  private def isValidJsonNumber(text: String): Boolean =
    val len = text.length
    if len == 0 then false
    else
      val afterMinus =
        if text.charAt(0) == '-' then 1
        else 0
      if afterMinus >= len then false
      else
        val firstDigit = text.charAt(afterMinus)
        val afterInt =
          if firstDigit == '0' then afterMinus + 1
          else if isDigit1To9(firstDigit) then skipDigits(text, afterMinus + 1)
          else -1
        if afterInt < 0 then false
        else
          val afterFrac =
            if afterInt < len && text.charAt(afterInt) == '.' then
              val fracEnd = skipDigits(text, afterInt + 1)
              if fracEnd == afterInt + 1 then -1 else fracEnd
            else afterInt
          if afterFrac < 0 then false
          else
            val afterExp =
              if afterFrac < len && (text.charAt(afterFrac) == 'e' || text.charAt(afterFrac) == 'E')
              then
                val signIdx = afterFrac + 1
                val digitsStart =
                  if signIdx < len && (text.charAt(signIdx) == '+' || text.charAt(signIdx) == '-')
                  then signIdx + 1
                  else signIdx
                val expEnd = skipDigits(text, digitsStart)
                if expEnd == digitsStart then -1 else expEnd
              else afterFrac
            afterExp == len

  /** Parses RFC 8259 JSON number text into a `JsonNumber`. */
  def parse(text: String): Either[JsonNumberError, JsonNumber] =
    if isValidJsonNumber(text) then Right(text)
    else Left(JsonNumberError(text))

  /** Constructs a `JsonNumber` from an exact `Long` value. */
  def fromLong(value: Long): JsonNumber = value.toString

  /** Constructs a `JsonNumber` from a finite `Double`, or returns `Maybe.empty` for `NaN` and
    * infinities.
    */
  def fromDouble(value: Double): Maybe[JsonNumber] =
    if value.isNaN || value.isInfinite then Maybe.empty
    else Maybe.Present(value.toString)

  extension (number: JsonNumber)
    /** Returns the exact stored JSON number text. */
    def text: String = number

    /** Converts this JSON number to a `Double`, using IEEE 754 rounding and infinity on overflow.
      */
    def toDouble: Double = java.lang.Double.parseDouble(number)

    /** Converts this JSON number to a `Long` when its text represents an exact 64-bit integer. */
    def toLong: Maybe[Long] = Maybe.fromOption(number.toLongOption)
end JsonNumber

/** Immutable recursive JSON value used for structured event payloads in `eventing-core`. */
enum JsonValue:
  /** The JSON `null` literal. */
  case Null

  /** A JSON boolean value. */
  case Bool(value: Boolean)

  /** A JSON number carrying exact RFC 8259 number text. */
  case Number(value: JsonNumber)

  /** A JSON string value. */
  case Str(value: String)

  /** An immutable JSON array. */
  case Arr(items: Chunk[JsonValue])

  /** An immutable JSON object that keeps insertion order and compares equal regardless of order. */
  case Obj(fields: ListMap[String, JsonValue])

object JsonValue:
  extension (value: JsonValue)
    /** Folds this recursive `JsonValue` bottom-up into a single result of type `A`. */
    def fold[A](
        onNull: => A,
        onBool: Boolean => A,
        onNumber: JsonNumber => A,
        onStr: String => A,
        onArr: Chunk[A] => A,
        onObj: ListMap[String, A] => A
    ): A = value match
      case JsonValue.Null       => onNull
      case JsonValue.Bool(b)    => onBool(b)
      case JsonValue.Number(n)  => onNumber(n)
      case JsonValue.Str(s)     => onStr(s)
      case JsonValue.Arr(items) =>
        onArr(items.map(_.fold(onNull, onBool, onNumber, onStr, onArr, onObj)))
      case JsonValue.Obj(fields) =>
        onObj(fields.map { case (k, v) =>
          k -> v.fold(onNull, onBool, onNumber, onStr, onArr, onObj)
        })
end JsonValue
