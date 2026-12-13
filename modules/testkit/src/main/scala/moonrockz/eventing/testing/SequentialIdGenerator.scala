package moonrockz.eventing.testing

import kyo.<
import kyo.Abort
import kyo.AtomicLong
import kyo.Result
import kyo.Sync
import moonrockz.eventing.EventId
import moonrockz.eventing.IdGenerator
import moonrockz.eventing.IdentifierError
import moonrockz.eventing.IdentifierRule

/** Typed failure returned when constructing or stepping a `SequentialIdGenerator`. */
enum SequentialIdGeneratorError:
  /** The supplied prefix is empty or contains only whitespace characters. */
  case EmptyPrefix(input: String)

  /** The supplied prefix has leading or trailing whitespace. */
  case SurroundingWhitespace(input: String)

  /** The supplied prefix contains an ASCII control character (U+0000 to U+001F, or U+007F). */
  case ControlCharacter(input: String)

  /** The supplied prefix exceeds the maximum length of 236 UTF-16 code units, which reserves room
    * for `"-"` and any positive 64-bit sequence number within `EventId`'s 256-unit limit.
    */
  case PrefixTooLong(input: String, maxLength: Int, actualLength: Int)

  /** The 64-bit sequence counter reached `Long.MaxValue` and cannot advance without wrapping. */
  case CounterExhausted(prefix: String)

/** Deterministic sequential `EventId` generator test double producing `<prefix>-1`, `<prefix>-2`,
  * ... under Kyo `Sync` without reading ambient randomness or wrapping past `Long.MaxValue`.
  */
final case class SequentialIdGenerator private (
    prefix: String,
    private val counter: AtomicLong
):
  /** Returns the total number of `EventId` values generated so far. */
  def generatedCount: Long < Sync = counter.get

  /** Generates the next sequential `EventId` without wrapping past `Long.MaxValue`, aborting with
    * `SequentialIdGeneratorError.CounterExhausted` once `Long.MaxValue` has been reached.
    */
  def nextChecked: EventId < (Sync & Abort[SequentialIdGeneratorError]) =
    def reserveNext: Long < (Sync & Abort[SequentialIdGeneratorError]) =
      counter.get.flatMap { current =>
        if current == Long.MaxValue then
          Abort.fail(SequentialIdGeneratorError.CounterExhausted(prefix))
        else
          val candidate = current + 1L
          counter.compareAndSet(current, candidate).flatMap { updated =>
            if updated then candidate
            else reserveNext
          }
      }

    reserveNext.flatMap { n =>
      EventId.parse(s"$prefix-$n") match
        case Result.Success(id)  => id
        case Result.Failure(err) =>
          Abort.panic(
            new AssertionError(
              s"validated SequentialIdGenerator prefix produced invalid EventId: $err"
            )
          )
        case Result.Panic(cause) => Abort.panic(cause)
    }

  /** Generates the next sequential `EventId` for the `IdGenerator` port.
    *
    * Fails with an assertion panic only if the 64-bit counter is exhausted at `Long.MaxValue`
    * without wrapping or issuing duplicates.
    */
  def next: EventId < Sync =
    Abort.run[SequentialIdGeneratorError](nextChecked).flatMap {
      case Result.Success(id)  => id
      case Result.Failure(err) =>
        Abort.panic(new AssertionError(s"SequentialIdGenerator exhausted: $err"))
      case Result.Panic(cause) =>
        Abort.panic(cause)
    }

  /** Returns an `IdGenerator` view backed by this `SequentialIdGenerator`. */
  def idGenerator: IdGenerator = IdGenerator(next)
end SequentialIdGenerator

object SequentialIdGenerator:
  /** Maximum UTF-16 code-unit length for a prefix (reserves 20 units for `"-"` and
    * `Long.MaxValue`).
    */
  val maxPrefixLength: Int = 236

  /** Validates `prefix` with the exact identifier whitespace and control-character rules and the
    * 236-unit length bound.
    */
  def parsePrefix(prefix: String): Result[SequentialIdGeneratorError, String] =
    EventId.parse(prefix) match
      case Result.Failure(IdentifierError(_, input, IdentifierRule.Empty)) =>
        Result.fail(SequentialIdGeneratorError.EmptyPrefix(input))
      case Result.Failure(IdentifierError(_, input, IdentifierRule.SurroundingWhitespace)) =>
        Result.fail(SequentialIdGeneratorError.SurroundingWhitespace(input))
      case Result.Failure(IdentifierError(_, input, IdentifierRule.ControlCharacter)) =>
        Result.fail(SequentialIdGeneratorError.ControlCharacter(input))
      case Result.Failure(IdentifierError(_, input, IdentifierRule.TooLong(_, actual))) =>
        Result.fail(SequentialIdGeneratorError.PrefixTooLong(input, maxPrefixLength, actual))
      case Result.Failure(IdentifierError(_, input, IdentifierRule.InvalidContentTypeFormat)) =>
        Result.fail(SequentialIdGeneratorError.EmptyPrefix(input))
      case Result.Success(valid) =>
        val raw = valid.value
        if raw.length > maxPrefixLength then
          Result.fail(SequentialIdGeneratorError.PrefixTooLong(raw, maxPrefixLength, raw.length))
        else Result.succeed(raw)
      case panic: Result.Panic => panic

  /** Initializes a `SequentialIdGenerator` with validated `prefix` (default `"evt"`). */
  def init(
      prefix: String = "evt"
  ): SequentialIdGenerator < (Sync & Abort[SequentialIdGeneratorError]) =
    Abort.get(parsePrefix(prefix)).flatMap { valid =>
      AtomicLong.init(0L).map(new SequentialIdGenerator(valid, _))
    }

  /** Initializes a `SequentialIdGenerator` with the default `"evt"` prefix. */
  def default: SequentialIdGenerator < Sync =
    AtomicLong.init(0L).map(new SequentialIdGenerator("evt", _))

  private[testing] def initAt(
      prefix: String,
      startCount: Long
  ): SequentialIdGenerator < (Sync & Abort[SequentialIdGeneratorError]) =
    Abort.get(parsePrefix(prefix)).flatMap { valid =>
      AtomicLong.init(startCount).map(new SequentialIdGenerator(valid, _))
    }
end SequentialIdGenerator
