package moonrockz.eventing.testing

import kyo.Chunk
import kyo.Maybe
import moonrockz.eventing.Decider

/** Diagnostic failure returned by pure BDD `WhenResult` assertions when a `Decider` outcome does
  * not match the expected emitted events, accepted no-op, or domain rejection.
  */
enum BddAssertionError:
  /** The `Decider` emitted events that did not equal the expected sequence. */
  case EventsMismatch(expected: String, actual: String)

  /** Expected an accepted no-op (`Right(Chunk.empty)`), but the `Decider` emitted events. */
  case UnexpectedEvents(actual: String)

  /** Expected accepted events, but the `Decider` returned a domain rejection. */
  case UnexpectedRejection(expected: String, actual: String)

  /** Expected a domain rejection, but the `Decider` accepted the command. */
  case ExpectedRejection(expected: String, actual: String)

  /** The `Decider` returned a different domain rejection than expected. */
  case RejectionMismatch(expected: String, actual: String)

/** Immutable BDD specification context holding a `Decider[C, S, E, R]` and prior `history` folded
  * into `state`.
  */
final case class GivenContext[C, S, E, R] private[testing] (
    private val decider: Decider[C, S, E, R],
    history: Chunk[E],
    state: S
)

object GivenContext:
  extension [C, S, E, R](context: GivenContext[C, S, E, R])
    /** Evaluates `command` against the folded state of this `GivenContext` and returns an immutable
      * `WhenResult`.
      */
    def when(command: C): WhenResult[S, E, R] =
      val outcome = context.decider.decide(command, context.state)
      val stateAfter = outcome match
        case Right(emitted) => context.decider.foldFrom(context.state, emitted)
        case Left(_)        => context.state
      val isTerminalAfter = context.decider.isTerminal(stateAfter)
      WhenResult(
        stateBefore = context.state,
        stateAfter = stateAfter,
        outcome = outcome,
        isTerminal = isTerminalAfter
      )
end GivenContext

/** Entry point for pure BDD Given-When-Then `Decider` specifications.
  *
  * Named `Given` to avoid Scala 3's reserved `given` keyword while keeping natural BDD phrasing:
  * `Given(decider, history).when(command).thenEvents(expected)`.
  */
object Given:
  /** Starts a pure Given-When-Then specification for `decider` by folding `history` from
    * `decider.initial`.
    */
  def apply[C, S, E, R](
      decider: Decider[C, S, E, R],
      history: Chunk[E]
  ): GivenContext[C, S, E, R] =
    new GivenContext(decider = decider, history = history, state = decider.fold(history))
end Given

/** Immutable result of evaluating a command against a `GivenContext`, exposing both inspectable
  * accessors and pure `then*` assertions returning
  * `Either[BddAssertionError, WhenResult[S, E, R]]`.
  */
final case class WhenResult[S, E, R] private[testing] (
    stateBefore: S,
    stateAfter: S,
    outcome: Either[R, Chunk[E]],
    isTerminal: Boolean
)

object WhenResult:
  extension [S, E, R](result: WhenResult[S, E, R])
    /** Returns `Maybe.Present(events)` when the command was accepted (including `Chunk.empty` for
      * an idempotent no-op), or `Maybe.empty` when rejected.
      */
    def emittedEvents: Maybe[Chunk[E]] = result.outcome match
      case Right(events) => Maybe.Present(events)
      case Left(_)       => Maybe.empty

    /** Returns `Maybe.Present(rejection)` when the command was rejected, or `Maybe.empty` when
      * accepted.
      */
    def rejection: Maybe[R] = result.outcome match
      case Left(rej) => Maybe.Present(rej)
      case Right(_)  => Maybe.empty

    /** Checks that the command was accepted and emitted events equal to `expected`.
      *
      * Returns `Right(result)` on match, `Left(BddAssertionError.EventsMismatch)` when different
      * events were emitted, or `Left(BddAssertionError.UnexpectedRejection)` when rejected.
      */
    def thenEvents(expected: Chunk[E]): Either[BddAssertionError, WhenResult[S, E, R]] =
      result.outcome match
        case Right(actual) =>
          if actual == expected then Right(result)
          else Left(BddAssertionError.EventsMismatch(expected.toString, actual.toString))
        case Left(actual) =>
          Left(BddAssertionError.UnexpectedRejection(expected.toString, actual.toString))

    /** Checks that the command succeeded as an accepted idempotent no-op (`Right(Chunk.empty)`).
      *
      * Returns `Right(result)` on no-op, `Left(BddAssertionError.UnexpectedEvents)` when non-empty
      * events were emitted, or `Left(BddAssertionError.UnexpectedRejection)` when rejected.
      */
    def thenNoEvents: Either[BddAssertionError, WhenResult[S, E, R]] =
      result.outcome match
        case Right(actual) =>
          if actual.isEmpty then Right(result)
          else Left(BddAssertionError.UnexpectedEvents(actual.toString))
        case Left(actual) =>
          Left(BddAssertionError.UnexpectedRejection(Chunk.empty.toString, actual.toString))

    /** Checks that the command was rejected with a domain rejection equal to `expected`.
      *
      * Returns `Right(result)` on match, `Left(BddAssertionError.RejectionMismatch)` when rejected
      * with a different value, or `Left(BddAssertionError.ExpectedRejection)` when accepted.
      */
    def thenRejected(expected: R): Either[BddAssertionError, WhenResult[S, E, R]] =
      result.outcome match
        case Left(actual) =>
          if actual == expected then Right(result)
          else Left(BddAssertionError.RejectionMismatch(expected.toString, actual.toString))
        case Right(actual) =>
          Left(BddAssertionError.ExpectedRejection(expected.toString, actual.toString))
end WhenResult
