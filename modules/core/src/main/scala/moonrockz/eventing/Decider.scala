package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result

/** Pure decision function that evaluates a command against a state.
  *
  * Returns one of three outcomes:
  *   - `Result.Success(events)` with a non-empty `Chunk` when the command is accepted and emits
  *     events;
  *   - `Result.Success(Chunk.empty)` when the command is an accepted idempotent no-op;
  *   - `Result.Failure(rejection)` when the command breaks a domain rule.
  */
type Decide[C, S, E, R] = (C, S) => Result[R, Chunk[E]]

/** Pure state transition function that applies one event to a state to give the next state. */
type Evolve[S, E] = (S, E) => S

/** Pure functional Decider that models command decisions and state evolution without I/O.
  *
  * `decide` returns one of three outcomes: `Result.Success(events)` with a non-empty `Chunk` for an
  * accepted command that emits events, `Result.Success(Chunk.empty)` for an accepted idempotent
  * no-op, or `Result.Failure(rejection)` for a domain rejection.
  *
  * `isTerminal` defaults to `false` for every state when omitted.
  */
final case class Decider[C, S, E, R](
    initial: S,
    decide: Decide[C, S, E, R],
    evolve: Evolve[S, E],
    isTerminal: S => Boolean = (_: S) => false
)

object Decider:
  extension [C, S, E, R](decider: Decider[C, S, E, R])
    /** Folds an ordered sequence of events from left to right starting from `state`. */
    def foldFrom(state: S, events: Chunk[E]): S =
      events.foldLeft(state)(decider.evolve)

    /** Folds an ordered sequence of events from left to right starting from `decider.initial`. */
    def fold(events: Chunk[E]): S =
      decider.foldFrom(decider.initial, events)

    /** Folds `events` from `decider.initial` and evaluates `command` against the resulting state.
      */
    def decideFrom(events: Chunk[E], command: C): Result[R, Chunk[E]] =
      decider.decide(command, decider.fold(events))

    /** Adapts the command type of this `Decider` contravariantly with `f`. */
    def mapCommand[C2](f: C2 => C): Decider[C2, S, E, R] =
      Decider(
        initial = decider.initial,
        decide = (command, state) => decider.decide(f(command), state),
        evolve = decider.evolve,
        isTerminal = decider.isTerminal
      )

    /** Adapts the event type of this `Decider` using `toOuter` and `fromOuter`.
      *
      * `toOuter` lifts emitted events into `E2`. `fromOuter` extracts events of type `E` from `E2`;
      * when `fromOuter` returns `Maybe.empty`, `evolve` leaves the state unchanged.
      */
    def mapEvent[E2](toOuter: E => E2, fromOuter: E2 => Maybe[E]): Decider[C, S, E2, R] =
      Decider(
        initial = decider.initial,
        decide = (command, state) => decider.decide(command, state).map(_.map(toOuter)),
        evolve = (state, outerEvent) =>
          fromOuter(outerEvent).fold(state)(innerEvent => decider.evolve(state, innerEvent)),
        isTerminal = decider.isTerminal
      )

    /** Adapts the domain rejection type of this `Decider` covariantly with `f`. */
    def mapRejection[R2](f: R => R2): Decider[C, S, E, R2] =
      Decider(
        initial = decider.initial,
        decide = (command, state) => decider.decide(command, state).mapFailure(f),
        evolve = decider.evolve,
        isTerminal = decider.isTerminal
      )

    /** Composes two independent `Decider` values into one product `Decider`.
      *
      * A `Left` command decides only against the left state and tags emitted events or rejections
      * with `Left`; a `Right` command does the same for `other` with `Right`. A `Left` event
      * evolves only the left state and a `Right` event evolves only the right state. `isTerminal`
      * returns `true` only when both states are terminal.
      */
    def combine[C2, S2, E2, R2](
        other: Decider[C2, S2, E2, R2]
    ): Decider[Either[C, C2], (S, S2), Either[E, E2], Either[R, R2]] =
      Decider(
        initial = (decider.initial, other.initial),
        decide = (command, state) =>
          val (leftState, rightState) = state
          command match
            case Left(leftCmd) =>
              decider
                .decide(leftCmd, leftState)
                .mapFailure(Left(_))
                .map(_.map(Left(_)))
            case Right(rightCmd) =>
              other
                .decide(rightCmd, rightState)
                .mapFailure(Right(_))
                .map(_.map(Right(_)))
        ,
        evolve = (state, event) =>
          val (leftState, rightState) = state
          event match
            case Left(leftEvent)   => (decider.evolve(leftState, leftEvent), rightState)
            case Right(rightEvent) => (leftState, other.evolve(rightState, rightEvent))
        ,
        isTerminal = state =>
          val (leftState, rightState) = state
          decider.isTerminal(leftState) && other.isTerminal(rightState)
      )
end Decider
