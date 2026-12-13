package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*

class DeciderTest extends Test[Any]:
  private enum CounterCmd:
    case Increment(delta: Int)
    case Finish

  private enum CounterEvent:
    case Incremented(delta: Int)
    case Finished

  private enum CounterState:
    case Active(total: Int)
    case Done(total: Int)

  private enum CounterRejection:
    case NonPositiveDelta
    case AlreadyFinished

  private enum FlagCmd:
    case Activate
    case Deactivate

  private enum FlagEvent:
    case Activated
    case Deactivated

  private enum FlagState:
    case Inactive
    case Active

  private enum FlagRejection:
    case AlreadyActive

  private enum WrappedCmd:
    case Bump(delta: Int)
    case Stop

  private enum SharedEvent:
    case Counter(event: CounterEvent)
    case Unrelated(note: String)

  private enum WrappedRejection:
    case CounterFailed(rejection: CounterRejection)

  private val counterDecider: Decider[CounterCmd, CounterState, CounterEvent, CounterRejection] =
    Decider(
      initial = CounterState.Active(0),
      decide = (cmd, state) =>
        (cmd, state) match
          case (CounterCmd.Increment(delta), CounterState.Active(_)) =>
            if delta <= 0 then Result.fail(CounterRejection.NonPositiveDelta)
            else Result.succeed(Chunk(CounterEvent.Incremented(delta)))
          case (CounterCmd.Increment(_), CounterState.Done(_)) =>
            Result.fail(CounterRejection.AlreadyFinished)
          case (CounterCmd.Finish, CounterState.Active(_)) =>
            Result.succeed(Chunk(CounterEvent.Finished))
          case (CounterCmd.Finish, CounterState.Done(_)) =>
            Result.succeed(Chunk.empty),
      evolve = (state, event) =>
        (state, event) match
          case (CounterState.Active(total), CounterEvent.Incremented(delta)) =>
            CounterState.Active(total + delta)
          case (CounterState.Active(total), CounterEvent.Finished) =>
            CounterState.Done(total)
          case (CounterState.Done(total), CounterEvent.Incremented(delta)) =>
            CounterState.Done(total + delta)
          case (done @ CounterState.Done(_), CounterEvent.Finished) =>
            done,
      isTerminal = {
        case CounterState.Done(_)   => true
        case CounterState.Active(_) => false
      }
    )

  private val flagDecider: Decider[FlagCmd, FlagState, FlagEvent, FlagRejection] =
    Decider(
      initial = FlagState.Inactive,
      decide = (cmd, state) =>
        (cmd, state) match
          case (FlagCmd.Activate, FlagState.Inactive) => Result.succeed(Chunk(FlagEvent.Activated))
          case (FlagCmd.Activate, FlagState.Active)   => Result.fail(FlagRejection.AlreadyActive)
          case (FlagCmd.Deactivate, FlagState.Active) =>
            Result.succeed(Chunk(FlagEvent.Deactivated))
          case (FlagCmd.Deactivate, FlagState.Inactive) => Result.succeed(Chunk.empty),
      evolve = (_, event) =>
        event match
          case FlagEvent.Activated   => FlagState.Active
          case FlagEvent.Deactivated => FlagState.Inactive,
      isTerminal = {
        case FlagState.Active   => true
        case FlagState.Inactive => false
      }
    )

  "Decider" - {
    "folds deterministically, emits events, accepts idempotent no-op, and rejects invalid commands" in {
      val decider = counterDecider
      assert(decider.fold(Chunk.empty) == decider.initial)

      val xs = Chunk(CounterEvent.Incremented(2), CounterEvent.Incremented(3))
      val ys = Chunk(CounterEvent.Incremented(5))
      val combined = Chunk(
        CounterEvent.Incremented(2),
        CounterEvent.Incremented(3),
        CounterEvent.Incremented(5)
      )
      assert(decider.fold(combined) == decider.foldFrom(decider.fold(xs), ys))
      assert(decider.evolve(decider.initial, CounterEvent.Incremented(4)) == CounterState.Active(4))
      assert(
        decider.decideFrom(xs, CounterCmd.Increment(0)) ==
          Result.Failure(CounterRejection.NonPositiveDelta)
      )
      assert(
        decider.decideFrom(xs, CounterCmd.Increment(7)) ==
          Result.Success(Chunk(CounterEvent.Incremented(7)))
      )
      assert(!decider.isTerminal(decider.fold(xs)))

      val doneHistory = Chunk(CounterEvent.Incremented(2), CounterEvent.Finished)
      val doneState = decider.fold(doneHistory)
      assert(decider.isTerminal(doneState))
      assert(decider.decide(CounterCmd.Finish, doneState) == Result.Success(Chunk.empty))
      assert(decider.foldFrom(doneState, Chunk.empty) == doneState)
      assert(
        decider.decideFrom(doneHistory, CounterCmd.Increment(1)) == Result.Failure(
          CounterRejection.AlreadyFinished
        )
      )

      val defaultTerminalDecider = Decider[Int, Int, Int, String](
        initial = 0,
        decide = (_, _) => Result.succeed(Chunk.empty),
        evolve = (s, e) => s + e
      )
      assert(!defaultTerminalDecider.isTerminal(10))
    }

    "mapCommand, mapEvent, and mapRejection adapt inputs, events, and rejections" in {
      val adapted = counterDecider
        .mapCommand[WrappedCmd] {
          case WrappedCmd.Bump(n) => CounterCmd.Increment(n)
          case WrappedCmd.Stop    => CounterCmd.Finish
        }
        .mapEvent[SharedEvent](
          SharedEvent.Counter(_),
          {
            case SharedEvent.Counter(e)   => Maybe.Present(e)
            case SharedEvent.Unrelated(_) => Maybe.empty
          }
        )
        .mapRejection(WrappedRejection.CounterFailed(_))

      val history = Chunk(
        SharedEvent.Unrelated("noise-1"),
        SharedEvent.Counter(CounterEvent.Incremented(4)),
        SharedEvent.Unrelated("noise-2"),
        SharedEvent.Counter(CounterEvent.Incremented(6))
      )
      val state = adapted.fold(history)
      assert(state == CounterState.Active(10))
      assert(!adapted.isTerminal(state))
      assert(
        adapted.decideFrom(history, WrappedCmd.Bump(5)) == Result.Success(
          Chunk(SharedEvent.Counter(CounterEvent.Incremented(5)))
        )
      )
      assert(
        adapted.decideFrom(history, WrappedCmd.Bump(0)) == Result.Failure(
          WrappedRejection.CounterFailed(CounterRejection.NonPositiveDelta)
        )
      )

      val closed = adapted.foldFrom(state, Chunk(SharedEvent.Counter(CounterEvent.Finished)))
      assert(adapted.isTerminal(closed))
      assert(adapted.decide(WrappedCmd.Stop, closed) == Result.Success(Chunk.empty))
      assert(
        adapted.decide(WrappedCmd.Bump(1), closed) == Result.Failure(
          WrappedRejection.CounterFailed(CounterRejection.AlreadyFinished)
        )
      )
    }

    "combine routes commands on both branches, isolates state slices, preserves no-ops, and conjoins terminal checks" in {
      val product = counterDecider.combine(flagDecider)
      assert(product.initial == (CounterState.Active(0), FlagState.Inactive))
      assert(!product.isTerminal(product.initial))

      val history: Chunk[Either[CounterEvent, FlagEvent]] = Chunk(
        Left(CounterEvent.Incremented(10)),
        Right(FlagEvent.Activated),
        Left(CounterEvent.Incremented(5))
      )
      val state = product.fold(history)
      assert(state == (CounterState.Active(15), FlagState.Active))
      assert(!product.isTerminal(state))

      assert(
        product.decide(Left(CounterCmd.Increment(3)), state) == Result.Success(
          Chunk(Left(CounterEvent.Incremented(3)))
        )
      )
      assert(
        product.decide(Left(CounterCmd.Increment(-1)), state) == Result.Failure(
          Left(CounterRejection.NonPositiveDelta)
        )
      )

      assert(
        product.decide(Right(FlagCmd.Activate), state) ==
          Result.Failure(Right(FlagRejection.AlreadyActive))
      )
      assert(
        product.decide(Right(FlagCmd.Deactivate), state) == Result.Success(
          Chunk(Right(FlagEvent.Deactivated))
        )
      )
      assert(
        product.decide(Right(FlagCmd.Deactivate), product.initial) == Result.Success(Chunk.empty)
      )

      val bothTerminal = product.foldFrom(state, Chunk(Left(CounterEvent.Finished)))
      assert(bothTerminal == (CounterState.Done(15), FlagState.Active))
      assert(product.isTerminal(bothTerminal))
      assert(product.decide(Left(CounterCmd.Finish), bothTerminal) == Result.Success(Chunk.empty))

      val leftOnlyTerminal = product.foldFrom(bothTerminal, Chunk(Right(FlagEvent.Deactivated)))
      assert(!product.isTerminal(leftOnlyTerminal))
    }
  }
end DeciderTest
