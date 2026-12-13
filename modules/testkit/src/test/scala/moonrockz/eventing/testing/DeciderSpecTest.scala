package moonrockz.eventing.testing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*
import moonrockz.eventing.Decider

class DeciderSpecTest extends Test[Any]:
  private enum Cmd:
    case Open(amount: Int)
    case Deposit(amount: Int)
    case DoubleDeposit(a: Int, b: Int)
    case Close

  private enum Evt:
    case Opened(amount: Int)
    case Deposited(amount: Int)
    case Closed

  private enum State:
    case Empty
    case Open(balance: Int)
    case Closed(balance: Int)

  private enum Rej:
    case NotOpen
    case InvalidAmount(amount: Int)

  private val decider: Decider[Cmd, State, Evt, Rej] = Decider(
    initial = State.Empty,
    decide = (cmd, st) =>
      (cmd, st) match
        case (Cmd.Open(a), State.Empty) if a > 0      => Result.succeed(Chunk(Evt.Opened(a)))
        case (Cmd.Open(a), State.Empty)               => Result.fail(Rej.InvalidAmount(a))
        case (Cmd.Deposit(a), State.Open(_)) if a > 0 => Result.succeed(Chunk(Evt.Deposited(a)))
        case (Cmd.Deposit(a), State.Open(_))          => Result.fail(Rej.InvalidAmount(a))
        case (Cmd.DoubleDeposit(a, b), State.Open(_)) =>
          Result.succeed(Chunk(Evt.Deposited(a), Evt.Deposited(b)))
        case (Cmd.Close, State.Open(_))   => Result.succeed(Chunk(Evt.Closed))
        case (Cmd.Close, State.Closed(_)) => Result.succeed(Chunk.empty)
        case _                            => Result.fail(Rej.NotOpen),
    evolve = (st, ev) =>
      (st, ev) match
        case (_, Evt.Opened(a))                => State.Open(a)
        case (State.Open(b), Evt.Deposited(a)) => State.Open(b + a)
        case (State.Open(b), Evt.Closed)       => State.Closed(b)
        case (other, _)                        => other,
    isTerminal = {
      case State.Closed(_) => true
      case _               => false
    }
  )

  "Given / WhenResult BDD specification kit" - {
    "verifies thenEvents with structural equality and fails on reordered events with expected/actual text" in {
      val ctx = Given(decider, Chunk(Evt.Opened(100)))
      assert(ctx.history == Chunk(Evt.Opened(100)))
      assert(ctx.state == State.Open(100))

      val res = ctx.when(Cmd.DoubleDeposit(10, 20))
      assert(res.stateBefore == State.Open(100))
      assert(res.stateAfter == State.Open(130))
      assert(!res.isTerminal)
      assert(res.emittedEvents == Maybe.Present(Chunk(Evt.Deposited(10), Evt.Deposited(20))))
      assert(res.rejection == Maybe.empty)

      // Separately constructed equal values match
      val expectedCopy = Chunk(Evt.Deposited(10), Evt.Deposited(20))
      assert(res.thenEvents(expectedCopy) == Result.Success(res))

      // Reordered events fail with EventsMismatch carrying both expected and actual
      val reordered = Chunk(Evt.Deposited(20), Evt.Deposited(10))
      res.thenEvents(reordered) match
        case Result.Failure(BddAssertionError.EventsMismatch(exp, act)) =>
          assert(exp.contains("Deposited(20)") && act.contains("Deposited(10)"))
        case other =>
          fail(s"expected EventsMismatch, got $other")

      // thenNoEvents fails with UnexpectedEvents; thenRejected fails with ExpectedRejection
      assert(res.thenNoEvents match
        case Result.Failure(BddAssertionError.UnexpectedEvents(act)) =>
          act.contains("Deposited(10)")
        case _ => false)
      assert(res.thenRejected(Rej.NotOpen) match
        case Result.Failure(BddAssertionError.ExpectedRejection(exp, act)) =>
          exp.contains("NotOpen") && act.contains("Deposited(10)")
        case _ => false)
    }

    "verifies thenNoEvents and thenRejected across all five BddAssertionError cases" in {
      val closedRes = Given(decider, Chunk(Evt.Opened(100), Evt.Closed)).when(Cmd.Close)
      assert(closedRes.thenNoEvents == Result.Success(closedRes))
      assert(closedRes.isTerminal)
      assert(closedRes.stateBefore == State.Closed(100))
      assert(closedRes.stateAfter == State.Closed(100))
      assert(closedRes.emittedEvents == Maybe.Present(Chunk.empty))

      val rejRes = Given(decider, Chunk(Evt.Opened(100))).when(Cmd.Deposit(-5))
      assert(rejRes.rejection == Maybe.Present(Rej.InvalidAmount(-5)))
      assert(rejRes.emittedEvents == Maybe.empty)
      assert(rejRes.stateAfter == rejRes.stateBefore)
      assert(rejRes.thenRejected(Rej.InvalidAmount(-5)) == Result.Success(rejRes))

      assert(rejRes.thenRejected(Rej.NotOpen) match
        case Result.Failure(BddAssertionError.RejectionMismatch(exp, act)) =>
          exp.contains("NotOpen") && act.contains("InvalidAmount(-5)")
        case _ => false)
      assert(rejRes.thenEvents(Chunk(Evt.Deposited(5))) match
        case Result.Failure(BddAssertionError.UnexpectedRejection(exp, act)) =>
          exp.contains("Deposited(5)") && act.contains("InvalidAmount(-5)")
        case _ => false)
      assert(rejRes.thenNoEvents match
        case Result.Failure(BddAssertionError.UnexpectedRejection(_, act)) =>
          act.contains("InvalidAmount(-5)")
        case _ => false)
    }
  }
end DeciderSpecTest
