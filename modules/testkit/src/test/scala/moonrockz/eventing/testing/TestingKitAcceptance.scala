package moonrockz.eventing.testing

import kyo.<
import kyo.Abort
import kyo.Chunk
import kyo.Result
import kyo.test.*
import moonrockz.eventing.Decider
import moonrockz.eventing.EventId
import moonrockz.eventing.Timestamp

class TestingKitAcceptance extends Test[Any]:
  private enum BankCommand:
    case Open(amount: Int)
    case Deposit(amount: Int)
    case Withdraw(amount: Int)
    case Close

  private enum BankEvent:
    case Opened(amount: Int)
    case Deposited(amount: Int)
    case Withdrawn(amount: Int)
    case Closed

  private enum BankState:
    case Empty
    case Open(balance: Int)
    case Closed(balance: Int)

  private enum BankRejection:
    case NotOpen
    case InsufficientFunds(balance: Int, requested: Int)

  private val bankDecider: Decider[BankCommand, BankState, BankEvent, BankRejection] =
    Decider(
      initial = BankState.Empty,
      decide = (cmd, state) =>
        (cmd, state) match
          case (BankCommand.Open(amt), BankState.Empty) =>
            Result.succeed(Chunk(BankEvent.Opened(amt)))
          case (BankCommand.Deposit(amt), BankState.Open(_)) =>
            Result.succeed(Chunk(BankEvent.Deposited(amt)))
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) if amt <= bal =>
            Result.succeed(Chunk(BankEvent.Withdrawn(amt)))
          case (BankCommand.Withdraw(amt), BankState.Open(bal)) =>
            Result.fail(BankRejection.InsufficientFunds(bal, amt))
          case (BankCommand.Close, BankState.Open(_))   => Result.succeed(Chunk(BankEvent.Closed))
          case (BankCommand.Close, BankState.Closed(_)) => Result.succeed(Chunk.empty)
          case _                                        => Result.fail(BankRejection.NotOpen),
      evolve = (state, evt) =>
        (state, evt) match
          case (_, BankEvent.Opened(amt))                  => BankState.Open(amt)
          case (BankState.Open(b), BankEvent.Deposited(a)) => BankState.Open(b + a)
          case (BankState.Open(b), BankEvent.Withdrawn(a)) => BankState.Open(b - a)
          case (BankState.Open(b), BankEvent.Closed)       => BankState.Closed(b)
          case (other, _)                                  => other,
      isTerminal = {
        case BankState.Closed(_) => true
        case _                   => false
      }
    )

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  "Pure BDD Given-When-Then Decider specification kit and deterministic test doubles" - {
    "then_events succeeds when emitted events match expected sequence" in {
      val whenRes = Given(bankDecider, Chunk(BankEvent.Opened(100))).when(BankCommand.Deposit(50))
      assert(whenRes.thenEvents(Chunk(BankEvent.Deposited(50))) == Result.Success(whenRes))
      assert(whenRes.stateBefore == BankState.Open(100))
      assert(whenRes.stateAfter == BankState.Open(150))
    }

    "then_no_events distinguishes accepted no-op from rejection and non-empty emits" in {
      val whenRes =
        Given(bankDecider, Chunk(BankEvent.Opened(100), BankEvent.Closed)).when(BankCommand.Close)
      assert(whenRes.thenNoEvents == Result.Success(whenRes))
      assert(whenRes.isTerminal)
    }

    "then_no_events fails on rejection and non-empty emits with diagnostic errors" in {
      val whenRes = Given(bankDecider, Chunk.empty).when(BankCommand.Close)
      assert(whenRes.thenNoEvents match
        case Result.Failure(BddAssertionError.UnexpectedRejection(_, _)) => true
        case _                                                           => false)
    }

    "then_rejected verifies exact typed domain rejection" in {
      val whenRes = Given(bankDecider, Chunk(BankEvent.Opened(100))).when(BankCommand.Withdraw(250))
      assert(
        whenRes.thenRejected(BankRejection.InsufficientFunds(100, 250)) == Result.Success(whenRes)
      )
      assert(whenRes.thenRejected(BankRejection.NotOpen) match
        case Result.Failure(BddAssertionError.RejectionMismatch(_, _)) => true
        case _                                                         => false)
    }

    "FakeClock advances only when explicitly stepped" in {
      val t1000 = mustTimestamp(1000L)
      val t2000 = mustTimestamp(2000L)
      for
        clock <- FakeClock.init(t1000)
        r1 <- clock.now
        r2 <- clock.clock.now
        adv <- Abort.run[FakeClockError](clock.advance(1000L))
        r3 <- clock.now
      yield
        assert(r1 == t1000)
        assert(r2 == t1000)
        assert(adv == Result.Success(t2000))
        assert(r3 == t2000)
    }

    "SequentialIdGenerator emits deterministic prefixed EventIds" in {
      for
        genRes <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init("bank"))
        gen <- genRes.fold[SequentialIdGenerator < Abort[Nothing]](
          g => g,
          e => Abort.panic(new AssertionError(e.toString)),
          c => Abort.panic(c)
        )
        idGen = gen.idGenerator
        i1 <- idGen.next
        i2 <- idGen.next
        i3 <- idGen.next
      yield
        assert(i1 == mustEventId("bank-1"))
        assert(i2 == mustEventId("bank-2"))
        assert(i3 == mustEventId("bank-3"))
    }
  }
end TestingKitAcceptance
