package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.test.*
import kyo.test.prop.*

class DeciderViewReactorLaws extends PropertyTest[Any]:
  private enum LawAccountCmd:
    case Open(amount: Int)
    case Deposit(amount: Int)
    case Withdraw(amount: Int)
    case Close

  private enum LawAccountEvent:
    case Opened(amount: Int)
    case Deposited(amount: Int)
    case Withdrawn(amount: Int)
    case Closed

  private enum LawAccountState:
    case Unopened
    case Open(balance: Int, ops: Int)
    case Closed(finalBalance: Int, ops: Int)

  private enum LawAccountRejection:
    case AlreadyOpened
    case NotOpen
    case AlreadyClosed
    case NonPositiveAmount
    case InsufficientFunds

  private enum LawTagCmd:
    case AddTag(code: Int)
    case Seal

  private enum LawTagEvent:
    case TagAdded(code: Int)
    case Sealed

  private enum LawTagState:
    case Open(checksum: Int)
    case Sealed(checksum: Int)

  private enum LawTagRejection:
    case TagAlreadySealed

  private enum OuterEvent:
    case Account(event: LawAccountEvent)
    case Noise(code: Int)

  private enum DeepOuterEvent:
    case Wrapped(outer: OuterEvent)
    case Heartbeat

  private val lawAccountDecider
      : Decider[LawAccountCmd, LawAccountState, LawAccountEvent, LawAccountRejection] =
    Decider(
      initial = LawAccountState.Unopened,
      decide = (cmd, state) =>
        (cmd, state) match
          case (LawAccountCmd.Open(amount), LawAccountState.Unopened) =>
            if amount < 0 then Result.fail(LawAccountRejection.NonPositiveAmount)
            else Result.succeed(Chunk(LawAccountEvent.Opened(amount)))
          case (LawAccountCmd.Open(_), LawAccountState.Open(_, _)) =>
            Result.fail(LawAccountRejection.AlreadyOpened)
          case (LawAccountCmd.Open(_), LawAccountState.Closed(_, _)) =>
            Result.fail(LawAccountRejection.AlreadyClosed)
          case (LawAccountCmd.Deposit(amount), LawAccountState.Open(_, _)) =>
            if amount <= 0 then Result.fail(LawAccountRejection.NonPositiveAmount)
            else Result.succeed(Chunk(LawAccountEvent.Deposited(amount)))
          case (LawAccountCmd.Deposit(_), LawAccountState.Unopened) =>
            Result.fail(LawAccountRejection.NotOpen)
          case (LawAccountCmd.Deposit(_), LawAccountState.Closed(_, _)) =>
            Result.fail(LawAccountRejection.AlreadyClosed)
          case (LawAccountCmd.Withdraw(amount), LawAccountState.Open(balance, _)) =>
            if amount <= 0 then Result.fail(LawAccountRejection.NonPositiveAmount)
            else if amount > balance then Result.fail(LawAccountRejection.InsufficientFunds)
            else Result.succeed(Chunk(LawAccountEvent.Withdrawn(amount)))
          case (LawAccountCmd.Withdraw(_), LawAccountState.Unopened) =>
            Result.fail(LawAccountRejection.NotOpen)
          case (LawAccountCmd.Withdraw(_), LawAccountState.Closed(_, _)) =>
            Result.fail(LawAccountRejection.AlreadyClosed)
          case (LawAccountCmd.Close, LawAccountState.Unopened) =>
            Result.fail(LawAccountRejection.NotOpen)
          case (LawAccountCmd.Close, LawAccountState.Open(_, _)) =>
            Result.succeed(Chunk(LawAccountEvent.Closed))
          case (LawAccountCmd.Close, LawAccountState.Closed(_, _)) =>
            Result.succeed(Chunk.empty),
      evolve = (state, event) =>
        (state, event) match
          case (LawAccountState.Unopened, LawAccountEvent.Opened(amount)) =>
            LawAccountState.Open(balance = amount, ops = 1)
          case (LawAccountState.Open(balance, ops), LawAccountEvent.Deposited(amount)) =>
            LawAccountState.Open(balance = balance + amount, ops = ops + 1)
          case (LawAccountState.Open(balance, ops), LawAccountEvent.Withdrawn(amount)) =>
            LawAccountState.Open(balance = balance - amount, ops = ops + 1)
          case (LawAccountState.Open(balance, ops), LawAccountEvent.Closed) =>
            LawAccountState.Closed(finalBalance = balance, ops = ops + 1)
          case (other, _) =>
            other,
      isTerminal = {
        case LawAccountState.Closed(_, _)                          => true
        case LawAccountState.Unopened | LawAccountState.Open(_, _) => false
      }
    )

  private val lawTagDecider: Decider[LawTagCmd, LawTagState, LawTagEvent, LawTagRejection] =
    Decider(
      initial = LawTagState.Open(1),
      decide = (cmd, state) =>
        (cmd, state) match
          case (LawTagCmd.AddTag(code), LawTagState.Open(_)) =>
            Result.succeed(Chunk(LawTagEvent.TagAdded(code)))
          case (LawTagCmd.AddTag(_), LawTagState.Sealed(_)) =>
            Result.fail(LawTagRejection.TagAlreadySealed)
          case (LawTagCmd.Seal, LawTagState.Open(_)) =>
            Result.succeed(Chunk(LawTagEvent.Sealed))
          case (LawTagCmd.Seal, LawTagState.Sealed(_)) =>
            Result.succeed(Chunk.empty),
      evolve = (state, event) =>
        (state, event) match
          case (LawTagState.Open(checksum), LawTagEvent.TagAdded(code)) =>
            LawTagState.Open((checksum * 31 + code) % 100_000)
          case (LawTagState.Open(checksum), LawTagEvent.Sealed) =>
            LawTagState.Sealed(checksum)
          case (LawTagState.Sealed(checksum), LawTagEvent.TagAdded(code)) =>
            LawTagState.Sealed((checksum * 31 + code) % 100_000)
          case (sealedState @ LawTagState.Sealed(_), LawTagEvent.Sealed) =>
            sealedState,
      isTerminal = {
        case LawTagState.Sealed(_) => true
        case LawTagState.Open(_)   => false
      }
    )

  private val lawBalanceView: View[Int, LawAccountEvent] =
    View(
      initial = 0,
      evolve = (balance, event) =>
        event match
          case LawAccountEvent.Opened(amount)    => amount
          case LawAccountEvent.Deposited(amount) => balance + amount
          case LawAccountEvent.Withdrawn(amount) => balance - amount
          case LawAccountEvent.Closed            => balance
    )

  private val lawOrderHashView: View[Int, LawAccountEvent] =
    View(
      initial = 7,
      evolve = (hash, event) =>
        val code = event match
          case LawAccountEvent.Opened(n)    => 1 + (n % 97)
          case LawAccountEvent.Deposited(n) => 2 + (n % 97)
          case LawAccountEvent.Withdrawn(n) => 3 + (n % 97)
          case LawAccountEvent.Closed       => 4
        (hash * 37 + code) % 100_003
    )

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val genAccountEvent: Gen[LawAccountEvent] =
    Gen.frequency(
      1 -> genIntRange(1, 500).map(LawAccountEvent.Opened(_)),
      1 -> genIntRange(1, 500).map(LawAccountEvent.Deposited(_)),
      1 -> genIntRange(1, 500).map(LawAccountEvent.Withdrawn(_)),
      1 -> Gen.const(LawAccountEvent.Closed)
    )

  private val genAccountCmd: Gen[LawAccountCmd] =
    Gen.frequency(
      1 -> genIntRange(-100, 499).map(LawAccountCmd.Open(_)),
      1 -> genIntRange(-100, 499).map(LawAccountCmd.Deposit(_)),
      1 -> genIntRange(-100, 499).map(LawAccountCmd.Withdraw(_)),
      1 -> Gen.const(LawAccountCmd.Close)
    )

  private val genTagEvent: Gen[LawTagEvent] =
    Gen.frequency(
      3 -> genIntRange(1, 100).map(LawTagEvent.TagAdded(_)),
      1 -> Gen.const(LawTagEvent.Sealed)
    )

  private val genTagCmd: Gen[LawTagCmd] =
    Gen.frequency(
      2 -> genIntRange(1, 100).map(LawTagCmd.AddTag(_)),
      1 -> Gen.const(LawTagCmd.Seal)
    )

  private val genOuterEvent: Gen[OuterEvent] =
    Gen.frequency(
      2 -> genAccountEvent.map(OuterEvent.Account(_)),
      1 -> genIntRange(0, 49).map(OuterEvent.Noise(_))
    )

  private val genDeepOuterEvent: Gen[DeepOuterEvent] =
    Gen.frequency(
      3 -> genOuterEvent.map(DeepOuterEvent.Wrapped(_)),
      1 -> Gen.const(DeepOuterEvent.Heartbeat)
    )

  private def genChunkUpTo[A](maxLen: Int, gen: Gen[A]): Gen[Chunk[A]] =
    genIntRange(0, maxLen).flatMap(n => Gen.listOfN(n, gen))

  private val genCombinedEvent: Gen[Either[LawAccountEvent, LawTagEvent]] =
    Gen.frequency(
      1 -> genAccountEvent.map(Left(_)),
      1 -> genTagEvent.map(Right(_))
    )

  private val genCombinedCmd: Gen[Either[LawAccountCmd, LawTagCmd]] =
    Gen.frequency(
      1 -> genAccountCmd.map(Left(_)),
      1 -> genTagCmd.map(Right(_))
    )

  private val projectOuter: OuterEvent => Maybe[LawAccountEvent] = {
    case OuterEvent.Account(e) => Maybe.Present(e)
    case OuterEvent.Noise(_)   => Maybe.empty
  }

  private val projectDeep: DeepOuterEvent => Maybe[OuterEvent] = {
    case DeepOuterEvent.Wrapped(outer) => Maybe.Present(outer)
    case DeepOuterEvent.Heartbeat      => Maybe.empty
  }

  "DeciderViewReactorLaws" - {
    "Decider fold empty identity, associativity, decideFrom equivalence, and no-op invariance" - {
      forAll(
        genChunkUpTo(16, genAccountEvent),
        genChunkUpTo(16, genAccountEvent),
        genAccountCmd
      ) { (xs, ys, cmd) =>
        val decider = lawAccountDecider
        val both = xs.concat(ys)
        val foldedXs = decider.fold(xs)
        val foldedBoth = decider.fold(both)
        val decision = decider.decideFrom(both, cmd)

        val noOpInvariant = decision match
          case Result.Success(emitted) if emitted.isEmpty =>
            decider.foldFrom(foldedBoth, emitted) == foldedBoth
          case _ => true

        assert(
          decider.fold(Chunk.empty) == decider.initial &&
            decider.foldFrom(foldedXs, Chunk.empty) == foldedXs &&
            foldedBoth == decider.foldFrom(foldedXs, ys) &&
            decision == decider.decide(cmd, foldedBoth) &&
            noOpInvariant
        )
      }
    }

    "Decider mapCommand, mapEvent, and mapRejection satisfy functor identity and composition" - {
      val decider = lawAccountDecider
      val idCmd = decider.mapCommand[LawAccountCmd](identity)
      val idEvent = decider.mapEvent[LawAccountEvent](identity, e => Maybe.Present(e))
      val idRej = decider.mapRejection[LawAccountRejection](identity)

      val fCmd: Int => LawAccountCmd = LawAccountCmd.Deposit(_)
      val gCmd: Int => Int = _ + 1
      val composedCmdChain = decider.mapCommand(fCmd).mapCommand(gCmd)
      val composedCmdDirect = decider.mapCommand[Int](n => fCmd(gCmd(n)))

      val composedEventChain = decider
        .mapEvent[OuterEvent](OuterEvent.Account(_), projectOuter)
        .mapEvent[DeepOuterEvent](DeepOuterEvent.Wrapped(_), projectDeep)
      val composedEventDirect = decider.mapEvent[DeepOuterEvent](
        e => DeepOuterEvent.Wrapped(OuterEvent.Account(e)),
        deep => projectDeep(deep).flatMap(projectOuter)
      )

      val fRej: LawAccountRejection => Int = {
        case LawAccountRejection.AlreadyOpened     => 1
        case LawAccountRejection.NotOpen           => 2
        case LawAccountRejection.AlreadyClosed     => 3
        case LawAccountRejection.NonPositiveAmount => 4
        case LawAccountRejection.InsufficientFunds => 5
      }
      val gRej: Int => Int = _ * 10
      val composedRejChain = decider.mapRejection(fRej).mapRejection(gRej)
      val composedRejDirect = decider.mapRejection[Int](r => gRej(fRej(r)))

      forAll(genChunkUpTo(18, genDeepOuterEvent), genAccountCmd) { (deepEvents, cmd) =>
        val plain = deepEvents.flatMap(deep =>
          projectDeep(deep).flatMap(projectOuter).fold(Chunk.empty[LawAccountEvent])(Chunk(_))
        )
        val baseState = decider.fold(plain)
        val baseDecision = decider.decideFrom(plain, cmd)
        val sampleInt = cmd match
          case LawAccountCmd.Open(n)     => n
          case LawAccountCmd.Deposit(n)  => n
          case LawAccountCmd.Withdraw(n) => n
          case LawAccountCmd.Close       => 0

        val chainState = composedEventChain.fold(deepEvents)
        val directState = composedEventDirect.fold(deepEvents)

        assert(
          idCmd.fold(plain) == baseState &&
            idCmd.decideFrom(plain, cmd) == baseDecision &&
            idCmd.isTerminal(baseState) == decider.isTerminal(baseState) &&
            idEvent.fold(plain) == baseState &&
            idEvent.decideFrom(plain, cmd) == baseDecision &&
            idEvent.isTerminal(baseState) == decider.isTerminal(baseState) &&
            idRej.fold(plain) == baseState &&
            idRej.decideFrom(plain, cmd) == baseDecision &&
            idRej.isTerminal(baseState) == decider.isTerminal(baseState) &&
            composedCmdChain.decideFrom(plain, sampleInt) == composedCmdDirect.decideFrom(
              plain,
              sampleInt
            ) &&
            chainState == directState &&
            chainState == baseState &&
            composedEventChain.decideFrom(deepEvents, cmd) == composedEventDirect.decideFrom(
              deepEvents,
              cmd
            ) &&
            composedEventChain.evolve(baseState, DeepOuterEvent.Heartbeat) == baseState &&
            composedEventChain.evolve(
              baseState,
              DeepOuterEvent.Wrapped(OuterEvent.Noise(9))
            ) == baseState &&
            composedRejChain.decideFrom(plain, cmd) == composedRejDirect.decideFrom(plain, cmd)
        )
      }
    }

    "Decider combine satisfies product state, command routing, and terminal conjunction" - {
      val left = lawAccountDecider
      val right = lawTagDecider
      val combined = left.combine(right)

      forAll(genChunkUpTo(20, genCombinedEvent), genCombinedCmd) { (interleaved, cmd) =>
        val leftEvents = interleaved.flatMap {
          case Left(e)  => Chunk(e)
          case Right(_) => Chunk.empty
        }
        val rightEvents = interleaved.flatMap {
          case Left(_)  => Chunk.empty
          case Right(e) => Chunk(e)
        }
        val expectedLeftState = left.fold(leftEvents)
        val expectedRightState = right.fold(rightEvents)
        val productState = combined.fold(interleaved)
        val expectedDecision = cmd match
          case Left(c1) =>
            left.decide(c1, expectedLeftState).mapFailure(Left(_)).map(_.map(Left(_)))
          case Right(c2) =>
            right.decide(c2, expectedRightState).mapFailure(Right(_)).map(_.map(Right(_)))

        assert(
          productState == (expectedLeftState, expectedRightState) &&
            combined.isTerminal(productState) == (
              left.isTerminal(expectedLeftState) && right.isTerminal(expectedRightState)
            ) &&
            combined.decideFrom(interleaved, cmd) == expectedDecision
        )
      }
    }

    "View fold identity, associativity, mapEvent functor laws, and combine product equivalence" - {
      val combined = lawBalanceView.combine(lawOrderHashView)
      val idView = lawOrderHashView.mapEvent[LawAccountEvent](e => Maybe.Present(e))
      val mappedChain = lawOrderHashView.mapEvent(projectOuter).mapEvent(projectDeep)
      val mappedDirect =
        lawOrderHashView.mapEvent[DeepOuterEvent](deep => projectDeep(deep).flatMap(projectOuter))

      forAll(
        genChunkUpTo(16, genAccountEvent),
        genChunkUpTo(16, genAccountEvent),
        genChunkUpTo(18, genDeepOuterEvent)
      ) { (xs, ys, deepEvents) =>
        val both = xs.concat(ys)
        val hashXs = lawOrderHashView.fold(xs)
        val hashBoth = lawOrderHashView.fold(both)
        val plain = deepEvents.flatMap(deep =>
          projectDeep(deep).flatMap(projectOuter).fold(Chunk.empty[LawAccountEvent])(Chunk(_))
        )

        assert(
          lawOrderHashView.fold(Chunk.empty) == lawOrderHashView.initial &&
            lawOrderHashView.foldFrom(hashXs, Chunk.empty) == hashXs &&
            hashBoth == lawOrderHashView.foldFrom(hashXs, ys) &&
            idView.fold(both) == hashBoth &&
            combined.fold(both) == (lawBalanceView.fold(both), hashBoth) &&
            mappedChain.fold(deepEvents) == mappedDirect.fold(deepEvents) &&
            mappedChain.fold(deepEvents) == lawOrderHashView.fold(plain)
        )
      }
    }

    "Reactors form a monoid and satisfy mapEvent and mapCommand functor laws" - {
      val r1 = Reactor[LawAccountEvent, Int] {
        case LawAccountEvent.Opened(n)    => Chunk(n)
        case LawAccountEvent.Deposited(n) => if n > 100 then Chunk(n, n + 1) else Chunk.empty
        case LawAccountEvent.Withdrawn(_) => Chunk.empty
        case LawAccountEvent.Closed       => Chunk(-1)
      }
      val r2 = Reactor[LawAccountEvent, Int] {
        case LawAccountEvent.Withdrawn(n)                             => Chunk(n * 2)
        case LawAccountEvent.Closed                                   => Chunk(-2, -3)
        case LawAccountEvent.Opened(_) | LawAccountEvent.Deposited(_) => Chunk.empty
      }
      val r3 = Reactor[LawAccountEvent, Int] {
        case LawAccountEvent.Opened(n)                             => Chunk(n + 10)
        case LawAccountEvent.Deposited(_)                          => Chunk(99)
        case LawAccountEvent.Withdrawn(_) | LawAccountEvent.Closed => Chunk.empty
      }
      val empty = Reactor.empty[LawAccountEvent, Int]
      val idEvent = r1.mapEvent[LawAccountEvent](e => Maybe.Present(e))
      val idCmd = r1.mapCommand[Int](identity)
      val fCmd: Int => Int = _ + 5
      val gCmd: Int => Int = _ * 3
      val cmdChain = r1.mapCommand(fCmd).mapCommand(gCmd)
      val cmdDirect = r1.mapCommand[Int](c => gCmd(fCmd(c)))
      val evChain = r1.mapEvent(projectOuter).mapEvent(projectDeep)
      val evDirect = r1.mapEvent[DeepOuterEvent](deep => projectDeep(deep).flatMap(projectOuter))

      forAll(genChunkUpTo(16, genDeepOuterEvent)) { deepEvents =>
        val allHold = deepEvents.forall { deep =>
          val outerCheck = evChain.react(deep) == evDirect.react(deep)
          val innerCheck =
            projectDeep(deep).flatMap(projectOuter).fold(evChain.react(deep) == Chunk.empty) { ev =>
              val c1 = r1.react(ev)
              val c2 = r2.react(ev)
              evChain.react(deep) == c1 &&
              empty.combine(r1).react(ev) == c1 &&
              r1.combine(empty).react(ev) == c1 &&
              r1.combine(r2).react(ev) == c1.concat(c2) &&
              r1.combine(r2).combine(r3).react(ev) == r1.combine(r2.combine(r3)).react(ev) &&
              idEvent.react(ev) == c1 &&
              idCmd.react(ev) == c1 &&
              cmdChain.react(ev) == cmdDirect.react(ev)
            }
          outerCheck && innerCheck
        }
        assert(allHold)
      }
    }
  }
end DeciderViewReactorLaws
