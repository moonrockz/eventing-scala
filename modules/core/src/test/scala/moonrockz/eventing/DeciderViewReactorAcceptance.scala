package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.test.*

class DeciderViewReactorAcceptance extends Test[Any]:
  private enum BankCmd:
    case OpenAccount(openingBalance: Int)
    case Deposit(amount: Int)
    case Withdraw(amount: Int)
    case CloseAccount

  private enum BankEvent:
    case AccountOpened(openingBalance: Int)
    case MoneyDeposited(amount: Int)
    case MoneyWithdrawn(amount: Int)
    case AccountClosed

  private enum BankState:
    case NotOpened
    case Open(balance: Int)
    case Closed(finalBalance: Int)

  private enum BankRejection:
    case AccountAlreadyOpen
    case AccountNotOpen
    case AccountAlreadyClosed
    case NonPositiveAmount
    case InsufficientFunds

  private enum PolicyCmd:
    case EnableAlerts
    case FreezePolicy

  private enum PolicyEvent:
    case AlertsEnabled
    case PolicyFrozen

  private enum PolicyState:
    case Unfrozen(alertsEnabled: Boolean)
    case Frozen(alertsEnabled: Boolean)

  private enum PolicyRejection:
    case PolicyAlreadyFrozen

  private enum FollowUpCmd:
    case SendLowBalanceAlert(amount: Int)
    case RecordAuditEntry(entry: String)

  private val bankAccountDecider: Decider[BankCmd, BankState, BankEvent, BankRejection] =
    Decider(
      initial = BankState.NotOpened,
      decide = (cmd, state) =>
        (cmd, state) match
          case (BankCmd.OpenAccount(openingBalance), BankState.NotOpened) =>
            if openingBalance < 0 then Left(BankRejection.NonPositiveAmount)
            else Right(Chunk(BankEvent.AccountOpened(openingBalance)))
          case (BankCmd.OpenAccount(_), BankState.Open(_)) =>
            Left(BankRejection.AccountAlreadyOpen)
          case (BankCmd.OpenAccount(_), BankState.Closed(_)) =>
            Left(BankRejection.AccountAlreadyClosed)
          case (BankCmd.Deposit(amount), BankState.Open(_)) =>
            if amount <= 0 then Left(BankRejection.NonPositiveAmount)
            else Right(Chunk(BankEvent.MoneyDeposited(amount)))
          case (BankCmd.Deposit(_), BankState.NotOpened) =>
            Left(BankRejection.AccountNotOpen)
          case (BankCmd.Deposit(_), BankState.Closed(_)) =>
            Left(BankRejection.AccountAlreadyClosed)
          case (BankCmd.Withdraw(amount), BankState.Open(balance)) =>
            if amount <= 0 then Left(BankRejection.NonPositiveAmount)
            else if amount > balance then Left(BankRejection.InsufficientFunds)
            else Right(Chunk(BankEvent.MoneyWithdrawn(amount)))
          case (BankCmd.Withdraw(_), BankState.NotOpened) =>
            Left(BankRejection.AccountNotOpen)
          case (BankCmd.Withdraw(_), BankState.Closed(_)) =>
            Left(BankRejection.AccountAlreadyClosed)
          case (BankCmd.CloseAccount, BankState.NotOpened) =>
            Left(BankRejection.AccountNotOpen)
          case (BankCmd.CloseAccount, BankState.Open(_)) =>
            Right(Chunk(BankEvent.AccountClosed))
          case (BankCmd.CloseAccount, BankState.Closed(_)) =>
            Right(Chunk.empty),
      evolve = (state, event) =>
        (state, event) match
          case (BankState.NotOpened, BankEvent.AccountOpened(openingBalance)) =>
            BankState.Open(openingBalance)
          case (BankState.Open(balance), BankEvent.MoneyDeposited(amount)) =>
            BankState.Open(balance + amount)
          case (BankState.Open(balance), BankEvent.MoneyWithdrawn(amount)) =>
            BankState.Open(balance - amount)
          case (BankState.Open(balance), BankEvent.AccountClosed) =>
            BankState.Closed(balance)
          case (other, _) =>
            other,
      isTerminal = {
        case BankState.Closed(_)                     => true
        case BankState.NotOpened | BankState.Open(_) => false
      }
    )

  private val policyDecider: Decider[PolicyCmd, PolicyState, PolicyEvent, PolicyRejection] =
    Decider(
      initial = PolicyState.Unfrozen(alertsEnabled = false),
      decide = (cmd, state) =>
        (cmd, state) match
          case (PolicyCmd.EnableAlerts, PolicyState.Unfrozen(true)) =>
            Right(Chunk.empty)
          case (PolicyCmd.EnableAlerts, PolicyState.Unfrozen(false)) =>
            Right(Chunk(PolicyEvent.AlertsEnabled))
          case (PolicyCmd.EnableAlerts, PolicyState.Frozen(_)) =>
            Left(PolicyRejection.PolicyAlreadyFrozen)
          case (PolicyCmd.FreezePolicy, PolicyState.Unfrozen(_)) =>
            Right(Chunk(PolicyEvent.PolicyFrozen))
          case (PolicyCmd.FreezePolicy, PolicyState.Frozen(_)) =>
            Right(Chunk.empty),
      evolve = (state, event) =>
        (state, event) match
          case (PolicyState.Unfrozen(_), PolicyEvent.AlertsEnabled) =>
            PolicyState.Unfrozen(alertsEnabled = true)
          case (PolicyState.Unfrozen(alerts), PolicyEvent.PolicyFrozen) =>
            PolicyState.Frozen(alerts)
          case (frozen @ PolicyState.Frozen(_), _) =>
            frozen,
      isTerminal = {
        case PolicyState.Frozen(_)   => true
        case PolicyState.Unfrozen(_) => false
      }
    )

  private val balanceView: View[Int, BankEvent] =
    View(
      initial = 0,
      evolve = (balance, event) =>
        event match
          case BankEvent.AccountOpened(opening) => opening
          case BankEvent.MoneyDeposited(amount) => balance + amount
          case BankEvent.MoneyWithdrawn(amount) => balance - amount
          case BankEvent.AccountClosed          => balance
    )

  private val statementView: View[String, BankEvent] =
    View(
      initial = "",
      evolve = (log, event) =>
        val entry = event match
          case BankEvent.AccountOpened(opening) => s"open:$opening"
          case BankEvent.MoneyDeposited(amount) => s"dep:$amount"
          case BankEvent.MoneyWithdrawn(amount) => s"wdr:$amount"
          case BankEvent.AccountClosed          => "close"
        if log.isEmpty then entry else s"$log->$entry"
    )

  private val lowBalanceReactor: Reactor[BankEvent, FollowUpCmd] =
    Reactor {
      case BankEvent.MoneyWithdrawn(amount) =>
        if amount >= 100 then Chunk(FollowUpCmd.SendLowBalanceAlert(amount))
        else Chunk.empty
      case BankEvent.AccountOpened(_) | BankEvent.MoneyDeposited(_) | BankEvent.AccountClosed =>
        Chunk.empty
    }

  private val auditReactor: Reactor[BankEvent, FollowUpCmd] =
    Reactor {
      case BankEvent.MoneyWithdrawn(amount) =>
        Chunk(FollowUpCmd.RecordAuditEntry(s"withdraw:$amount"))
      case BankEvent.AccountClosed =>
        Chunk(FollowUpCmd.RecordAuditEntry("closed"))
      case BankEvent.AccountOpened(_) | BankEvent.MoneyDeposited(_) =>
        Chunk.empty
    }

  "Pure Decider, View, and Reactor primitives" - {
    "Decider accepts a command and emits events" in {
      val initial = bankAccountDecider.initial
      val opened = bankAccountDecider.decide(BankCmd.OpenAccount(100), initial)
      assert(opened == Right(Chunk(BankEvent.AccountOpened(100))))
      assert(initial == BankState.NotOpened)

      val openState = bankAccountDecider.fold(Chunk(BankEvent.AccountOpened(100)))
      val deposited = bankAccountDecider.decide(BankCmd.Deposit(50), openState)
      assert(deposited == Right(Chunk(BankEvent.MoneyDeposited(50))))
      assert(openState == BankState.Open(100))
    }

    "Decider rejects an invalid command with a domain rejection" in {
      val openState = bankAccountDecider.fold(Chunk(BankEvent.AccountOpened(100)))
      assert(
        bankAccountDecider.decide(BankCmd.Withdraw(250), openState) == Left(
          BankRejection.InsufficientFunds
        )
      )
    }

    "Decider reports terminal state" in {
      val openState = bankAccountDecider.fold(Chunk(BankEvent.AccountOpened(100)))
      val closedState = bankAccountDecider.evolve(openState, BankEvent.AccountClosed)
      assert(!bankAccountDecider.isTerminal(openState))
      assert(bankAccountDecider.isTerminal(closedState))
    }

    "Idempotent command produces empty event list" in {
      val priorState =
        bankAccountDecider.fold(Chunk(BankEvent.AccountOpened(100), BankEvent.AccountClosed))
      val outcome = bankAccountDecider.decide(BankCmd.CloseAccount, priorState)
      assert(outcome == Right(Chunk.empty))
      assert(
        outcome.map(events => bankAccountDecider.foldFrom(priorState, events)) == Right(priorState)
      )
    }

    "Folding an empty event history returns initial state" in {
      assert(bankAccountDecider.fold(Chunk.empty) == bankAccountDecider.initial)
    }

    "Folding concatenated histories is associative" in {
      val first = Chunk(BankEvent.AccountOpened(100), BankEvent.MoneyDeposited(50))
      val second = Chunk(BankEvent.MoneyWithdrawn(30))
      val both = first.concat(second)
      assert(
        bankAccountDecider.fold(both) == bankAccountDecider.foldFrom(
          bankAccountDecider.fold(first),
          second
        )
      )
    }

    "Deciding from history evaluates against folded state" in {
      val history = Chunk(BankEvent.AccountOpened(100), BankEvent.MoneyDeposited(50))
      assert(
        bankAccountDecider.decideFrom(history, BankCmd.Deposit(25)) == bankAccountDecider.decide(
          BankCmd.Deposit(25),
          bankAccountDecider.fold(history)
        )
      )
    }

    "Mapping with identity preserves Decider behavior" in {
      val history = Chunk(BankEvent.AccountOpened(100), BankEvent.MoneyDeposited(50))
      val mapped = bankAccountDecider
        .mapCommand[BankCmd](identity)
        .mapEvent[BankEvent](identity, e => Maybe.Present(e))
        .mapRejection[BankRejection](identity)

      assert(mapped.fold(history) == bankAccountDecider.fold(history))
      assert(
        mapped.decideFrom(history, BankCmd.Deposit(25)) == bankAccountDecider.decideFrom(
          history,
          BankCmd.Deposit(25)
        )
      )
    }

    "Combining two Deciders routes commands and evolves product state" in {
      val combined = bankAccountDecider.combine(policyDecider)
      val history: Chunk[Either[BankEvent, PolicyEvent]] = Chunk(
        Left(BankEvent.AccountOpened(200)),
        Right(PolicyEvent.AlertsEnabled)
      )
      val state = combined.fold(history)
      assert(
        combined.decide(Left(BankCmd.Deposit(75)), state) == Right(
          Chunk(Left(BankEvent.MoneyDeposited(75)))
        )
      )
      assert(
        combined.decide(Right(PolicyCmd.EnableAlerts), state) == Right(Chunk.empty)
      )

      val afterLeftClose = combined.evolve(state, Left(BankEvent.AccountClosed))
      assert(afterLeftClose._2 == PolicyState.Unfrozen(alertsEnabled = true))
      assert(
        combined.decide(Right(PolicyCmd.FreezePolicy), afterLeftClose) == Right(
          Chunk(Right(PolicyEvent.PolicyFrozen))
        )
      )
      val afterBothTerminal = combined.evolve(afterLeftClose, Right(PolicyEvent.PolicyFrozen))
      assert(
        combined.decide(Right(PolicyCmd.EnableAlerts), afterBothTerminal) == Left(
          Right(PolicyRejection.PolicyAlreadyFrozen)
        )
      )
      assert(!combined.isTerminal(state))
      assert(!combined.isTerminal(afterLeftClose))
      assert(combined.isTerminal(afterBothTerminal))
    }

    "View folds events deterministically" in {
      val history = Chunk(BankEvent.AccountOpened(100), BankEvent.MoneyDeposited(50))
      assert(balanceView.fold(history) == 150)
      assert(statementView.fold(history) == "open:100->dep:50")
    }

    "Combining two Views folds both read models in one pass" in {
      val history = Chunk(BankEvent.AccountOpened(100), BankEvent.MoneyDeposited(50))
      assert(
        balanceView.combine(statementView).fold(history) == (
          balanceView.fold(history),
          statementView.fold(history)
        )
      )
    }

    "Reactor emits zero or more follow-up commands for an event" in {
      assert(
        lowBalanceReactor.react(BankEvent.MoneyWithdrawn(150)) == Chunk(
          FollowUpCmd.SendLowBalanceAlert(150)
        )
      )
      assert(lowBalanceReactor.react(BankEvent.MoneyWithdrawn(25)) == Chunk.empty)
    }

    "Combining two Reactors concatenates emitted commands" in {
      val combined = lowBalanceReactor.combine(auditReactor)
      assert(
        combined.react(BankEvent.MoneyWithdrawn(150)) == Chunk(
          FollowUpCmd.SendLowBalanceAlert(150),
          FollowUpCmd.RecordAuditEntry("withdraw:150")
        )
      )
    }
  }
end DeciderViewReactorAcceptance
