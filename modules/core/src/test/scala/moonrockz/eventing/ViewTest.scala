package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.test.*

class ViewTest extends Test[Any]:
  private enum LedgerEvent:
    case Credited(amount: Int)
    case Debited(amount: Int)
    case FeeApplied(fee: Int)

  private enum EnvelopeEvent:
    case Ledger(event: LedgerEvent)
    case SystemPing

  private val balanceView: View[Int, LedgerEvent] =
    View(
      initial = 0,
      evolve = (balance, event) =>
        event match
          case LedgerEvent.Credited(amount) => balance + amount
          case LedgerEvent.Debited(amount)  => balance - amount
          case LedgerEvent.FeeApplied(fee)  => balance - fee
    )

  private val traceView: View[String, LedgerEvent] =
    View(
      initial = "",
      evolve = (acc, event) =>
        val token = event match
          case LedgerEvent.Credited(amount) => s"+$amount"
          case LedgerEvent.Debited(amount)  => s"-$amount"
          case LedgerEvent.FeeApplied(fee)  => s"f$fee"
        if acc.isEmpty then token else s"$acc,$token"
    )

  "View" - {
    "folds empty and ordered histories deterministically" in {
      assert(balanceView.fold(Chunk.empty) == 0)
      assert(balanceView.fold(Chunk.empty) == balanceView.initial)
      assert(balanceView.evolve(10, LedgerEvent.Debited(3)) == 7)

      val events = Chunk(
        LedgerEvent.Credited(100),
        LedgerEvent.Debited(25),
        LedgerEvent.FeeApplied(5),
        LedgerEvent.Credited(10)
      )
      assert(balanceView.fold(events) == 80)
      assert(traceView.fold(events) == "+100,-25,f5,+10")

      val prefix = Chunk(LedgerEvent.Credited(100), LedgerEvent.Debited(25))
      val suffix = Chunk(LedgerEvent.FeeApplied(5), LedgerEvent.Credited(10))
      assert(traceView.fold(events) == traceView.foldFrom(traceView.fold(prefix), suffix))
    }

    "mapEvent filters unrelated events and combine folds both views in one pass" in {
      val combined = balanceView.combine(traceView)
      assert(combined.initial == (0, ""))

      val events = Chunk(
        LedgerEvent.Credited(50),
        LedgerEvent.Debited(20),
        LedgerEvent.FeeApplied(2)
      )
      assert(combined.fold(events) == (balanceView.fold(events), traceView.fold(events)))

      val projected = combined.mapEvent[EnvelopeEvent] {
        case EnvelopeEvent.Ledger(event) => Maybe.Present(event)
        case EnvelopeEvent.SystemPing    => Maybe.empty
      }
      val envelopeEvents = Chunk(
        EnvelopeEvent.SystemPing,
        EnvelopeEvent.Ledger(LedgerEvent.Credited(50)),
        EnvelopeEvent.SystemPing,
        EnvelopeEvent.Ledger(LedgerEvent.Debited(20)),
        EnvelopeEvent.Ledger(LedgerEvent.FeeApplied(2)),
        EnvelopeEvent.SystemPing
      )
      assert(projected.fold(envelopeEvents) == (28, "+50,-20,f2"))
    }
  }
end ViewTest
