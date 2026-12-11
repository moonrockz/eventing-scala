package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.test.*

class ReactorTest extends Test[Any]:
  private enum AccountNoticeEvent:
    case NoticeBalanceDropped(balance: Int)
    case NoticeAccountClosed

  private enum BusEvent:
    case Account(event: AccountNoticeEvent)
    case Heartbeat

  private enum FollowUpCmd:
    case SendLowBalanceAlert(balance: Int)
    case ScheduleReview(balance: Int)
    case ArchiveAccount

  private enum OuterCmd:
    case Dispatch(command: FollowUpCmd)

  private val lowBalanceReactor: Reactor[AccountNoticeEvent, FollowUpCmd] =
    Reactor {
      case AccountNoticeEvent.NoticeBalanceDropped(balance) =>
        if balance < 100 then
          Chunk(FollowUpCmd.SendLowBalanceAlert(balance), FollowUpCmd.ScheduleReview(balance))
        else Chunk.empty
      case AccountNoticeEvent.NoticeAccountClosed => Chunk.empty
    }

  private val archiveReactor: Reactor[AccountNoticeEvent, FollowUpCmd] =
    Reactor {
      case AccountNoticeEvent.NoticeAccountClosed     => Chunk(FollowUpCmd.ArchiveAccount)
      case AccountNoticeEvent.NoticeBalanceDropped(_) => Chunk.empty
    }

  "Reactor" - {
    "emits zero or more follow-up commands and empty emits none" in {
      assert(lowBalanceReactor.react(AccountNoticeEvent.NoticeBalanceDropped(150)) == Chunk.empty)
      assert(
        lowBalanceReactor.react(AccountNoticeEvent.NoticeBalanceDropped(25)) == Chunk(
          FollowUpCmd.SendLowBalanceAlert(25),
          FollowUpCmd.ScheduleReview(25)
        )
      )
      assert(lowBalanceReactor.react(AccountNoticeEvent.NoticeAccountClosed) == Chunk.empty)

      val empty = Reactor.empty[AccountNoticeEvent, FollowUpCmd]
      assert(empty.react(AccountNoticeEvent.NoticeBalanceDropped(10)) == Chunk.empty)
      assert(empty.react(AccountNoticeEvent.NoticeAccountClosed) == Chunk.empty)
    }

    "combine concatenates emitted commands in order and maps events and commands" in {
      val second = Reactor[AccountNoticeEvent, FollowUpCmd] {
        case AccountNoticeEvent.NoticeBalanceDropped(balance) =>
          if balance < 50 then Chunk(FollowUpCmd.ArchiveAccount) else Chunk.empty
        case AccountNoticeEvent.NoticeAccountClosed =>
          Chunk(FollowUpCmd.ArchiveAccount)
      }

      val combined = lowBalanceReactor.combine(second)
      assert(
        combined.react(AccountNoticeEvent.NoticeBalanceDropped(20)) == Chunk(
          FollowUpCmd.SendLowBalanceAlert(20),
          FollowUpCmd.ScheduleReview(20),
          FollowUpCmd.ArchiveAccount
        )
      )
      assert(
        combined.react(AccountNoticeEvent.NoticeBalanceDropped(80)) == Chunk(
          FollowUpCmd.SendLowBalanceAlert(80),
          FollowUpCmd.ScheduleReview(80)
        )
      )
      assert(
        combined.react(AccountNoticeEvent.NoticeAccountClosed) == Chunk(FollowUpCmd.ArchiveAccount)
      )
      assert(combined.react(AccountNoticeEvent.NoticeBalanceDropped(200)) == Chunk.empty)

      val adapted = lowBalanceReactor
        .combine(archiveReactor)
        .mapEvent[BusEvent] {
          case BusEvent.Account(e) => Maybe.Present(e)
          case BusEvent.Heartbeat  => Maybe.empty
        }
        .mapCommand(OuterCmd.Dispatch(_))

      assert(adapted.react(BusEvent.Heartbeat) == Chunk.empty)
      assert(
        adapted.react(BusEvent.Account(AccountNoticeEvent.NoticeBalanceDropped(40))) == Chunk(
          OuterCmd.Dispatch(FollowUpCmd.SendLowBalanceAlert(40)),
          OuterCmd.Dispatch(FollowUpCmd.ScheduleReview(40))
        )
      )
      assert(
        adapted.react(BusEvent.Account(AccountNoticeEvent.NoticeAccountClosed)) == Chunk(
          OuterCmd.Dispatch(FollowUpCmd.ArchiveAccount)
        )
      )
    }
  }
end ReactorTest
