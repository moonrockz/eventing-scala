package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Clock
import kyo.Closed
import kyo.Duration
import kyo.Fiber
import kyo.Maybe
import kyo.Present
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlConfig
import kyo.SqlConnectionEstablishTimeoutException
import kyo.SqlException
import kyo.Sync
import kyo.Timeout
import kyo.`<`
import kyo.internal.postgres.ErrorResponse
import kyo.internal.postgres.NotificationResponse
import kyo.internal.postgres.PostgresConnection
import kyo.net.NetTlsConfig
import scala.collection.immutable.Queue

/** Outcome returned by `PgNotificationListener.nextNotification`. */
enum NotificationPollResult derives CanEqual:
  case Received(notification: EventNotification)
  case TimedOut
  case Closed
end NotificationPollResult

/** Typed failure aborted by `PgNotificationListener`. */
enum PgListenerError derives CanEqual:
  case ConcurrentWait
  case InvalidPayload(raw: String, error: EventNotificationError)
  case ConnectionError(reason: String)
end PgListenerError

/** Dedicated-connection PostgreSQL `LISTEN`/`NOTIFY` listener completely isolated from `PgPool`.
  *
  * Executes `LISTEN "<channel>"` before `connect` returns, exposes the exact PostgreSQL backend
  * process ID (`backendPid`), drives a background `conn.receive` pump publishing framed
  * notifications, errors, and closure onto an immutable signal-driven queue (so timeouts never
  * touch the wire reader and never consume a subsequent frame, and pump failures wake waiters and
  * remain observable across polls), enforces single-waiter `ConcurrentWait`, and closes cleanly
  * even while `nextNotification` is awaiting.
  *
  * Notifications serve as wake-up hints backed by post-subscription catch-up and periodic
  * reconciliation.
  */
final class PgNotificationListener private (
    val channel: PgChannelName,
    val backendPid: Int,
    private val conn: PostgresConnection,
    private val queueRef: AtomicRef[PgNotificationListener.QueueState],
    private val closedFlag: AtomicBoolean,
    private val waitingFlag: AtomicBoolean,
    private val pumpFiber: Fiber[Unit, Any]
):

  /** Returns whether this listener has been closed. */
  def isClosed: Boolean < Sync = closedFlag.get

  /** Awaits the next `EventNotification` on `channel`, optionally bounded by `timeout`.
    *
    * Rejects concurrent calls with `PgListenerError.ConcurrentWait`, surfaces malformed JSON
    * payloads as `PgListenerError.InvalidPayload` while leaving the listener usable for subsequent
    * waits, surfaces connection/server errors as `PgListenerError.ConnectionError`, and returns
    * `NotificationPollResult.TimedOut` or `NotificationPollResult.Closed` cleanly on timeout or
    * shutdown without consuming a subsequent frame.
    */
  def nextNotification(
      timeout: Maybe[DurationMillis] = Maybe.empty
  ): NotificationPollResult < (Async & Abort[PgListenerError]) =
    Scope.run {
      for
        acquired <- Scope.acquireRelease(waitingFlag.compareAndSet(false, true))(ok =>
          if ok then waitingFlag.set(false) else ()
        )
        result <-
          if !acquired then Abort.fail(PgListenerError.ConcurrentWait)
          else
            timeout match
              case Maybe.Absent        => pollLoop(Maybe.empty)
              case Maybe.Present(span) =>
                Clock.deadline(span.toKyoDuration).flatMap { deadline =>
                  pollLoop(Maybe.Present(deadline))
                }
      yield result
    }

  private def pollLoop(
      deadline: Maybe[Clock.Deadline]
  ): NotificationPollResult < (Async & Abort[PgListenerError]) =
    Promise.init[Unit, Any].flatMap { signal =>
      tryDequeueOrRegisterWaiter(signal).flatMap {
        case PgNotificationListener.PollStep.Closed =>
          NotificationPollResult.Closed
        case PgNotificationListener.PollStep.Frame(payload) =>
          EventNotification.parseJson(payload) match
            case Result.Success(notification) => NotificationPollResult.Received(notification)
            case Result.Failure(parseErr)     =>
              Abort.fail(PgListenerError.InvalidPayload(payload, parseErr))
            case Result.Panic(cause) =>
              Abort.panic(cause)
        case PgNotificationListener.PollStep.Failed(err) =>
          Abort.fail(err)
        case PgNotificationListener.PollStep.Wait(waiterId) =>
          Scope.run {
            for
              _ <- Scope.ensure(clearWaiterIfMatching(waiterId))
              woke <- deadline match
                case Maybe.Absent =>
                  signal.get.andThen(true)
                case Maybe.Present(limit) =>
                  limit.timeLeft.flatMap { remaining =>
                    if remaining <= Duration.Zero then (false: Boolean < Async)
                    else
                      Abort
                        .run[Timeout](Async.timeout(remaining)(signal.get))
                        .map {
                          case Result.Success(_) => true
                          case Result.Failure(_) => false
                          case Result.Panic(err) => Abort.panic(err)
                        }
                  }
              outcome <-
                if !woke then
                  (NotificationPollResult.TimedOut: NotificationPollResult <
                    (Async & Abort[PgListenerError]))
                else pollLoop(deadline)
            yield outcome
          }
      }
    }

  private def tryDequeueOrRegisterWaiter(
      signal: Promise[Unit, Any]
  ): PgNotificationListener.PollStep < Sync =
    queueRef.get.flatMap { current =>
      current.terminal match
        case PgNotificationListener.TerminalState.Closed =>
          PgNotificationListener.PollStep.Closed
        case PgNotificationListener.TerminalState.Failed(err) =>
          current.frames.dequeueOption match
            case Some((head, tail)) =>
              val next = current.copy(frames = tail)
              queueRef.compareAndSet(current, next).flatMap { ok =>
                if ok then PgNotificationListener.PollStep.Frame(head)
                else tryDequeueOrRegisterWaiter(signal)
              }
            case None =>
              PgNotificationListener.PollStep.Failed(err)
        case PgNotificationListener.TerminalState.Open =>
          current.frames.dequeueOption match
            case Some((head, tail)) =>
              val next = current.copy(frames = tail)
              queueRef.compareAndSet(current, next).flatMap { ok =>
                if ok then PgNotificationListener.PollStep.Frame(head)
                else tryDequeueOrRegisterWaiter(signal)
              }
            case None =>
              val waiterId = current.nextWaiterId
              val slot = PgNotificationListener.WaiterSlot(waiterId, signal)
              val next = current.copy(
                nextWaiterId = waiterId + 1L,
                waiter = Some(slot)
              )
              queueRef.compareAndSet(current, next).flatMap { ok =>
                if ok then PgNotificationListener.PollStep.Wait(waiterId)
                else tryDequeueOrRegisterWaiter(signal)
              }
    }

  private def clearWaiterIfMatching(waiterId: Long): Unit < Sync =
    queueRef.get.flatMap { current =>
      current.waiter match
        case Some(slot) if slot.id == waiterId =>
          val next = current.copy(waiter = None)
          queueRef.compareAndSet(current, next).flatMap { ok =>
            if ok then () else clearWaiterIfMatching(waiterId)
          }
        case _ => ()
    }

  /** Closes the dedicated PostgreSQL connection and terminates the reader pump idempotently and
    * uninterruptibly, promptly waking any blocked `nextNotification` waiter.
    */
  def close: Unit < Async =
    Async.uninterruptible {
      closedFlag
        .set(true)
        .andThen(PgNotificationListener.markClosed(queueRef))
        .andThen(conn.close)
        .andThen(pumpFiber.interrupt.unit)
        .andThen(pumpFiber.getResult.unit)
    }
end PgNotificationListener

object PgNotificationListener:
  private[postgres] enum TerminalState:
    case Open
    case Failed(error: PgListenerError)
    case Closed

  private[postgres] final case class WaiterSlot(id: Long, promise: Promise[Unit, Any])

  private[postgres] final case class QueueState(
      frames: Queue[String],
      terminal: TerminalState,
      nextWaiterId: Long,
      waiter: Option[WaiterSlot]
  )

  private[postgres] enum PollStep:
    case Frame(payload: String)
    case Failed(error: PgListenerError)
    case Closed
    case Wait(waiterId: Long)

  private[postgres] def resolveDedicatedTls(
      connection: PgConnectionConfig
  ): Maybe[NetTlsConfig] < (Async & Abort[SqlException]) =
    val (url, _) = PgPool.buildDriverSettings(connection, PoolConfig.default)
    url.toConfig.map(_.tls)

  private[postgres] def formatSearchPath(entries: kyo.Chunk[String]): Maybe[String] =
    if entries.isEmpty then Absent
    else Present(entries.map(quoteSearchPathEntry).mkString(","))

  private def quoteSearchPathEntry(entry: String): String =
    val isSafeUnquoted =
      entry == "$user" ||
        (entry.nonEmpty &&
          !entry.charAt(0).isDigit &&
          entry.forall(c => (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'))
    if isSafeUnquoted then entry
    else "\"" + entry.replace("\"", "\"\"") + "\""

  private[postgres] def openDedicatedConnection(
      connection: PgConnectionConfig
  ): PostgresConnection < (Async & Abort[SqlException]) =
    for
      tls <- resolveDedicatedTls(connection)
      searchPathOpt = formatSearchPath(connection.searchPath)
      doConnect = PostgresConnection.connect(
        host = connection.host,
        port = connection.port,
        user = connection.user,
        db = connection.database,
        password = Present(connection.password),
        tls = tls,
        preparedStmtCacheSize = 16,
        preparedStmtTtl = Duration.Infinity,
        socketTimeout = Duration.Infinity,
        searchPath = searchPathOpt
      )
      conn <- connection.connectTimeout match
        case Absent      => doConnect
        case Present(ct) =>
          val address = SqlConfig.Address.Network(
            scheme = "postgres",
            host = connection.host,
            port = connection.port,
            database = connection.database,
            user = Present(connection.user)
          )
          Scope.run {
            for
              handedOff <- AtomicBoolean.init(false)
              openedRef <- AtomicRef.init[Option[PostgresConnection]](None)
              _ <- Scope.ensure {
                Async.uninterruptible {
                  handedOff.get.flatMap { ok =>
                    if ok then ((): Unit < Async)
                    else
                      openedRef.get.flatMap {
                        case None    => ((): Unit < Async)
                        case Some(c) => c.close
                      }
                  }
                }
              }
              timeoutRes <- Abort.run[Timeout] {
                Async.timeout(ct.toKyoDuration) {
                  Abort.run[SqlException](doConnect).flatMap {
                    case Result.Success(c) =>
                      Async.uninterruptible {
                        openedRef.set(Some(c)).andThen(Result.succeed(c))
                      }
                    case other =>
                      (other: Result[SqlException, PostgresConnection] < Async)
                  }
                }
              }
              resolved <- timeoutRes match
                case Result.Success(Result.Success(c)) =>
                  Async.uninterruptible(handedOff.set(true).andThen(c))
                case Result.Success(Result.Failure(err)) =>
                  Abort.fail(err)
                case Result.Success(Result.Panic(err)) =>
                  Abort.panic(err)
                case Result.Failure(_) =>
                  Abort.fail(
                    SqlConnectionEstablishTimeoutException(
                      ct.toKyoDuration,
                      address,
                      "connectTimeout"
                    )
                  )
                case Result.Panic(err) =>
                  Abort.panic(err)
            yield resolved
          }
    yield conn

  /** Opens a dedicated PostgreSQL connection, executes `LISTEN "<channel>"` before returning,
    * drains any notifications buffered during `LISTEN`, and starts the background reader pump.
    */
  def connect(
      connection: PgConnectionConfig,
      channel: PgChannelName
  ): PgNotificationListener < (Async & Abort[PgListenerError]) =
    for
      handedOff <- AtomicBoolean.init(false)
      queueRef <- AtomicRef.init(
        QueueState(
          frames = Queue.empty,
          terminal = TerminalState.Open,
          nextWaiterId = 0L,
          waiter = None
        )
      )
      closedFlag <- AtomicBoolean.init(false)
      waitingFlag <- AtomicBoolean.init(false)
      listener <- Scope.run {
        for
          conn <- Scope.acquireRelease(
            Abort.run[SqlException](openDedicatedConnection(connection)).map {
              case Result.Success(c)   => c
              case Result.Failure(err) =>
                Abort.fail(PgListenerError.ConnectionError(err.message))
              case Result.Panic(err) =>
                Abort.fail(
                  PgListenerError.ConnectionError(
                    Option(err.getMessage).getOrElse(err.getClass.getName)
                  )
                )
            }
          )(c =>
            Async.uninterruptible {
              handedOff.get.flatMap { ok =>
                if ok then ((): Unit < Async) else c.close
              }
            }
          )
          listenTimeout = connection.queryTimeout match
            case Present(qt) => qt.toKyoDuration
            case Absent      => Duration.Infinity
          listenEff =
            if listenTimeout == Duration.Infinity then
              conn.simpleExecute(s"LISTEN ${channel.quoted}").unit
            else Async.timeout(listenTimeout)(conn.simpleExecute(s"LISTEN ${channel.quoted}").unit)
          _ <- Abort
            .run[Timeout](Abort.run[SqlException](listenEff))
            .map {
              case Result.Success(Result.Success(_))   => ()
              case Result.Success(Result.Failure(err)) =>
                Abort.fail(PgListenerError.ConnectionError(err.message))
              case Result.Success(Result.Panic(err)) =>
                Abort.fail(
                  PgListenerError.ConnectionError(
                    Option(err.getMessage).getOrElse(err.getClass.getName)
                  )
                )
              case Result.Failure(_) =>
                Abort.fail(
                  PgListenerError.ConnectionError(
                    s"LISTEN ${channel.quoted} timed out after ${listenTimeout.toMillis}ms"
                  )
                )
              case Result.Panic(err) =>
                Abort.fail(
                  PgListenerError.ConnectionError(
                    Option(err.getMessage).getOrElse(err.getClass.getName)
                  )
                )
            }
          _ <- drainBufferedNotifications(conn, channel, queueRef)
          pumpStart <- Promise.init[Unit, Any]
          pumpFiber <- Scope.acquireRelease(
            Fiber.initUnscoped {
              pumpStart.get.andThen(runPump(conn, channel, queueRef, closedFlag))
            }
          ) { fiber =>
            Async.uninterruptible {
              handedOff.get.flatMap { ok =>
                if ok then ((): Unit < Async)
                else
                  closedFlag
                    .set(true)
                    .andThen(markClosed(queueRef))
                    .andThen(conn.close)
                    .andThen(fiber.interrupt.unit)
                    .andThen(fiber.getResult.unit)
              }
            }
          }
          built <- Async.uninterruptible {
            handedOff
              .set(true)
              .andThen(pumpStart.completeUnitDiscard)
              .andThen(
                new PgNotificationListener(
                  channel = channel,
                  backendPid = conn.processId,
                  conn = conn,
                  queueRef = queueRef,
                  closedFlag = closedFlag,
                  waitingFlag = waitingFlag,
                  pumpFiber = pumpFiber
                )
              )
          }
        yield built
      }
    yield listener

  /** Opens a `PgNotificationListener` bound to the enclosing Kyo `Scope`, closing it automatically
    * on scope exit.
    */
  def scoped(
      connection: PgConnectionConfig,
      channel: PgChannelName
  ): PgNotificationListener < (Async & Scope & Abort[PgListenerError]) =
    Scope.acquireRelease(connect(connection, channel))(_.close)

  private def enqueueFrame(
      queueRef: AtomicRef[QueueState],
      payload: String
  ): Unit < Sync =
    queueRef.get.flatMap { current =>
      current.terminal match
        case TerminalState.Open =>
          val next = current.copy(
            frames = current.frames.enqueue(payload),
            waiter = None
          )
          queueRef.compareAndSet(current, next).flatMap { ok =>
            if ok then
              current.waiter match
                case Some(slot) => slot.promise.completeUnitDiscard
                case None       => ()
            else enqueueFrame(queueRef, payload)
          }
        case _ => ()
    }

  private def markFailed(
      queueRef: AtomicRef[QueueState],
      error: PgListenerError
  ): Unit < Sync =
    queueRef.get.flatMap { current =>
      current.terminal match
        case TerminalState.Open =>
          val next = current.copy(
            terminal = TerminalState.Failed(error),
            waiter = None
          )
          queueRef.compareAndSet(current, next).flatMap { ok =>
            if ok then
              current.waiter match
                case Some(slot) => slot.promise.completeUnitDiscard
                case None       => ()
            else markFailed(queueRef, error)
          }
        case _ => ()
    }

  private def markClosed(queueRef: AtomicRef[QueueState]): Unit < Sync =
    queueRef.get.flatMap { current =>
      val next = current.copy(
        frames = Queue.empty,
        terminal = TerminalState.Closed,
        waiter = None
      )
      queueRef.compareAndSet(current, next).flatMap { ok =>
        if ok then
          current.waiter match
            case Some(slot) => slot.promise.completeUnitDiscard
            case None       => ()
        else markClosed(queueRef)
      }
    }

  private def drainBufferedNotifications(
      conn: PostgresConnection,
      channel: PgChannelName,
      queueRef: AtomicRef[QueueState]
  ): Unit < Async =
    Abort.run[Closed](conn.notifications.poll).flatMap {
      case Result.Success(Present(notif)) =>
        val step =
          if notif.channel == channel.asString then enqueueFrame(queueRef, notif.payload)
          else ((): Unit < Sync)
        step.andThen(drainBufferedNotifications(conn, channel, queueRef))
      case _ => ()
    }

  private def runPump(
      conn: PostgresConnection,
      channel: PgChannelName,
      queueRef: AtomicRef[QueueState],
      closedFlag: AtomicBoolean
  ): Unit < Async =
    Abort.run[SqlException](conn.receive).flatMap {
      case Result.Success(notif: NotificationResponse) =>
        val step =
          if notif.channel == channel.asString then enqueueFrame(queueRef, notif.payload)
          else ((): Unit < Sync)
        step.andThen(runPump(conn, channel, queueRef, closedFlag))
      case Result.Success(errResp: ErrorResponse) =>
        val code = errResp.fields.find(_._1 == 'C'.toByte).map(_._2).getOrElse("unknown")
        val msg = errResp.fields
          .find(_._1 == 'M'.toByte)
          .map(_._2)
          .getOrElse("PostgreSQL ErrorResponse on listener connection")
        publishFailureAndStop(
          conn,
          queueRef,
          closedFlag,
          PgListenerError.ConnectionError(s"PostgreSQL ErrorResponse ($code): $msg")
        )
      case Result.Success(_) =>
        runPump(conn, channel, queueRef, closedFlag)
      case Result.Failure(sqlErr) =>
        publishFailureAndStop(
          conn,
          queueRef,
          closedFlag,
          PgListenerError.ConnectionError(sqlErr.message)
        )
      case Result.Panic(err) =>
        publishFailureAndStop(
          conn,
          queueRef,
          closedFlag,
          PgListenerError.ConnectionError(
            Option(err.getMessage).getOrElse(err.getClass.getName)
          )
        )
    }

  private def publishFailureAndStop(
      conn: PostgresConnection,
      queueRef: AtomicRef[QueueState],
      closedFlag: AtomicBoolean,
      err: PgListenerError
  ): Unit < Async =
    Async.uninterruptible {
      closedFlag.get.flatMap { alreadyClosed =>
        if alreadyClosed then markClosed(queueRef).andThen(conn.close)
        else markFailed(queueRef, err).andThen(conn.close)
      }
    }
end PgNotificationListener
