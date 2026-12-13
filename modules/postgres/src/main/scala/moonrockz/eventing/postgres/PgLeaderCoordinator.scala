package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.Duration
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.Sync
import kyo.Timeout
import kyo.`<`
import kyo.internal.postgres.PostgresConnection
import moonrockz.eventing.ProjectionName

/** Typed failure aborted by `PgLeaderCoordinator` and `PgLeaderLease`. */
enum PgCoordinatorError derives CanEqual:
  case LeaseAlreadyReleased
  case UnlockFailed(lockKey: AdvisoryLockKey)
  case ConnectionError(reason: String)
end PgCoordinatorError

/** Outcome of attempting to acquire leadership for an `AdvisoryLockKey`. */
enum LeaseAcquisition:
  case Acquired(lease: PgLeaderLease)
  case AlreadyHeld
end LeaseAcquisition

/** Typestate handle representing an actively held PostgreSQL session-level advisory lock backed by
  * a dedicated `PostgresConnection` outside `PgPool`.
  *
  *   - `release` unlocks cleanly via `pg_advisory_unlock`, verifies the returned Boolean is `true`,
  *     and terminates the session (enabling immediate first-attempt handoff to a standby).
  *   - `close` drops the raw TCP socket immediately without sending `pg_advisory_unlock` (and
  *     without waiting behind any stalled lease query) so PostgreSQL tears down the session and
  *     frees the advisory lock (standby handoff is bounded-retry until PostgreSQL exits the
  *     backend).
  */
final class PgLeaderLease private[postgres] (
    val lockKey: AdvisoryLockKey,
    val backendPid: Int,
    private val conn: PostgresConnection,
    private val queryTimeout: Duration,
    private val releasedFlag: AtomicBoolean,
    private val gate: PgFifoGate
):

  /** Returns whether this lease has already been released or closed locally. */
  def isReleased: Boolean < Sync = releasedFlag.get

  /** Probes PostgreSQL on the dedicated session to confirm the session is alive and still holds
    * `lockKey` in `pg_locks`. Returns `false` cleanly (and marks the lease released) if the session
    * was terminated (for example via `pg_terminate_backend`), timed out, or already released.
    */
  def verifyHeld: Boolean < Async =
    releasedFlag.get.flatMap { alreadyReleased =>
      if alreadyReleased then false
      else
        gate.withPermit {
          releasedFlag.get.flatMap { rechecked =>
            if rechecked then (false: Boolean < Async)
            else
              // Quote the signed 64-bit decimal text so Long.MinValue never raises 22003.
              val sql =
                s"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = pg_backend_pid() " +
                  s"AND locktype = 'advisory' AND granted AND objsubid = 1 " +
                  s"AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = '${lockKey.toLong}'::bigint)"
              val queryEff =
                if queryTimeout == Duration.Infinity then conn.simpleQuery(sql)
                else Async.timeout(queryTimeout)(conn.simpleQuery(sql))
              Abort.run[Timeout](Abort.run[SqlException](queryEff)).flatMap {
                case Result.Success(Result.Success(rows)) if rows.nonEmpty =>
                  PgCodec.readRequiredBool(rows(0), 0).flatMap {
                    case Result.Success(true) => (true: Boolean < Async)
                    case _                    =>
                      releasedFlag.set(true).andThen(conn.close).andThen(false)
                  }
                case _ =>
                  releasedFlag.set(true).andThen(conn.close).andThen(false)
              }
          }
        }
    }

  /** Gracefully unlocks `lockKey` with `pg_advisory_unlock`, confirms PostgreSQL returned `true`,
    * and terminates the dedicated session uninterruptibly.
    *
    * Calling `release` more than once fails with `PgCoordinatorError.LeaseAlreadyReleased`.
    */
  def release: Unit < (Async & Abort[PgCoordinatorError]) =
    releasedFlag.compareAndSet(false, true).flatMap { claimed =>
      if !claimed then Abort.fail(PgCoordinatorError.LeaseAlreadyReleased)
      else
        Async.uninterruptible {
          gate.withPermit {
            val unlockSql = s"SELECT pg_advisory_unlock('${lockKey.toLong}'::bigint)"
            val unlockEff =
              if queryTimeout == Duration.Infinity then conn.simpleQuery(unlockSql)
              else Async.timeout(queryTimeout)(conn.simpleQuery(unlockSql))
            for
              res <- Abort.run[Timeout](Abort.run[SqlException](unlockEff))
              (healthySocket, unlocked) <- res match
                case Result.Success(Result.Success(rows)) if rows.nonEmpty =>
                  PgCodec.readRequiredBool(rows(0), 0).map {
                    case Result.Success(flag) => (true, Result.succeed(flag))
                    case Result.Failure(err)  =>
                      (true, Result.fail(PgCoordinatorError.ConnectionError(err.toString)))
                    case Result.Panic(cause) =>
                      (
                        true,
                        Result.fail(
                          PgCoordinatorError.ConnectionError(
                            Option(cause.getMessage).getOrElse(cause.getClass.getName)
                          )
                        )
                      )
                  }
                case Result.Success(Result.Success(_)) =>
                  ((
                    true,
                    Result.fail(
                      PgCoordinatorError.ConnectionError("pg_advisory_unlock returned no row")
                    )
                  ): (Boolean, Result[PgCoordinatorError, Boolean]) < Async)
                case Result.Success(Result.Failure(sqlErr)) =>
                  ((false, Result.fail(PgCoordinatorError.ConnectionError(sqlErr.message))): (
                      Boolean,
                      Result[PgCoordinatorError, Boolean]
                  ) < Async)
                case Result.Success(Result.Panic(err)) =>
                  ((
                    false,
                    Result.fail(
                      PgCoordinatorError.ConnectionError(
                        Option(err.getMessage).getOrElse(err.getClass.getName)
                      )
                    )
                  ): (Boolean, Result[PgCoordinatorError, Boolean]) < Async)
                case Result.Failure(_) =>
                  ((
                    false,
                    Result.fail(
                      PgCoordinatorError.ConnectionError(
                        s"pg_advisory_unlock timed out after ${queryTimeout.toMillis}ms"
                      )
                    )
                  ): (Boolean, Result[PgCoordinatorError, Boolean]) < Async)
                case Result.Panic(err) =>
                  ((
                    false,
                    Result.fail(
                      PgCoordinatorError.ConnectionError(
                        Option(err.getMessage).getOrElse(err.getClass.getName)
                      )
                    )
                  ): (Boolean, Result[PgCoordinatorError, Boolean]) < Async)
              _ <-
                if healthySocket then PgLeaderCoordinator.boundedTerminateAndClose(conn)
                else conn.close
              _ <- unlocked match
                case Result.Success(true)  => ((): Unit < (Async & Abort[PgCoordinatorError]))
                case Result.Success(false) => Abort.fail(PgCoordinatorError.UnlockFailed(lockKey))
                case Result.Failure(err)   => Abort.fail(err)
                case Result.Panic(cause)   => Abort.panic(cause)
            yield ()
          }
        }
    }

  /** Idempotently drops the dedicated socket WITHOUT sending `pg_advisory_unlock` and WITHOUT
    * waiting behind the lease gate, promptly interrupting any stalled lease I/O so PostgreSQL
    * releases the session advisory lock on disconnect.
    */
  def close: Unit < Async =
    Async.uninterruptible {
      releasedFlag.set(true).andThen(conn.close)
    }
end PgLeaderLease

/** Dedicated-session PostgreSQL advisory lock leader coordinator (`pg_try_advisory_lock`). */
final class PgLeaderCoordinator(val connection: PgConnectionConfig):

  /** Attempts to acquire session-level advisory leadership for `lockKey` on a dedicated
    * `PostgresConnection` outside `PgPool`.
    */
  def tryAcquire(
      lockKey: AdvisoryLockKey
  ): LeaseAcquisition < (Async & Abort[PgCoordinatorError]) =
    for
      handedOff <- AtomicBoolean.init(false)
      acquisition <- Scope.run {
        for
          conn <- Scope.acquireRelease(
            Abort
              .run[SqlException](PgNotificationListener.openDedicatedConnection(connection))
              .map {
                case Result.Success(c)   => c
                case Result.Failure(err) =>
                  Abort.fail(PgCoordinatorError.ConnectionError(err.message))
                case Result.Panic(err) =>
                  Abort.fail(
                    PgCoordinatorError.ConnectionError(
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
          queryTimeout = connection.queryTimeout match
            case Maybe.Present(qt) => qt.toKyoDuration
            case Maybe.Absent      => Duration.Infinity
          lockSql = s"SELECT pg_try_advisory_lock('${lockKey.toLong}'::bigint)"
          lockEff =
            if queryTimeout == Duration.Infinity then conn.simpleQuery(lockSql)
            else Async.timeout(queryTimeout)(conn.simpleQuery(lockSql))
          rows <- Abort.run[Timeout](Abort.run[SqlException](lockEff)).map {
            case Result.Success(Result.Success(r))   => r
            case Result.Success(Result.Failure(err)) =>
              Abort.fail(PgCoordinatorError.ConnectionError(err.message))
            case Result.Success(Result.Panic(err)) =>
              Abort.fail(
                PgCoordinatorError.ConnectionError(
                  Option(err.getMessage).getOrElse(err.getClass.getName)
                )
              )
            case Result.Failure(_) =>
              Abort.fail(
                PgCoordinatorError.ConnectionError(
                  s"pg_try_advisory_lock timed out after ${queryTimeout.toMillis}ms"
                )
              )
            case Result.Panic(err) =>
              Abort.fail(
                PgCoordinatorError.ConnectionError(
                  Option(err.getMessage).getOrElse(err.getClass.getName)
                )
              )
          }
          acquired <-
            if rows.isEmpty then
              Abort.fail(PgCoordinatorError.ConnectionError("pg_try_advisory_lock returned no row"))
            else
              PgCodec.readRequiredBool(rows(0), 0).map {
                case Result.Success(flag) => flag
                case Result.Failure(err)  =>
                  Abort.fail(PgCoordinatorError.ConnectionError(err.toString))
                case Result.Panic(cause) =>
                  Abort.fail(
                    PgCoordinatorError.ConnectionError(
                      Option(cause.getMessage).getOrElse(cause.getClass.getName)
                    )
                  )
              }
          outcome <-
            if !acquired then
              PgLeaderCoordinator
                .boundedTerminateAndClose(conn)
                .andThen(
                  (LeaseAcquisition.AlreadyHeld: LeaseAcquisition <
                    (Async & Abort[PgCoordinatorError]))
                )
            else
              for
                releasedFlag <- AtomicBoolean.init(false)
                gate <- PgFifoGate.init
                lease <- Async.uninterruptible {
                  handedOff
                    .set(true)
                    .andThen(
                      new PgLeaderLease(
                        lockKey = lockKey,
                        backendPid = conn.processId,
                        conn = conn,
                        queryTimeout = queryTimeout,
                        releasedFlag = releasedFlag,
                        gate = gate
                      )
                    )
                }
              yield LeaseAcquisition.Acquired(lease)
        yield outcome
      }
    yield acquisition

  /** Attempts to acquire session-level advisory leadership for `(schema, projection)` using the
    * deterministic 64-bit FNV-1a `AdvisoryLockKey.forProjection`.
    */
  def tryAcquireForProjection(
      schema: PgSchemaName,
      projection: ProjectionName
  ): LeaseAcquisition < (Async & Abort[PgCoordinatorError]) =
    tryAcquire(AdvisoryLockKey.forProjection(schema, projection))
end PgLeaderCoordinator

private[postgres] object PgLeaderCoordinator:
  import kyo.millis
  private val terminateGrace: kyo.Duration = 500.millis

  private[postgres] def boundedTerminateAndClose(conn: PostgresConnection): Unit < Async =
    Async.uninterruptible {
      Abort
        .run[kyo.Timeout](Async.timeout(terminateGrace)(Abort.run[SqlException](conn.terminate)))
        .unit
        .andThen(conn.close)
    }
end PgLeaderCoordinator
