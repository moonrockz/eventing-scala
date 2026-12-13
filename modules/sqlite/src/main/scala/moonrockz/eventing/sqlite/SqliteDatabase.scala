package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicLong
import kyo.AtomicRef
import kyo.Chunk
import kyo.Duration
import kyo.Fiber
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlClient
import kyo.SqlConfig
import kyo.SqlException
import kyo.SqlRow
import kyo.Sync
import kyo.`<`
import kyo.db.Connection
import kyo.internal.sqlite.SqliteBackendFactory
import kyo.seconds
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventStoreError

/** Internal backend open abstraction allowing tests to verify `SqliteDatabase.open` against an
  * unsupported runtime without changing production code paths.
  */
private[sqlite] trait SqliteBackendPort:
  def open(
      url: SqlConfig.Url,
      config: SqlConfig
  ): SqlClient < (Async & Scope & Abort[SqlException])
end SqliteBackendPort

private[sqlite] object SqliteBackendPort:
  val live: SqliteBackendPort = new SqliteBackendPort:
    private val factory = new SqliteBackendFactory()
    override def open(
        url: SqlConfig.Url,
        config: SqlConfig
    ): SqlClient < (Async & Scope & Abort[SqlException]) =
      factory.open(url, config)
end SqliteBackendPort

/** Outcome returned by an internal `withImmediateTransaction` callback controlling commit vs
  * read-only rollback.
  */
private[sqlite] enum ImmediateTxOutcome[+A]:
  case Commit(value: A)
  case Rollback(value: A)
end ImmediateTxOutcome

/** An opened embedded SQLite database handle built on `kyo-sql-sqlite` (zero JDBC).
  *
  * Serializes all store operations, SQL helpers, and `close` through a strict non-reentrant FIFO
  * connection gate (`FifoGate`) with direct ownership handoff, keeping the underlying SQLite
  * session intact across ordinary domain errors and rolling back uninterruptibly on failure or
  * cancellation.
  */
final class SqliteDatabase private (
    private val client: SqlClient,
    private val config: SqliteConfig,
    private val gate: FifoGate,
    private[sqlite] val closedFlag: AtomicBoolean,
    private val sessionIdRef: AtomicLong,
    private val closeRequested: Promise[Unit, Any],
    private val ownerFiber: Fiber[Unit, Any]
):
  private final case class LeaseOutcome[A](
      result: Result[EventStoreError, A],
      teardownRequired: Boolean
  )

  private enum LeaseCancelState:
    case Active
    case Running(cancelBody: () => Unit < Sync)
    case Cancelled
  end LeaseCancelState

  /** Returns the injected `EventClock` configured for this database. */
  private[sqlite] def clock: EventClock = config.clock

  /** Returns the current FIFO gate waiter count (for deterministic concurrency tests). */
  private[sqlite] def gateWaiterCount: Int < Sync = gate.waiterCount

  /** Returns whether this `SqliteDatabase` has been closed. */
  def isClosed: Boolean < Sync = closedFlag.get

  /** Creates a `SqliteEventStore` backed by this database connection with no inline projections. */
  def eventStore: SqliteEventStore = new SqliteEventStore(this, Chunk.empty)

  /** Creates a `SqliteEventStore` backed by this database connection with ordered
    * `inlineProjections` hooks executed inside each `append` `BEGIN IMMEDIATE` transaction.
    */
  def eventStore(
      inlineProjections: Chunk[SqliteInlineProjection] = Chunk.empty
  ): SqliteEventStore =
    new SqliteEventStore(this, inlineProjections)

  /** Creates a `SqliteCheckpointStore` backed by this database connection. */
  def checkpointStore: SqliteCheckpointStore = new SqliteCheckpointStore(this)

  /** Creates a `SqliteSnapshotStore` backed by this database connection. */
  def snapshotStore: SqliteSnapshotStore = new SqliteSnapshotStore(this)

  /** Closes the underlying SQLite client idempotently after waiting uninterruptibly in FIFO order
    * for any in-flight operation to complete.
    *
    * Subsequent store and SQL helper calls against this database abort with
    * `EventStoreError.StorageError`.
    */
  def close: Unit < Async =
    Async.uninterruptible {
      gate.withPermit {
        closedFlag
          .set(true)
          .andThen(closeRequested.completeUnitDiscard)
          .andThen(ownerFiber.getResult.unit)
      }
    }

  /** Executes a parameterized SQL statement through this database's strict FIFO connection gate and
    * returns the number of affected rows.
    *
    * Never call this method from inside an inline projection hook (use the provided
    * `SqliteTransaction` instead).
    */
  def execute(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(SqliteValue.toBoundValues(params))
      affected <- withConnection { conn =>
        Abort
          .run[SqlException](conn.extendedExecute(sql, bound))
          .map {
            case Result.Success(n)   => n
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
      }
    yield affected

  /** Executes a parameterized SQL query through this database's strict FIFO connection gate and
    * returns all matching rows.
    *
    * Never call this method from inside an inline projection hook (use the provided
    * `SqliteTransaction` instead).
    */
  def query(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(SqliteValue.toBoundValues(params))
      rows <- withConnection { conn =>
        Abort
          .run[SqlException](conn.extendedQuery(sql, bound))
          .map {
            case Result.Success(r)   => r
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
      }
    yield rows

  /** Executes a parameterized SQL query through this database's strict FIFO connection gate and
    * returns the first matching row, or `Maybe.Absent` when no rows match.
    */
  def queryOne(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    query(sql, params).map(rows => if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0)))

  /** Acquires strict FIFO ownership, validates that the database is open and session-consistent,
    * and executes `action` inside `useIndependentConnection`, isolating typed errors, panics, and
    * caller interruptions from `useIndependentConnection` so `:memory:` connections are never
    * discarded by the pool.
    */
  private[sqlite] def withConnection[A](
      action: Connection => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    withIsolatedLease { (conn, cancelRef) =>
      runBodyInterruptibly(cancelRef, action(conn)).map(res =>
        LeaseOutcome(res, teardownRequired = false)
      )
    }

  /** Acquires strict FIFO ownership and executes `action` inside an explicit `BEGIN IMMEDIATE`
    * transaction with uninterruptible rollback on abort, panic, or caller interruption, isolating
    * domain errors, panics, and caller interruptions from `useIndependentConnection` so `:memory:`
    * connections survive cleanly.
    */
  private[sqlite] def withImmediateTransaction[A](
      action: Connection => ImmediateTxOutcome[A] < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    withIsolatedLease { (conn, cancelRef) =>
      runImmediateTransaction(conn, cancelRef, action)
    }

  /** Runs `body` inside `client.useIndependentConnection` on an uninterruptible lease fiber while
    * allowing caller interruption to interrupt the inner body fiber cleanly. Before the FIFO gate
    * permit is released, the caller's uninterruptible `Scope.ensure` cancels the inner body fiber
    * and awaits the lease fiber's cleanup (including transaction rollback and pool return). Because
    * `useIndependentConnection` always observes a normal `LeaseOutcome` return, Kyo's connection
    * pool never evicts a healthy `:memory:` session on caller interruption.
    */
  private def withIsolatedLease[A](
      body: (Connection, AtomicRef[LeaseCancelState]) => LeaseOutcome[A] < Async
  ): A < (Async & Abort[EventStoreError]) =
    gate.withPermit {
      closedFlag.get.map { isClosedNow =>
        if isClosedNow then Abort.fail(EventStoreError.StorageError("SQLite database is closed"))
        else
          for
            cancelRef <- AtomicRef.init[LeaseCancelState](LeaseCancelState.Active)
            leaseDone <- Promise.init[Result[SqlException, LeaseOutcome[A]], Any]
            leaseFiberRef <-
              AtomicRef.init[Option[Fiber[Result[SqlException, LeaseOutcome[A]], Any]]](None)
            leaseResult <- Scope.run {
              for
                _ <- Scope.ensure {
                  Async.uninterruptible {
                    for
                      prev <- cancelRef.getAndSet(LeaseCancelState.Cancelled)
                      _ <- prev match
                        case LeaseCancelState.Running(cancelBody) => cancelBody()
                        case LeaseCancelState.Active              => (): Unit < Async
                        case LeaseCancelState.Cancelled           => (): Unit < Async
                      lfOpt <- leaseFiberRef.get
                      _ <- lfOpt match
                        case Some(lf) =>
                          lf.getResult.map {
                            case Result.Success(Result.Success(lo)) if lo.teardownRequired =>
                              teardownDatabase
                            case _ => (): Unit < Async
                          }
                        case None => (): Unit < Async
                    yield ()
                  }
                }
                _ <- Async.uninterruptible {
                  for
                    lf <- Fiber.initUnscoped {
                      Abort
                        .run[SqlException] {
                          client.useIndependentConnection { conn =>
                            ensureSessionHealthy(conn).map {
                              case Result.Failure((err, teardown)) =>
                                LeaseOutcome[A](Result.fail(err), teardownRequired = teardown)
                              case Result.Panic(cause) =>
                                LeaseOutcome[A](Result.panic(cause), teardownRequired = false)
                              case Result.Success(_) =>
                                body(conn, cancelRef)
                            }
                          }
                        }
                        .map(res => leaseDone.completeDiscard(Result.succeed(res)).map(_ => res))
                    }
                    _ <- leaseFiberRef.set(Some(lf))
                  yield ()
                }
                res <- leaseDone.get
              yield res
            }
            out <- leaseResult match
              case Result.Success(leaseOutcome) =>
                finalizeLeaseOutcome(leaseOutcome)
              case Result.Failure(sqlErr) =>
                Abort.fail(EventStoreError.StorageError(sqlErr.message))
              case Result.Panic(err) => Abort.panic(err)
          yield out
      }
    }

  private def runBodyInterruptibly[B](
      cancelRef: AtomicRef[LeaseCancelState],
      action: => B < (Async & Abort[EventStoreError])
  ): Result[EventStoreError, B] < Async =
    cancelRef.get.map {
      case LeaseCancelState.Cancelled =>
        Result.panic(new InterruptedException("SQLite operation interrupted")): Result[
          EventStoreError,
          B
        ] < Async
      case LeaseCancelState.Active | LeaseCancelState.Running(_) =>
        for
          bf <- Fiber.initUnscoped(Abort.run[EventStoreError](action))
          runningState = LeaseCancelState.Running(() => bf.interrupt.unit)
          registered <- cancelRef.compareAndSet(
            LeaseCancelState.Active,
            runningState
          )
          _ <- if registered then (): Unit < Async else bf.interrupt.unit
          res <- bf.getResult
          _ <- cancelRef.compareAndSet(runningState, LeaseCancelState.Active).unit
        yield res match
          case Result.Success(inner) => inner
          case Result.Panic(err)     => Result.panic(err)
          case Result.Failure(err)   =>
            Result.panic(new IllegalStateException(s"Unexpected fiber failure: $err"))
    }

  private def teardownDatabase: Unit < Async =
    Async.uninterruptible {
      closedFlag
        .set(true)
        .andThen(closeRequested.completeUnitDiscard)
        .andThen(ownerFiber.getResult.unit)
    }

  private def finalizeLeaseOutcome[A](
      outcome: LeaseOutcome[A]
  ): A < (Async & Abort[EventStoreError]) =
    if outcome.teardownRequired then teardownDatabase.andThen(Abort.get(outcome.result))
    else Abort.get(outcome.result)

  private def runImmediateTransaction[A](
      conn: Connection,
      cancelRef: AtomicRef[LeaseCancelState],
      action: Connection => ImmediateTxOutcome[A] < (Async & Abort[EventStoreError])
  ): LeaseOutcome[A] < Async =
    cancelRef.get.map {
      case LeaseCancelState.Cancelled =>
        LeaseOutcome[A](
          Result.panic(new InterruptedException("SQLite transaction interrupted")),
          teardownRequired = false
        ): LeaseOutcome[A] < Async
      case LeaseCancelState.Active | LeaseCancelState.Running(_) =>
        for
          txActive <- AtomicBoolean.init(false)
          outcome <- Scope.run {
            for
              _ <- Scope.ensure {
                Async.uninterruptible {
                  txActive.compareAndSet(true, false).map { stillOpen =>
                    if stillOpen then rollbackSafely(conn).unit
                    else ()
                  }
                }
              }
              beginRes <- Async.uninterruptible {
                Abort
                  .run[SqlException](conn.beginTransaction(Absent, readOnly = false))
                  .map {
                    case Result.Success(_) =>
                      txActive.set(true).map(_ => Result.succeed(()))
                    case Result.Failure(err) =>
                      Result.fail(EventStoreError.StorageError(err.message))
                    case Result.Panic(err) =>
                      Result.panic(err)
                  }
              }
              finalized <- (beginRes match
                case Result.Failure(err) =>
                  LeaseOutcome[A](Result.fail(err), teardownRequired = false): LeaseOutcome[A] <
                    Async
                case Result.Panic(err) =>
                  LeaseOutcome[A](Result.panic(err), teardownRequired = false): LeaseOutcome[A] <
                    Async
                case Result.Success(_) =>
                  for
                    bodyOutcome <- runBodyInterruptibly(cancelRef, action(conn))
                    done <- Async.uninterruptible {
                      bodyOutcome match
                        case Result.Success(ImmediateTxOutcome.Commit(value)) =>
                          cancelRef.get.map {
                            case LeaseCancelState.Cancelled =>
                              rollbackSafely(conn).map { rbOk =>
                                txActive.set(false).map { _ =>
                                  LeaseOutcome[A](
                                    Result.panic(
                                      new InterruptedException("SQLite transaction interrupted")
                                    ),
                                    teardownRequired = !rbOk && isMemoryStorage
                                  )
                                }
                              }
                            case LeaseCancelState.Active | LeaseCancelState.Running(_) =>
                              Abort.run[SqlException](conn.commitTransaction).map {
                                case Result.Success(_) =>
                                  txActive
                                    .set(false)
                                    .map(_ =>
                                      LeaseOutcome(Result.succeed(value), teardownRequired = false)
                                    )
                                case Result.Failure(commitErr) =>
                                  rollbackSafely(conn).map { rbOk =>
                                    txActive.set(false).map { _ =>
                                      LeaseOutcome[A](
                                        Result
                                          .fail(EventStoreError.StorageError(commitErr.message)),
                                        teardownRequired = !rbOk && isMemoryStorage
                                      )
                                    }
                                  }
                                case Result.Panic(err) =>
                                  rollbackSafely(conn).map { rbOk =>
                                    txActive.set(false).map { _ =>
                                      LeaseOutcome[A](
                                        Result.panic(err),
                                        teardownRequired = !rbOk && isMemoryStorage
                                      )
                                    }
                                  }
                              }
                          }
                        case Result.Success(ImmediateTxOutcome.Rollback(value)) =>
                          rollbackSafely(conn).map { rbOk =>
                            txActive.set(false).map { _ =>
                              if rbOk then
                                LeaseOutcome(Result.succeed(value), teardownRequired = false)
                              else
                                LeaseOutcome[A](
                                  Result.fail(
                                    EventStoreError.StorageError(
                                      "SQLite transaction rollback failed"
                                    )
                                  ),
                                  teardownRequired = isMemoryStorage
                                )
                            }
                          }
                        case Result.Failure(err) =>
                          rollbackSafely(conn).map { rbOk =>
                            txActive.set(false).map { _ =>
                              LeaseOutcome[A](
                                Result.fail(err),
                                teardownRequired = !rbOk && isMemoryStorage
                              )
                            }
                          }
                        case Result.Panic(err) =>
                          rollbackSafely(conn).map { rbOk =>
                            txActive.set(false).map { _ =>
                              LeaseOutcome[A](
                                Result.panic(err),
                                teardownRequired = !rbOk && isMemoryStorage
                              )
                            }
                          }
                    }
                  yield done
              )
            yield finalized
          }
        yield outcome
    }

  private def isMemoryStorage: Boolean =
    config.storage match
      case SqliteStorage.Memory     => true
      case SqliteStorage.File(_, _) => false

  private def rollbackSafely(conn: Connection): Boolean < Async =
    Abort
      .run[SqlException](conn.rollbackTransaction)
      .map {
        case Result.Success(_) => true
        case _                 => false
      }

  private def ensureSessionHealthy(
      conn: Connection
  ): Result[(EventStoreError, Boolean), Unit] < Async =
    sessionIdRef.get.map { expectedId =>
      if conn.id == expectedId then Result.unit
      else
        config.storage match
          case SqliteStorage.Memory =>
            Result.fail(
              (
                EventStoreError.StorageError(
                  "in-memory SQLite session was lost and cannot be silently replaced"
                ),
                true
              )
            )
          case SqliteStorage.File(_, journalMode) =>
            Abort
              .run[SqlException] {
                for
                  _ <- conn.simpleExecute("PRAGMA foreign_keys = ON")
                  _ <- conn.simpleExecute(s"PRAGMA busy_timeout = ${config.busyTimeout.millis}")
                  _ <- restoreFileJournalPragmas(conn, journalMode)
                yield ()
              }
              .map {
                case Result.Success(_) =>
                  sessionIdRef.set(conn.id).map(_ => Result.unit)
                case Result.Failure(err) =>
                  Result.fail((EventStoreError.StorageError(err.message), false))
                case Result.Panic(err) =>
                  Result.fail(
                    (
                      EventStoreError.StorageError(Option(err.getMessage).getOrElse(err.toString)),
                      false
                    )
                  )
              }
    }

  private def restoreFileJournalPragmas(
      conn: Connection,
      journalMode: FileJournalMode
  ): Unit < (Async & Abort[SqlException]) =
    journalMode match
      case FileJournalMode.Wal =>
        conn.simpleExecute("PRAGMA synchronous = NORMAL").unit
      case FileJournalMode.Delete =>
        conn.simpleQuery("PRAGMA journal_mode = DELETE").unit
end SqliteDatabase

object SqliteDatabase:
  private val poolAcquireTimeout: Duration = 30.seconds

  private final case class OpenedSession(
      client: SqlClient,
      sessionId: Long
  )

  /** Opens and initializes a `SqliteDatabase` according to `config`.
    *
    * Performs read-only main-file, WAL, and rollback-journal version preflight before opening
    * file-backed databases, configures `foreign_keys`, `busy_timeout`, and file journal mode, and
    * bootstraps the `STRICT` schema idempotently inside `BEGIN IMMEDIATE`.
    */
  def open(config: SqliteConfig): SqliteDatabase < (Async & Abort[SqliteOpenError]) =
    openWith(config, SqliteBackendPort.live)

  /** Opens a `SqliteDatabase` bound to the enclosing Kyo `Scope`, closing it automatically when the
    * scope exits.
    */
  def scoped(config: SqliteConfig): SqliteDatabase < (Async & Scope & Abort[SqliteOpenError]) =
    Scope.acquireRelease(open(config))(_.close)

  private[sqlite] def openWith(
      config: SqliteConfig,
      backend: SqliteBackendPort
  ): SqliteDatabase < (Async & Abort[SqliteOpenError]) =
    for
      _ <- preflightVersionCheck(config)
      url = buildUrl(config.storage)
      sqlConfig = SqlConfig.default
        .maxConnections(1)
        .minConnections(1)
        .acquireTimeout(poolAcquireTimeout)
        .idleTimeout(Duration.Infinity)
      ready <- Promise.init[Result[SqliteOpenError, OpenedSession], Any]
      closeRequested <- Promise.init[Unit, Any]
      gate <- FifoGate.init
      closedFlag <- AtomicBoolean.init(false)
      sessionIdRef <- AtomicLong.init(0L)
      ownerFiberRef <- AtomicRef.init[Option[Fiber[Unit, Any]]](None)
      handedOff <- AtomicBoolean.init(false)
      db <- Scope.run {
        for
          _ <- Scope.ensure {
            Async.uninterruptible {
              handedOff.get.map { ok =>
                if ok then ()
                else
                  ownerFiberRef.get.map {
                    case None        => ()
                    case Some(fiber) =>
                      closeRequested.completeUnitDiscard.andThen(fiber.getResult.unit)
                  }
              }
            }
          }
          ownerFiber <- Async.uninterruptible {
            for
              fiber <- Fiber.initUnscoped {
                val runOwner: Unit < Async = Scope.run {
                  for
                    openRes <- Abort.run[SqlException](backend.open(url, sqlConfig))
                    _ <- openRes match
                      case Result.Panic(err) =>
                        ready.completeDiscard(
                          Result.succeed(Result.fail(PlatformSqliteFiles.mapThrowable(err)))
                        )
                      case Result.Failure(sqlErr) =>
                        ready.completeDiscard(
                          Result.succeed(Result.fail(SqliteOpenError.DriverError(sqlErr.message)))
                        )
                      case Result.Success(client) =>
                        initializeClient(client, config).map {
                          case Result.Failure(openErr) =>
                            ready.completeDiscard(Result.succeed(Result.fail(openErr)))
                          case Result.Panic(err) =>
                            ready.completeDiscard(
                              Result.succeed(Result.fail(PlatformSqliteFiles.mapThrowable(err)))
                            )
                          case Result.Success(sessionId) =>
                            ready
                              .completeDiscard(
                                Result.succeed(Result.succeed(OpenedSession(client, sessionId)))
                              )
                              .andThen(closeRequested.get)
                        }
                  yield ()
                }
                runOwner
              }
              _ <- ownerFiberRef.set(Some(fiber))
            yield fiber
          }
          res <- ready.get
          database <- res match
            case Result.Success(session) =>
              Async.uninterruptible {
                for
                  _ <- sessionIdRef.set(session.sessionId)
                  _ <- handedOff.set(true)
                yield new SqliteDatabase(
                  client = session.client,
                  config = config,
                  gate = gate,
                  closedFlag = closedFlag,
                  sessionIdRef = sessionIdRef,
                  closeRequested = closeRequested,
                  ownerFiber = ownerFiber
                )
              }
            case Result.Failure(err) =>
              Async
                .uninterruptible {
                  closeRequested.completeUnitDiscard.andThen(ownerFiber.getResult.unit)
                }
                .andThen(Abort.fail(err))
            case Result.Panic(err) =>
              Async
                .uninterruptible {
                  closeRequested.completeUnitDiscard.andThen(ownerFiber.getResult.unit)
                }
                .andThen(Abort.panic(err))
        yield database
      }
    yield db

  private def preflightVersionCheck(
      config: SqliteConfig
  ): Unit < (Sync & Abort[SqliteOpenError]) =
    config.storage match
      case SqliteStorage.Memory        => ()
      case SqliteStorage.File(path, _) =>
        Sync.defer(SqliteHeaderGuard.inspect(path)).map {
          case Result.Failure(err)                                        => Abort.fail(err)
          case Result.Panic(err)                                          => Abort.panic(err)
          case Result.Success(SqliteHeaderGuard.PreflightOutcome.Proceed) => ()
          case Result.Success(SqliteHeaderGuard.PreflightOutcome.UnsupportedVersion(found)) =>
            Abort.fail(
              SqliteOpenError.UnsupportedSchemaVersion(
                found = found,
                maxSupported = SqliteSchema.currentSchemaVersion
              )
            )
        }

  private def buildUrl(storage: SqliteStorage): SqlConfig.Url =
    val rawPath = storage match
      case SqliteStorage.Memory        => ":memory:"
      case SqliteStorage.File(path, _) => path.value
    SqlConfig.Url(
      SqlConfig.Address.Local("sqlite", rawPath),
      Absent,
      SqlConfig.Url.Options.default
    )

  private def initializeClient(
      client: SqlClient,
      config: SqliteConfig
  ): Result[SqliteOpenError, Long] < Async =
    Abort
      .run[SqlException] {
        client.useIndependentConnection { conn =>
          initializeConnection(conn, config)
        }
      }
      .map {
        case Result.Success(res) => res
        case Result.Failure(err) => Result.fail(SqliteOpenError.DriverError(err.message))
        case Result.Panic(err)   => Result.fail(PlatformSqliteFiles.mapThrowable(err))
      }

  private def initializeConnection(
      conn: Connection,
      config: SqliteConfig
  ): Result[SqliteOpenError, Long] < Async =
    Abort
      .run[SqliteOpenError] {
        for
          _ <- execOpenSql(conn, "PRAGMA foreign_keys = ON")
          _ <- execOpenSql(conn, s"PRAGMA busy_timeout = ${config.busyTimeout.millis}")
          initialVer <- readUserVersion(conn)
          _ <- ensureSupportedVersion(initialVer)
          _ <- configureJournalMode(conn, config.storage)
          _ <- bootstrapSchema(conn)
        yield conn.id
      }
      .map {
        case Result.Success(id)  => Result.succeed(id)
        case Result.Failure(err) => Result.fail(err)
        case Result.Panic(err)   => Result.fail(PlatformSqliteFiles.mapThrowable(err))
      }

  private def configureJournalMode(
      conn: Connection,
      storage: SqliteStorage
  ): Unit < (Async & Abort[SqliteOpenError]) =
    storage match
      case SqliteStorage.Memory                       => ()
      case SqliteStorage.File(_, FileJournalMode.Wal) =>
        for
          rows <- queryOpenSql(conn, "PRAGMA journal_mode = WAL")
          activeMode <- extractFirstText(rows, "PRAGMA journal_mode = WAL")
          _ <- requireJournalMode(activeMode, "wal", "WAL")
          _ <- execOpenSql(conn, "PRAGMA synchronous = NORMAL")
        yield ()
      case SqliteStorage.File(_, FileJournalMode.Delete) =>
        for
          rows <- queryOpenSql(conn, "PRAGMA journal_mode = DELETE")
          activeMode <- extractFirstText(rows, "PRAGMA journal_mode = DELETE")
          _ <- requireJournalMode(activeMode, "delete", "DELETE")
        yield ()

  private def requireJournalMode(
      activeMode: String,
      expectedLower: String,
      label: String
  ): Unit < Abort[SqliteOpenError] =
    if activeMode.toLowerCase == expectedLower then ()
    else
      Abort.fail(
        SqliteOpenError.DriverError(
          s"SQLite did not activate $label journal mode (got '$activeMode')"
        )
      )

  private def bootstrapSchema(
      conn: Connection
  ): Unit < (Async & Abort[SqliteOpenError]) =
    for
      _ <- Abort
        .run[SqlException](conn.beginTransaction(Absent, readOnly = false))
        .map {
          case Result.Success(_)   => ()
          case Result.Failure(err) => Abort.fail(SqliteOpenError.DriverError(err.message))
          case Result.Panic(err)   => Abort.fail(PlatformSqliteFiles.mapThrowable(err))
        }
      txOutcome <- Abort.run[SqliteOpenError] {
        for
          schemaVer <- readUserVersion(conn)
          _ <- ensureSupportedVersion(schemaVer)
          _ <- execOpenSql(conn, SqliteSchema.createEventsTableSql)
          _ <- execOpenSql(conn, SqliteSchema.createEventsStreamTypeIndexSql)
          _ <- execOpenSql(conn, SqliteSchema.createCheckpointsTableSql)
          _ <- execOpenSql(conn, SqliteSchema.createSnapshotsTableSql)
          _ <- setInitialUserVersionIfZero(conn, schemaVer)
        yield ()
      }
      _ <- txOutcome match
        case Result.Success(_) =>
          Abort
            .run[SqlException](conn.commitTransaction)
            .map {
              case Result.Success(_)   => ()
              case Result.Failure(err) =>
                Abort
                  .run[SqlException](conn.rollbackTransaction)
                  .andThen(Abort.fail(SqliteOpenError.DriverError(err.message)))
              case Result.Panic(err) =>
                Abort
                  .run[SqlException](conn.rollbackTransaction)
                  .andThen(Abort.fail(PlatformSqliteFiles.mapThrowable(err)))
            }
        case Result.Failure(err) =>
          Abort
            .run[SqlException](conn.rollbackTransaction)
            .andThen(Abort.fail(err))
        case Result.Panic(err) =>
          Abort
            .run[SqlException](conn.rollbackTransaction)
            .andThen(Abort.fail(PlatformSqliteFiles.mapThrowable(err)))
    yield ()

  private def setInitialUserVersionIfZero(
      conn: Connection,
      schemaVer: Int
  ): Unit < (Async & Abort[SqliteOpenError]) =
    if schemaVer == 0 then
      execOpenSql(conn, s"PRAGMA user_version = ${SqliteSchema.currentSchemaVersion}")
    else ()

  private def execOpenSql(
      conn: Connection,
      sql: String
  ): Unit < (Async & Abort[SqliteOpenError]) =
    Abort
      .run[SqlException](conn.simpleExecute(sql))
      .map {
        case Result.Success(_)   => ()
        case Result.Failure(err) => Abort.fail(SqliteOpenError.DriverError(err.message))
        case Result.Panic(err)   => Abort.fail(PlatformSqliteFiles.mapThrowable(err))
      }

  private def queryOpenSql(
      conn: Connection,
      sql: String
  ): Chunk[SqlRow] < (Async & Abort[SqliteOpenError]) =
    Abort
      .run[SqlException](conn.simpleQuery(sql))
      .map {
        case Result.Success(rows) => rows
        case Result.Failure(err)  => Abort.fail(SqliteOpenError.DriverError(err.message))
        case Result.Panic(err)    => Abort.fail(PlatformSqliteFiles.mapThrowable(err))
      }

  private def readUserVersion(conn: Connection): Int < (Async & Abort[SqliteOpenError]) =
    for
      rows <- queryOpenSql(conn, "PRAGMA user_version")
      version <-
        if rows.isEmpty then
          Abort.fail(SqliteOpenError.DriverError("PRAGMA user_version returned no row"))
        else
          Abort
            .run[SqlException](rows(0).decode[Int](0))
            .map {
              case Result.Success(v)   => v
              case Result.Failure(err) => Abort.fail(SqliteOpenError.DriverError(err.message))
              case Result.Panic(err)   => Abort.fail(PlatformSqliteFiles.mapThrowable(err))
            }
    yield version

  private def ensureSupportedVersion(found: Int): Unit < Abort[SqliteOpenError] =
    if found < 0 || found > SqliteSchema.currentSchemaVersion then
      Abort.fail(
        SqliteOpenError.UnsupportedSchemaVersion(
          found = found,
          maxSupported = SqliteSchema.currentSchemaVersion
        )
      )
    else ()

  private def extractFirstText(
      rows: Chunk[SqlRow],
      context: String
  ): String < (Async & Abort[SqliteOpenError]) =
    if rows.isEmpty then Abort.fail(SqliteOpenError.DriverError(s"$context returned no row"))
    else
      Abort
        .run[SqlException](rows(0).decode[String](0))
        .map {
          case Result.Success(s)   => s
          case Result.Failure(err) => Abort.fail(SqliteOpenError.DriverError(err.message))
          case Result.Panic(err)   => Abort.fail(PlatformSqliteFiles.mapThrowable(err))
        }
end SqliteDatabase
