package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Chunk
import kyo.Duration
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.SqlRow
import kyo.SqlServerException
import kyo.Sync
import kyo.Timeout
import kyo.`<`
import kyo.db.Connection
import moonrockz.eventing.AppendResult
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType

/** Connection-wide transaction session coordinator owned by `PgEventStore.withTransaction` or a
  * store-owned transactional `append`.
  *
  * Tracks:
  *   - `rollbackOnly`: set on unrecovered outer SQL errors, `40001`/`40P01` serialization/deadlock
  *     errors anywhere in the transaction, savepoint recovery failures, or interrupted operations.
  *   - `wireTainted`: set if an in-flight wire exchange was interrupted or timed out so cleanup
  *     closes the connection directly rather than returning a desynchronized socket to the pool.
  *   - `exclusiveOwner`: grants `appendInTx` exclusive connection ownership across its savepoint,
  *     inline hook execution, hook drain, and cleanup so any concurrent call on a captured parent
  *     `PgTx` fails promptly instead of interleaving SQL.
  *   - `sqlGate`: fair FIFO serialization gate preventing concurrent fibers on the same open handle
  *     from interleaving wire exchanges on the single PostgreSQL connection.
  */
private[postgres] final class PgTxSession private (
    private[postgres] val conn: Connection,
    private[postgres] val store: PgEventStore,
    private[postgres] val queryTimeout: Duration,
    private val rollbackOnlyFlag: AtomicBoolean,
    private val wireTaintedFlag: AtomicBoolean,
    private val ownershipRef: AtomicRef[PgTxSession.OwnershipState],
    private[postgres] val sqlGate: PgFifoGate
):
  def isRollbackOnly: Boolean < Sync = rollbackOnlyFlag.get

  def markRollbackOnly: Unit < Sync = rollbackOnlyFlag.set(true)

  def isWireTainted: Boolean < Sync = wireTaintedFlag.get

  def markWireTainted: Unit < Sync =
    rollbackOnlyFlag.set(true).andThen(wireTaintedFlag.set(true))

  /** Registers an operation on `conn` if `expectedOwner` matches the current connection-wide
    * exclusive owner and `rollbackOnly` is not set.
    */
  def enterConnectionOp(
      expectedOwner: Option[Long]
  ): Result[EventStoreError, Unit] < Sync =
    rollbackOnlyFlag.get.flatMap { poisoned =>
      if poisoned then
        Result.fail(
          EventStoreError.StorageError(
            "PostgreSQL transaction is marked rollback-only and cannot execute further SQL"
          )
        )
      else
        def loop: Result[EventStoreError, Unit] < Sync =
          ownershipRef.get.flatMap { cur =>
            if cur.exclusiveOwner != expectedOwner then
              Result.fail(
                EventStoreError.StorageError(
                  "PgTx cannot execute SQL while appendInTx or an inline projection owns the transaction connection"
                )
              )
            else
              val next = cur.copy(inFlight = cur.inFlight + 1)
              ownershipRef.compareAndSet(cur, next).flatMap { ok =>
                if ok then Result.unit else loop
              }
          }
        loop
    }

  /** Decrements connection-wide `inFlight` and wakes any pending exclusive-ownership drainer. */
  def exitConnectionOp: Unit < Sync =
    def loop: Unit < Sync =
      ownershipRef.get.flatMap { cur =>
        val remaining = math.max(0, cur.inFlight - 1)
        val shouldWake = remaining == 0 && cur.drainedWaiter.isDefined
        val next = cur.copy(
          inFlight = remaining,
          drainedWaiter = if shouldWake then None else cur.drainedWaiter
        )
        ownershipRef.compareAndSet(cur, next).flatMap { ok =>
          if ok then
            if shouldWake then
              cur.drainedWaiter match
                case Some(p) => p.completeUnitDiscard
                case None    => ()
            else ()
          else loop
        }
      }
    loop

  /** Transfers exclusive connection ownership to `appendInTx` (waiting for any prior in-flight
    * parent statements to finish first) and releases ownership uninterruptibly on exit.
    */
  def withExclusiveOwnership[A](
      body: Long => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    Scope.run {
      for
        claimed <- Promise.init[Unit, Any]
        ownerIdOpt <- Scope.acquireRelease(acquireExclusive(claimed)) {
          case None          => ((): Unit < Async)
          case Some(ownerId) => releaseExclusive(ownerId)
        }
        result <- ownerIdOpt match
          case None =>
            Abort.fail(
              EventStoreError.StorageError(
                "concurrent appendInTx on the same PgTx transaction is not allowed"
              )
            )
          case Some(ownerId) =>
            waitForPriorInFlight(claimed).andThen(body(ownerId))
      yield result
    }

  private def acquireExclusive(
      drainSignal: Promise[Unit, Any]
  ): Option[Long] < Sync =
    def loop: Option[Long] < Sync =
      ownershipRef.get.flatMap { cur =>
        if cur.exclusiveOwner.isDefined then None
        else
          val ownerId = cur.nextOwnerId
          val waiter = if cur.inFlight == 0 then None else Some(drainSignal)
          val next = PgTxSession.OwnershipState(
            exclusiveOwner = Some(ownerId),
            nextOwnerId = ownerId + 1L,
            inFlight = cur.inFlight,
            drainedWaiter = waiter
          )
          ownershipRef.compareAndSet(cur, next).flatMap { ok =>
            if ok then
              if cur.inFlight == 0 then drainSignal.completeUnitDiscard.andThen(Some(ownerId))
              else Some(ownerId)
            else loop
          }
      }
    loop

  private def waitForPriorInFlight(drainSignal: Promise[Unit, Any]): Unit < Async =
    drainSignal.get

  private def releaseExclusive(ownerId: Long): Unit < Async =
    Async.uninterruptible {
      def loop: Unit < Sync =
        ownershipRef.get.flatMap { cur =>
          if cur.exclusiveOwner.contains(ownerId) then
            val next = cur.copy(exclusiveOwner = None, drainedWaiter = None)
            ownershipRef.compareAndSet(cur, next).flatMap { ok =>
              if ok then () else loop
            }
          else ()
        }
      loop
    }

  /** Runs one guarded wire operation under `sqlGate`, enforcing `queryTimeout` and classifying
    * SQL/interruption failures into `rollbackOnly` / `wireTainted` accurately.
    */
  def runWireOp[A](
      poisonSessionOnAnySqlError: Boolean
  )(
      op: Connection => A < (Async & Abort[SqlException])
  ): A < (Async & Abort[EventStoreError]) =
    sqlGate.withPermit {
      for
        tainted <- isWireTainted
        poisoned <- isRollbackOnly
        out <-
          if tainted || poisoned then
            Abort.fail(
              EventStoreError.StorageError(
                "PostgreSQL transaction is marked rollback-only and cannot execute further SQL"
              )
            )
          else
            Scope.run {
              for
                finished <- AtomicBoolean.init(false)
                _ <- Scope.ensure {
                  Async.uninterruptible {
                    finished.get.flatMap { ok =>
                      if ok then ((): Unit < Sync)
                      else markWireTainted
                    }
                  }
                }
                bounded = (
                  if queryTimeout == Duration.Infinity then op(conn)
                  else Async.timeout(queryTimeout)(op(conn))
                ): A < (Async & Abort[SqlException] & Abort[Timeout])
                res <- Abort.run[Timeout](Abort.run[SqlException](bounded))
                value <- res match
                  case Result.Success(Result.Success(v)) =>
                    Async.uninterruptible(finished.set(true).andThen(v))
                  case Result.Success(Result.Failure(sqlErr)) =>
                    val (isRollbackOnlyErr, isTainted) = sqlErr match
                      case srv: SqlServerException =>
                        val info = PgErrors.fromSqlServerException(srv)
                        val cls = PgErrors.classifyServerError(info)
                        val shouldPoison =
                          poisonSessionOnAnySqlError ||
                            cls == PgErrorClass.TransientConcurrency ||
                            cls == PgErrorClass.AbortedTransaction
                        (shouldPoison, false)
                      case _ =>
                        (true, true)
                    val markEffect: Unit < Sync =
                      if isTainted then markWireTainted
                      else if isRollbackOnlyErr then markRollbackOnly
                      else ()
                    Async
                      .uninterruptible(finished.set(true).andThen(markEffect))
                      .andThen(Abort.fail(PgErrors.toStorageError(sqlErr)))
                  case Result.Success(Result.Panic(err)) =>
                    Async
                      .uninterruptible(finished.set(true).andThen(markWireTainted))
                      .andThen(Abort.panic(err))
                  case Result.Failure(_) =>
                    Async
                      .uninterruptible(finished.set(true).andThen(markWireTainted))
                      .andThen(
                        Abort.fail(
                          EventStoreError.StorageError(
                            s"PostgreSQL transaction statement timed out after ${queryTimeout.toMillis}ms"
                          )
                        )
                      )
                  case Result.Panic(err) =>
                    Async
                      .uninterruptible(finished.set(true).andThen(markWireTainted))
                      .andThen(Abort.panic(err))
              yield value
            }
      yield out
    }
end PgTxSession

private[postgres] object PgTxSession:
  final case class OwnershipState(
      exclusiveOwner: Option[Long],
      nextOwnerId: Long,
      inFlight: Int,
      drainedWaiter: Option[Promise[Unit, Any]]
  )

  def init(conn: Connection, store: PgEventStore): PgTxSession < Sync =
    for
      rollbackOnly <- AtomicBoolean.init(false)
      wireTainted <- AtomicBoolean.init(false)
      ownership <- AtomicRef.init(
        OwnershipState(
          exclusiveOwner = None,
          nextOwnerId = 1L,
          inFlight = 0,
          drainedWaiter = None
        )
      )
      gate <- PgFifoGate.init
    yield new PgTxSession(
      conn = conn,
      store = store,
      queryTimeout = store.pool.client.config.queryTimeout,
      rollbackOnlyFlag = rollbackOnly,
      wireTaintedFlag = wireTainted,
      ownershipRef = ownership,
      sqlGate = gate
    )
end PgTxSession

/** Typed PostgreSQL transaction handle exposed to `PgEventStore.withTransaction` callbacks and
  * `PgInlineProjection` hooks.
  *
  * Enforces:
  *   - `PgSqlGuard` on every SQL overload (`PgQuery`, `PgSql`, `RawSql`).
  *   - Native PostgreSQL `$n` parameter binding and JSONB operators (`?`, `?|`, `?&`) via
  *     `Connection.extendedQuery` / `Connection.extendedExecute`.
  *   - Per-handle `Open -> Draining -> Closed` lifecycle with uninterruptible `revokeAndDrain` so
  *     escaped handles fail promptly with `EventStoreError.StorageError`.
  *   - Connection-wide exclusive ownership for `appendInTx` and recursion rejection inside inline
  *     projection hooks.
  */
final class PgTx private (
    private val session: PgTxSession,
    private val allowAppendInTx: Boolean,
    private val expectedExclusiveOwner: Option[Long],
    private val handleRef: AtomicRef[PgTx.HandleState]
):

  /** Returns `true` while this `PgTx` handle is open and has not been revoked. */
  def isActive: Boolean < Sync =
    handleRef.get.map {
      case PgTx.HandleState.Open(_)                                  => true
      case PgTx.HandleState.Draining(_, _) | PgTx.HandleState.Closed => false
    }

  /** Executes a DML/DDL `PgQuery` inside this transaction and returns the affected row count. */
  def execute(query: PgQuery): Long < (Async & Abort[EventStoreError]) =
    executeNative(query.toPgSql.nativeSql, query.params)

  /** Executes a compiled `PgSql` template with `params` inside this transaction. */
  def executePrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    executeNative(sql.nativeSql, params)

  /** Executes a `RawSql` statement with `params` inside this transaction. */
  def executeSql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    executeNative(sql.asString, params)

  /** Executes a `PgQuery` returning rows inside this transaction. */
  def query(query: PgQuery): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    queryNative(query.toPgSql.nativeSql, query.params)

  /** Executes a compiled `PgSql` query with `params` inside this transaction. */
  def queryPrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    queryNative(sql.nativeSql, params)

  /** Executes a `RawSql` query with `params` inside this transaction. */
  def querySql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    queryNative(sql.asString, params)

  /** Executes a `PgQuery` returning at most one row inside this transaction. */
  def queryOne(query: PgQuery): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    this.query(query).map(rows => if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0)))

  /** Executes a compiled `PgSql` query returning at most one row inside this transaction. */
  def queryOnePrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    queryPrepared(sql, params).map(rows =>
      if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0))
    )

  /** Executes a `RawSql` query returning at most one row inside this transaction. */
  def queryOneSql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    querySql(sql, params).map(rows => if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0)))

  /** Loads the durable checkpoint for `projection` inside this transaction. */
  def loadCheckpoint(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    for
      validName <- Abort.get(PgCodec.validatePgText("projection_name", projection.value))
      q = PgQuery
        .sql(
          "SELECT last_seq_id FROM " + session.store.layout.eventProgressionTable +
            " WHERE projection_name = "
        )
        .param(PgParam.Text(validName))
      rowOpt <- queryOne(q)
      pos <- rowOpt match
        case Maybe.Absent =>
          (Maybe.empty: Maybe[GlobalPosition] < (Async & Abort[EventStoreError]))
        case Maybe.Present(row) =>
          PgCodec.readRequiredLong(row, 0).flatMap(Abort.get).flatMap { raw =>
            Abort
              .get(
                GlobalPosition
                  .parse(raw)
                  .mapFailure(e =>
                    EventStoreError.StorageError(s"corrupt checkpoint last_seq_id $raw: $e")
                  )
              )
              .map(Maybe.Present(_))
          }
    yield pos

  /** Atomically upserts the durable checkpoint for `projection` inside this transaction. */
  def saveCheckpoint(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      validName <- Abort.get(PgCodec.validatePgText("projection_name", projection.value))
      now <- session.store.config.clock.now
      nowMs <- Abort.get(PgCodec.validatePgTimestamp(now))
      q = PgQuery
        .sql(
          "INSERT INTO " + session.store.layout.eventProgressionTable +
            " (projection_name, last_seq_id, updated_at) VALUES ("
        )
        .param(PgParam.Text(validName))
        .sql(", ")
        .param(PgParam.Int64(position.toLong))
        .sql(", to_timestamp((")
        .param(PgParam.Int64(nowMs))
        .sql(" / 1000)::double precision) + ((")
        .param(PgParam.Int64(nowMs))
        .sql(
          " % 1000) * INTERVAL '1 millisecond')) " +
            "ON CONFLICT (projection_name) DO UPDATE " +
            "SET last_seq_id = EXCLUDED.last_seq_id, updated_at = EXCLUDED.updated_at"
        )
      _ <- execute(q)
    yield ()

  /** Appends events inside this caller-owned transaction under a full savepoint covering
    * `append_events`, decoding, registered inline projections, hook drain, and deferred
    * `pg_notify`.
    *
    * Forbidden inside an inline projection hook (`EventStoreError.StorageError`).
    */
  def appendInTx(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError]) =
    if !allowAppendInTx then
      Abort.fail(
        EventStoreError.StorageError(
          "appendInTx is forbidden inside an inline projection hook"
        )
      )
    else
      withHandleGuard {
        session.isRollbackOnly.flatMap { poisoned =>
          if poisoned then
            Abort.fail(
              EventStoreError.StorageError(
                "PostgreSQL transaction is marked rollback-only and cannot execute appendInTx"
              )
            )
          else
            for
              prepared <- session.store.prepareAppend(streamId, expectedVersion, events, streamType)
              result <- session.withExclusiveOwnership { ownerId =>
                for
                  taintedNow <- session.isWireTainted
                  poisonedNow <- session.isRollbackOnly
                  res <-
                    if taintedNow || poisonedNow then
                      Abort.fail(
                        EventStoreError.StorageError(
                          "PostgreSQL transaction is marked rollback-only and cannot execute appendInTx"
                        )
                      )
                    else session.store.appendInTxOnSession(session, ownerId, prepared)
                yield res
              }
            yield result
        }
      }

  private def executeNative(
      nativeSql: String,
      params: Chunk[PgParam]
  ): Long < (Async & Abort[EventStoreError]) =
    for
      _ <- Abort.get(PgSqlGuard.validate(nativeSql))
      bound <- Abort.get(PgParam.toBoundValues(params))
      affected <- withConnectionOp {
        // Outer parent PgTx SQL failures abort the PG top-level tx (25P02), so mark rollbackOnly;
        // child inline hooks run under `appendInTx`'s savepoint so only 40001/40P01/transport fail the outer tx.
        session.runWireOp(poisonSessionOnAnySqlError = expectedExclusiveOwner.isEmpty) { conn =>
          conn.extendedExecute(nativeSql, bound)
        }
      }
    yield affected

  private def queryNative(
      nativeSql: String,
      params: Chunk[PgParam]
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    for
      _ <- Abort.get(PgSqlGuard.validate(nativeSql))
      bound <- Abort.get(PgParam.toBoundValues(params))
      rows <- withConnectionOp {
        session.runWireOp(poisonSessionOnAnySqlError = expectedExclusiveOwner.isEmpty) { conn =>
          conn.extendedQuery(nativeSql, bound)
        }
      }
    yield rows

  private def withHandleGuard[A](
      body: => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    Scope.run {
      for
        entered <- Scope.acquireRelease(enterHandle)(ok =>
          if ok then exitHandle else ((): Unit < Async)
        )
        res <-
          if !entered then
            Abort.fail(EventStoreError.StorageError("PgTx handle has been revoked or closed"))
          else body
      yield res
    }

  private def withConnectionOp[A](
      body: => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    withHandleGuard {
      Scope.run {
        for
          enteredConn <- Scope.acquireRelease(session.enterConnectionOp(expectedExclusiveOwner)) {
            case Result.Success(_)                   => session.exitConnectionOp
            case Result.Failure(_) | Result.Panic(_) => ((): Unit < Sync)
          }
          res <- enteredConn match
            case Result.Failure(err) => Abort.fail(err)
            case Result.Panic(cause) => Abort.panic(cause)
            case Result.Success(_)   => body
        yield res
      }
    }

  private def enterHandle: Boolean < Sync =
    handleRef.get.flatMap {
      case cur @ PgTx.HandleState.Open(inFlight) =>
        val next = PgTx.HandleState.Open(inFlight + 1)
        handleRef.compareAndSet(cur, next).flatMap { ok =>
          if ok then true else enterHandle
        }
      case PgTx.HandleState.Draining(_, _) | PgTx.HandleState.Closed => false
    }

  private def exitHandle: Unit < Async =
    Async.uninterruptible {
      def loop: Unit < Sync =
        handleRef.get.flatMap {
          case cur @ PgTx.HandleState.Open(inFlight) =>
            val next = PgTx.HandleState.Open(math.max(0, inFlight - 1))
            handleRef.compareAndSet(cur, next).flatMap { ok =>
              if ok then () else loop
            }
          case cur @ PgTx.HandleState.Draining(inFlight, drained) =>
            val remaining = math.max(0, inFlight - 1)
            if remaining == 0 then
              handleRef.compareAndSet(cur, PgTx.HandleState.Closed).flatMap { ok =>
                if ok then drained.completeUnitDiscard else loop
              }
            else
              val next = PgTx.HandleState.Draining(remaining, drained)
              handleRef.compareAndSet(cur, next).flatMap { ok =>
                if ok then () else loop
              }
          case PgTx.HandleState.Closed => ()
        }
      loop
    }

  /** Permanently revokes this `PgTx` handle and uninterruptibly waits until every in-flight
    * operation started through it has drained before returning.
    */
  private[postgres] def revokeAndDrain: Unit < Async =
    Async.uninterruptible {
      Promise.init[Unit, Any].flatMap { drained =>
        def transition: Option[Promise[Unit, Any]] < Sync =
          handleRef.get.flatMap {
            case cur @ PgTx.HandleState.Open(0) =>
              handleRef.compareAndSet(cur, PgTx.HandleState.Closed).flatMap { ok =>
                if ok then None else transition
              }
            case cur @ PgTx.HandleState.Open(inFlight) =>
              val next = PgTx.HandleState.Draining(inFlight, drained)
              handleRef.compareAndSet(cur, next).flatMap { ok =>
                if ok then Some(drained) else transition
              }
            case PgTx.HandleState.Draining(_, existing) =>
              Some(existing)
            case PgTx.HandleState.Closed =>
              None
          }

        transition.flatMap {
          case None          => ((): Unit < Async)
          case Some(promise) => promise.get
        }
      }
    }
end PgTx

private[postgres] object PgTx:
  enum HandleState:
    case Open(inFlight: Int)
    case Draining(inFlight: Int, drained: Promise[Unit, Any])
    case Closed

  def init(
      session: PgTxSession,
      allowAppendInTx: Boolean,
      expectedExclusiveOwner: Option[Long]
  ): PgTx < Sync =
    AtomicRef
      .init[HandleState](HandleState.Open(0))
      .map(ref => new PgTx(session, allowAppendInTx, expectedExclusiveOwner, ref))
end PgTx
