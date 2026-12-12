package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.SqlRow
import kyo.Sync
import kyo.`<`
import kyo.db.Connection
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Payload
import moonrockz.eventing.StoredEvent

/** Scoped SQLite transaction handle passed to `SqliteInlineProjection.apply` inside an active
  * `BEGIN IMMEDIATE` append transaction.
  *
  * Operates directly on the already-owned transaction connection without re-acquiring the outer
  * `SqliteDatabase` gate, blocks transaction-control and multi-statement SQL via `SqliteSqlGuard`,
  * and atomically revokes and drains all admitted statements before the next hook, commit, or
  * rollback proceeds. Any call attempted after revocation aborts with
  * `EventStoreError.StorageError`.
  *
  * Inline projection hooks MUST use this handle and MUST NOT call outer `SqliteDatabase`,
  * `SqliteEventStore`, `SqliteCheckpointStore`, or `SqliteSnapshotStore` methods inside `apply`
  * (doing so deadlocks waiting for the outer non-reentrant FIFO gate).
  */
final class SqliteTransaction private (
    private val conn: Connection,
    private val dbClosed: AtomicBoolean,
    private val txState: AtomicRef[SqliteTransaction.TxState],
    private val txGate: FifoGate
):
  import SqliteTransaction.TxState

  /** Executes a parameterized SQL statement (`INSERT`, `UPDATE`, `DELETE`, or DDL) within the
    * active `BEGIN IMMEDIATE` transaction and returns the number of affected rows.
    */
  def execute(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    for
      _ <- Abort.get(SqliteSqlGuard.validate(sql))
      bound <- Abort.get(SqliteValue.toBoundValues(params))
      affected <- withAdmittedSlot {
        Abort
          .run[SqlException](conn.extendedExecute(sql, bound))
          .map {
            case Result.Success(n)   => n
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
      }
    yield affected

  /** Executes a parameterized SQL query within the active `BEGIN IMMEDIATE` transaction and returns
    * all matching rows.
    */
  def query(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    for
      _ <- Abort.get(SqliteSqlGuard.validate(sql))
      bound <- Abort.get(SqliteValue.toBoundValues(params))
      rows <- withAdmittedSlot {
        Abort
          .run[SqlException](conn.extendedQuery(sql, bound))
          .map {
            case Result.Success(r)   => r
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
      }
    yield rows

  /** Executes a parameterized SQL query within the active `BEGIN IMMEDIATE` transaction and returns
    * the first matching row, or `Maybe.Absent` when no rows match.
    */
  def queryOne(
      sql: String,
      params: Chunk[SqliteValue] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    query(sql, params).map(rows => if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0)))

  /** Returns whether this handle is currently in `TxState.Draining` (for deterministic tests). */
  private[sqlite] def isDraining: Boolean < Sync =
    txState.get.map {
      case TxState.Draining(_, _) => true
      case _                      => false
    }

  /** Atomically closes admission on this transaction handle and waits uninterruptibly until every
    * already-admitted SQL operation completes.
    */
  private[sqlite] def revokeAndDrain: Unit < Async =
    Async.uninterruptible {
      for
        freshDrained <- Promise.init[Unit, Any]
        waitPromise <- modifyTxState {
          case TxState.Open(0)            => (TxState.Closed, None)
          case TxState.Open(n)            => (TxState.Draining(n, freshDrained), Some(freshDrained))
          case s @ TxState.Draining(_, p) => (s, Some(p))
          case TxState.Closed             => (TxState.Closed, None)
        }
        _ <- (waitPromise match
          case None    => (): Unit < Async
          case Some(p) => p.get
        )
      yield ()
    }

  private[sqlite] def withAdmittedSlot[A](
      action: => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    for
      admitted <- AtomicBoolean.init(false)
      result <- Scope.run {
        for
          _ <- Scope.ensure {
            Async.uninterruptible {
              admitted.compareAndSet(true, false).map { wasAdmitted =>
                if wasAdmitted then releaseSlot else ()
              }
            }
          }
          granted <- Async.uninterruptible {
            dbClosed.get.map { isClosed =>
              if isClosed then false: Boolean < Sync
              else
                modifyTxState {
                  case TxState.Open(n) => (TxState.Open(n + 1), true)
                  case other           => (other, false)
                }.map { ok =>
                  if ok then admitted.set(true).map(_ => true)
                  else false: Boolean < Sync
                }
            }
          }
          out <-
            if !granted then
              Abort.fail(EventStoreError.StorageError("SQLite transaction is no longer active"))
            else
              txGate.withPermit {
                dbClosed.get.map { isClosedNow =>
                  if isClosedNow then
                    Abort.fail(
                      EventStoreError.StorageError("SQLite transaction is no longer active")
                    )
                  else action
                }
              }
        yield out
      }
    yield result

  private def releaseSlot: Unit < Async =
    modifyTxState {
      case TxState.Open(n) =>
        (TxState.Open(math.max(0, n - 1)), None)
      case TxState.Draining(n, p) =>
        if n <= 1 then (TxState.Closed, Some(p))
        else (TxState.Draining(n - 1, p), None)
      case TxState.Closed =>
        (TxState.Closed, None)
    }.map {
      case None    => ()
      case Some(p) => p.completeUnitDiscard
    }

  private def modifyTxState[B](f: TxState => (TxState, B)): B < Sync =
    txState.get.map { current =>
      val (next, out) = f(current)
      txState.compareAndSet(current, next).map { updated =>
        if updated then out
        else modifyTxState(f)
      }
    }
end SqliteTransaction

private[sqlite] object SqliteTransaction:
  private[sqlite] enum TxState:
    case Open(inFlight: Int)
    case Draining(inFlight: Int, drained: Promise[Unit, Any])
    case Closed
  end TxState

  def create(conn: Connection, dbClosed: AtomicBoolean): SqliteTransaction < Sync =
    for
      txState <- AtomicRef.init[TxState](TxState.Open(0))
      txGate <- FifoGate.init
    yield new SqliteTransaction(conn, dbClosed, txState, txGate)
end SqliteTransaction

/** Open trait for transactional inline projection hooks that execute inside the exact same
  * `BEGIN IMMEDIATE` transaction as `SqliteEventStore.append`.
  *
  * Hooks execute in registration order strictly for newly inserted non-empty batches (never on
  * empty batches, conflicts, duplicates, `InvalidStream`, `CodecError`, or idempotent `EventId`
  * retries). Any error, panic, or caller interruption rolls back both the appended events and all
  * prior inline projection writes atomically.
  */
trait SqliteInlineProjection:
  /** Executes inline projection updates within the active `BEGIN IMMEDIATE` transaction `tx` for
    * the finalized `events` just inserted by `SqliteEventStore.append`.
    */
  def apply(
      tx: SqliteTransaction,
      events: Chunk[StoredEvent[Payload]]
  ): Unit < (Async & Abort[EventStoreError])
end SqliteInlineProjection

object SqliteInlineProjection:
  /** Constructs a `SqliteInlineProjection` from an effectful callback function. */
  def apply(
      fn: (
          SqliteTransaction,
          Chunk[StoredEvent[Payload]]
      ) => Unit < (Async & Abort[EventStoreError])
  ): SqliteInlineProjection =
    new SqliteInlineProjection:
      override def apply(
          tx: SqliteTransaction,
          events: Chunk[StoredEvent[Payload]]
      ): Unit < (Async & Abort[EventStoreError]) =
        fn(tx, events)
end SqliteInlineProjection
