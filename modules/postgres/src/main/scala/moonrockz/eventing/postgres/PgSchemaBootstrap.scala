package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.AtomicBoolean
import kyo.Chunk
import kyo.Duration
import kyo.Result
import kyo.Scope
import kyo.SqlException
import kyo.SqlServerException
import kyo.Timeout
import kyo.`<`
import kyo.db.Connection
import moonrockz.eventing.EventStoreError

/** Idempotent PostgreSQL schema initializer for `eventing-postgres`.
  *
  * Executes all 7 Marten-inspired DDL statements inside a single transaction on an independent
  * connection guarded by two deterministic transaction advisory locks:
  *   1. `layout.schemaCreationLockKey` (serializing concurrent `CREATE SCHEMA IF NOT EXISTS` across
  *      distinct table prefixes sharing one fresh schema so `pg_namespace` never hits `23505`).
  *   2. `layout.bootstrapLockKey` (serializing DDL and legacy `append_events` migration per
  *      `(schema, tablePrefix)`).
  */
final case class PgSchemaBootstrap(layout: PgSchemaLayout) derives CanEqual:
  /** Idempotently initializes this bootstrap instance's layout against `pool`. */
  def run(pool: PgPool): Unit < (Async & Abort[EventStoreError]) =
    PgSchemaBootstrap.ensureLayout(pool, layout)
end PgSchemaBootstrap

object PgSchemaBootstrap:
  private val appendEventsSavepoint: String = "eventing_bootstrap_fn_sp"
  private val cannotChangeReturnTypeSqlState: String = "42P13"

  /** Idempotently initializes the PostgreSQL schema, tables, constraints, partial index, and
    * `append_events` routine configured by `config`.
    */
  def ensureSchema(
      pool: PgPool,
      config: PgStoreConfig
  ): Unit < (Async & Abort[EventStoreError]) =
    ensureLayout(pool, PgSchemaLayout.fromConfig(config))

  /** Idempotently initializes the PostgreSQL schema objects described by `layout`. */
  def ensureLayout(
      pool: PgPool,
      layout: PgSchemaLayout
  ): Unit < (Async & Abort[EventStoreError]) =
    val timeout = pool.client.config.queryTimeout
    pool.withIndependentConnection(conn => ensureLayoutOnConn(conn, layout, timeout))

  private def runBoundedRaw[A](
      conn: Connection,
      timeout: Duration,
      wireTainted: AtomicBoolean,
      label: String
  )(
      op: Connection => A < (Async & Abort[SqlException])
  ): Result[SqlException, A] < (Async & Abort[EventStoreError]) =
    Scope.run {
      for
        finished <- AtomicBoolean.init(false)
        _ <- Scope.ensure {
          Async.uninterruptible {
            finished.get.flatMap { ok =>
              if ok then ((): Unit < Async)
              else wireTainted.set(true).andThen(Abort.run[SqlException](conn.close).unit)
            }
          }
        }
        bounded = (
          if timeout == Duration.Infinity then op(conn)
          else Async.timeout(timeout)(op(conn))
        ): A < (Async & Abort[SqlException] & Abort[Timeout])
        res <- Abort.run[Timeout](Abort.run[SqlException](bounded))
        value <- res match
          case Result.Success(inner @ Result.Success(_)) =>
            Async.uninterruptible(finished.set(true).andThen(inner))
          case Result.Success(inner @ Result.Failure(sqlErr)) =>
            val cleanup: Unit < Async =
              sqlErr match
                case _: SqlServerException => ((): Unit < Async)
                case _                     =>
                  wireTainted.set(true).andThen(Abort.run[SqlException](conn.close).unit)
            Async.uninterruptible(finished.set(true).andThen(cleanup).andThen(inner))
          case Result.Success(inner @ Result.Panic(_)) =>
            Async.uninterruptible(
              finished
                .set(true)
                .andThen(wireTainted.set(true))
                .andThen(Abort.run[SqlException](conn.close).unit)
                .andThen(inner)
            )
          case Result.Failure(_) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(wireTainted.set(true))
                  .andThen(Abort.run[SqlException](conn.close).unit)
              )
              .andThen(
                Abort.fail(
                  EventStoreError.StorageError(
                    s"PostgreSQL schema bootstrap $label timed out after ${timeout.toMillis}ms"
                  )
                )
              )
          case Result.Panic(err) =>
            Async
              .uninterruptible(
                finished
                  .set(true)
                  .andThen(wireTainted.set(true))
                  .andThen(Abort.run[SqlException](conn.close).unit)
              )
              .andThen(Abort.panic(err))
      yield value
    }

  private def cleanupBootstrapTx(
      conn: Connection,
      timeout: Duration,
      txOpen: AtomicBoolean,
      wireTainted: AtomicBoolean
  ): Unit < Async =
    Async.uninterruptible {
      txOpen.get.flatMap { isOpen =>
        if !isOpen then ((): Unit < Async)
        else
          txOpen
            .set(false)
            .andThen(
              wireTainted.get.flatMap { tainted =>
                if tainted then Abort.run[SqlException](conn.close).unit
                else
                  val rb: Unit < (Async & Abort[SqlException] & Abort[Timeout]) =
                    if timeout == Duration.Infinity then conn.rollbackTransaction
                    else Async.timeout(timeout)(conn.rollbackTransaction)
                  Abort.run[Timeout](Abort.run[SqlException](rb)).flatMap {
                    case Result.Success(Result.Success(_)) => ((): Unit < Async)
                    case _                                 =>
                      wireTainted.set(true).andThen(Abort.run[SqlException](conn.close).unit)
                  }
              }
            )
      }
    }

  private def runSqlUnit(
      conn: Connection,
      timeout: Duration,
      wireTainted: AtomicBoolean,
      label: String
  )(
      op: Connection => Unit < (Async & Abort[SqlException])
  ): Unit < (Async & Abort[EventStoreError]) =
    runBoundedRaw(conn, timeout, wireTainted, label)(op).map {
      case Result.Success(_)      => ()
      case Result.Failure(sqlErr) => Abort.fail(PgPool.mapSqlException(sqlErr))
      case Result.Panic(err)      => Abort.panic(err)
    }

  private def execBoundQuery(
      conn: Connection,
      timeout: Duration,
      wireTainted: AtomicBoolean,
      label: String,
      sql: String,
      params: Chunk[PgParam]
  ): Chunk[kyo.SqlRow] < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(PgParam.toBoundValues(params))
      rows <- runBoundedRaw(conn, timeout, wireTainted, label)(_.extendedQuery(sql, bound)).map {
        case Result.Success(r)      => r
        case Result.Failure(sqlErr) => Abort.fail(PgPool.mapSqlException(sqlErr))
        case Result.Panic(err)      => Abort.panic(err)
      }
    yield rows

  /** Drops a legacy `append_events` routine whose `RETURNS TABLE` row type predates
    * `out_stream_type` (or whose signature differs) before `CREATE OR REPLACE FUNCTION` runs so
    * PostgreSQL does not abort the transaction with `42P13`.
    */
  private def migrateLegacyAppendFunctionIfNeeded(
      conn: Connection,
      layout: PgSchemaLayout,
      timeout: Duration,
      wireTainted: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    val inspectSql =
      "SELECT pg_get_function_result(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1::text AND p.proname = $2::text"
    for
      rows <- execBoundQuery(
        conn,
        timeout,
        wireTainted,
        "routine inspection",
        inspectSql,
        Chunk(PgParam.Text(layout.schema.asString), PgParam.Text(layout.appendEventsFunctionName))
      )
      needsDrop <- checkLegacySignatures(rows, 0)
      _ <-
        if needsDrop then
          runSqlUnit(conn, timeout, wireTainted, "DROP legacy append_events")(
            _.simpleExecute(layout.dropAppendEventsFunctionSql).unit
          )
        else ((): Unit < (Async & Abort[EventStoreError]))
    yield ()

  private def checkLegacySignatures(
      rows: Chunk[kyo.SqlRow],
      idx: Int
  ): Boolean < (Async & Abort[EventStoreError]) =
    if idx >= rows.length then false
    else
      Abort.run[SqlException](rows(idx).decode[String](0)).map {
        case Result.Success(sig) =>
          if !sig.contains("out_stream_type") then true
          else checkLegacySignatures(rows, idx + 1)
        case Result.Failure(sqlErr) => Abort.fail(PgPool.mapSqlException(sqlErr))
        case Result.Panic(err)      => Abort.panic(err)
      }

  /** Installs `createAppendEventsFunctionSql`, using a savepoint fallback if an unexpected `42P13`
    * still occurs so the enclosing bootstrap transaction never enters `25P02`.
    */
  private def installAppendEventsFunction(
      conn: Connection,
      layout: PgSchemaLayout,
      timeout: Duration,
      wireTainted: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- migrateLegacyAppendFunctionIfNeeded(conn, layout, timeout, wireTainted)
      _ <- runSqlUnit(conn, timeout, wireTainted, "SAVEPOINT")(
        _.savepoint(appendEventsSavepoint)
      )
      installRes <- runBoundedRaw(conn, timeout, wireTainted, "CREATE append_events")(
        _.simpleExecute(layout.createAppendEventsFunctionSql).unit
      )
      _ <- installRes match
        case Result.Success(_) =>
          runSqlUnit(conn, timeout, wireTainted, "RELEASE SAVEPOINT")(
            _.releaseSavepoint(appendEventsSavepoint)
          )
        case Result.Failure(server: SqlServerException)
            if server.sqlState == cannotChangeReturnTypeSqlState =>
          for
            _ <- runSqlUnit(conn, timeout, wireTainted, "ROLLBACK TO SAVEPOINT")(
              _.rollbackToSavepoint(appendEventsSavepoint)
            )
            _ <- runSqlUnit(conn, timeout, wireTainted, "RELEASE SAVEPOINT")(
              _.releaseSavepoint(appendEventsSavepoint)
            )
            _ <- runSqlUnit(conn, timeout, wireTainted, "DROP append_events")(
              _.simpleExecute(layout.dropAppendEventsFunctionSql).unit
            )
            _ <- runSqlUnit(conn, timeout, wireTainted, "CREATE append_events")(
              _.simpleExecute(layout.createAppendEventsFunctionSql).unit
            )
          yield ()
        case Result.Failure(sqlErr) =>
          Abort.fail(PgPool.mapSqlException(sqlErr))
        case Result.Panic(err) =>
          Abort.panic(err)
    yield ()

  private def executeDdlRange(
      conn: Connection,
      stmts: Chunk[String],
      idx: Int,
      endExclusive: Int,
      timeout: Duration,
      wireTainted: AtomicBoolean
  ): Unit < (Async & Abort[EventStoreError]) =
    if idx >= endExclusive then ()
    else
      runSqlUnit(conn, timeout, wireTainted, s"DDL statement #${idx + 1}")(
        _.simpleExecute(stmts(idx)).unit
      ).andThen(executeDdlRange(conn, stmts, idx + 1, endExclusive, timeout, wireTainted))

  private def ensureLayoutOnConn(
      conn: Connection,
      layout: PgSchemaLayout,
      timeout: Duration
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      txOpen <- AtomicBoolean.init(false)
      wireTainted <- AtomicBoolean.init(false)
      _ <- Scope.run {
        for
          _ <- Scope.ensure(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
          _ <- Scope.run {
            for
              beginDone <- AtomicBoolean.init(false)
              _ <- Scope.ensure {
                Async.uninterruptible {
                  beginDone.get.flatMap { ok =>
                    if ok then ((): Unit < Async)
                    else wireTainted.set(true).andThen(Abort.run[SqlException](conn.close).unit)
                  }
                }
              }
              beginEff = (
                if timeout == Duration.Infinity then conn.beginTransaction(Absent, readOnly = false)
                else Async.timeout(timeout)(conn.beginTransaction(Absent, readOnly = false))
              ): Unit < (Async & Abort[SqlException] & Abort[Timeout])
              res <- Abort.run[Timeout](Abort.run[SqlException](beginEff))
              _ <- res match
                case Result.Success(Result.Success(_)) =>
                  Async.uninterruptible(beginDone.set(true).andThen(txOpen.set(true)))
                case Result.Success(Result.Failure(sqlErr)) =>
                  Async
                    .uninterruptible(
                      beginDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(Abort.run[SqlException](conn.close).unit)
                    )
                    .andThen(Abort.fail(PgPool.mapSqlException(sqlErr)))
                case Result.Success(Result.Panic(err)) =>
                  Async
                    .uninterruptible(
                      beginDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(Abort.run[SqlException](conn.close).unit)
                    )
                    .andThen(Abort.panic(err))
                case Result.Failure(_) =>
                  Async
                    .uninterruptible(
                      beginDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(Abort.run[SqlException](conn.close).unit)
                    )
                    .andThen(
                      Abort.fail(
                        EventStoreError.StorageError(
                          s"PostgreSQL schema bootstrap BEGIN timed out after ${timeout.toMillis}ms"
                        )
                      )
                    )
                case Result.Panic(err) =>
                  Async
                    .uninterruptible(
                      beginDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(Abort.run[SqlException](conn.close).unit)
                    )
                    .andThen(Abort.panic(err))
            yield ()
          }
          stmts = layout.bootstrapStatements
          _ <- execBoundQuery(
            conn,
            timeout,
            wireTainted,
            "schema advisory lock",
            "SELECT pg_advisory_xact_lock($1::bigint)",
            Chunk(PgParam.Int64(layout.schemaCreationLockKey.toLong))
          )
          _ <- execBoundQuery(
            conn,
            timeout,
            wireTainted,
            "bootstrap advisory lock",
            "SELECT pg_advisory_xact_lock($1::bigint)",
            Chunk(PgParam.Int64(layout.bootstrapLockKey.toLong))
          )
          _ <- executeDdlRange(conn, stmts, 0, stmts.length - 1, timeout, wireTainted)
          _ <- installAppendEventsFunction(conn, layout, timeout, wireTainted)
          _ <- Scope.run {
            for
              commitDone <- AtomicBoolean.init(false)
              _ <- Scope.ensure {
                Async.uninterruptible {
                  commitDone.get.flatMap { ok =>
                    if ok then ((): Unit < Async)
                    else
                      wireTainted
                        .set(true)
                        .andThen(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
                  }
                }
              }
              commitEff = (
                if timeout == Duration.Infinity then conn.commitTransaction
                else Async.timeout(timeout)(conn.commitTransaction)
              ): Unit < (Async & Abort[SqlException] & Abort[Timeout])
              res <- Abort.run[Timeout](Abort.run[SqlException](commitEff))
              _ <- res match
                case Result.Success(Result.Success(_)) =>
                  Async.uninterruptible(commitDone.set(true).andThen(txOpen.set(false)))
                case Result.Success(Result.Failure(sqlErr)) =>
                  Async
                    .uninterruptible(
                      commitDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
                    )
                    .andThen(Abort.fail(PgPool.mapSqlException(sqlErr)))
                case Result.Success(Result.Panic(err)) =>
                  Async
                    .uninterruptible(
                      commitDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
                    )
                    .andThen(Abort.panic(err))
                case Result.Failure(_) =>
                  Async
                    .uninterruptible(
                      commitDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
                    )
                    .andThen(
                      Abort.fail(
                        EventStoreError.StorageError(
                          s"PostgreSQL schema bootstrap COMMIT timed out after ${timeout.toMillis}ms"
                        )
                      )
                    )
                case Result.Panic(err) =>
                  Async
                    .uninterruptible(
                      commitDone
                        .set(true)
                        .andThen(wireTainted.set(true))
                        .andThen(cleanupBootstrapTx(conn, timeout, txOpen, wireTainted))
                    )
                    .andThen(Abort.panic(err))
            yield ()
          }
        yield ()
      }
    yield ()
end PgSchemaBootstrap
