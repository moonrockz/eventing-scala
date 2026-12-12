package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.Chunk
import kyo.Result
import kyo.SqlException
import kyo.SqlServerException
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
    pool.withIndependentConnection(conn => ensureLayoutOnConn(conn, layout))

  private def rollbackQuietly(conn: Connection): Unit < Async =
    Async.uninterruptible {
      Abort.run[SqlException](conn.rollbackTransaction).unit
    }

  private def runSqlUnit(
      action: => Unit < (Async & Abort[SqlException])
  ): Unit < (Async & Abort[EventStoreError]) =
    Abort.run[SqlException](action).map {
      case Result.Success(_)      => ()
      case Result.Failure(sqlErr) => Abort.fail(PgPool.mapSqlException(sqlErr))
      case Result.Panic(err)      => Abort.panic(err)
    }

  private def execBoundQuery(
      conn: Connection,
      sql: String,
      params: Chunk[PgParam]
  ): Chunk[kyo.SqlRow] < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(PgParam.toBoundValues(params))
      rows <- Abort.run[SqlException](conn.extendedQuery(sql, bound)).map {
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
      layout: PgSchemaLayout
  ): Unit < (Async & Abort[EventStoreError]) =
    val inspectSql =
      "SELECT pg_get_function_result(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1::text AND p.proname = $2::text"
    for
      rows <- execBoundQuery(
        conn,
        inspectSql,
        Chunk(PgParam.Text(layout.schema.asString), PgParam.Text(layout.appendEventsFunctionName))
      )
      needsDrop <- checkLegacySignatures(rows, 0)
      _ <-
        if needsDrop then runSqlUnit(conn.simpleExecute(layout.dropAppendEventsFunctionSql).unit)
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
      layout: PgSchemaLayout
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- migrateLegacyAppendFunctionIfNeeded(conn, layout)
      _ <- runSqlUnit(conn.savepoint(appendEventsSavepoint))
      installRes <- Abort.run[SqlException](
        conn.simpleExecute(layout.createAppendEventsFunctionSql).unit
      )
      _ <- installRes match
        case Result.Success(_) =>
          runSqlUnit(conn.releaseSavepoint(appendEventsSavepoint))
        case Result.Failure(server: SqlServerException)
            if server.sqlState == cannotChangeReturnTypeSqlState =>
          for
            _ <- runSqlUnit(conn.rollbackToSavepoint(appendEventsSavepoint))
            _ <- runSqlUnit(conn.releaseSavepoint(appendEventsSavepoint))
            _ <- runSqlUnit(conn.simpleExecute(layout.dropAppendEventsFunctionSql).unit)
            _ <- runSqlUnit(conn.simpleExecute(layout.createAppendEventsFunctionSql).unit)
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
      endExclusive: Int
  ): Unit < (Async & Abort[EventStoreError]) =
    if idx >= endExclusive then ()
    else
      runSqlUnit(conn.simpleExecute(stmts(idx)).unit)
        .andThen(executeDdlRange(conn, stmts, idx + 1, endExclusive))

  private def ensureLayoutOnConn(
      conn: Connection,
      layout: PgSchemaLayout
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      _ <- runSqlUnit(conn.beginTransaction(Absent, readOnly = false))
      outcome <- Abort.run[EventStoreError] {
        val stmts = layout.bootstrapStatements
        for
          _ <- execBoundQuery(
            conn,
            "SELECT pg_advisory_xact_lock($1::bigint)",
            Chunk(PgParam.Int64(layout.schemaCreationLockKey.toLong))
          )
          _ <- execBoundQuery(
            conn,
            "SELECT pg_advisory_xact_lock($1::bigint)",
            Chunk(PgParam.Int64(layout.bootstrapLockKey.toLong))
          )
          _ <- executeDdlRange(conn, stmts, 0, stmts.length - 1)
          _ <- installAppendEventsFunction(conn, layout)
        yield ()
      }
      _ <- outcome match
        case Result.Success(_) =>
          Abort.run[SqlException](conn.commitTransaction).map {
            case Result.Success(_)      => ()
            case Result.Failure(sqlErr) =>
              rollbackQuietly(conn).andThen(Abort.fail(PgPool.mapSqlException(sqlErr)))
            case Result.Panic(err) =>
              rollbackQuietly(conn).andThen(Abort.panic(err))
          }
        case Result.Failure(err) =>
          rollbackQuietly(conn).andThen(Abort.fail(err))
        case Result.Panic(err) =>
          rollbackQuietly(conn).andThen(Abort.panic(err))
    yield ()
end PgSchemaBootstrap
