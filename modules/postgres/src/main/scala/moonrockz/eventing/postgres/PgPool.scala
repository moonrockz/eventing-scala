package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Absent
import kyo.Async
import kyo.AtomicBoolean
import kyo.Chunk
import kyo.Duration
import kyo.Fiber
import kyo.Maybe
import kyo.PostgresClient
import kyo.PostgresConfig
import kyo.Present
import kyo.Promise
import kyo.Result
import kyo.Scope
import kyo.SqlClient
import kyo.SqlConfig
import kyo.SqlException
import kyo.SqlRow
import kyo.SqlServerException
import kyo.Sync
import kyo.Timeout
import kyo.`<`
import kyo.db.Connection
import kyo.internal.postgres.PostgresBackendFactory
import moonrockz.eventing.EventStoreError

/** Internal backend open abstraction allowing tests to verify `PgPool` error handling cleanly. */
private[postgres] trait PgBackendPort:
  def open(
      url: SqlConfig.Url,
      config: SqlConfig
  ): SqlClient < (Async & Scope & Abort[SqlException])
end PgBackendPort

private[postgres] object PgBackendPort:
  val live: PgBackendPort = new PgBackendPort:
    private val factory = new PostgresBackendFactory()
    override def open(
        url: SqlConfig.Url,
        config: SqlConfig
    ): SqlClient < (Async & Scope & Abort[SqlException]) =
      factory.open(url, config)
end PgBackendPort

/** An opened PostgreSQL connection pool built on `kyo-sql-postgres` (pure Scala wire protocol v3
  * over `kyo-net`, zero JDBC).
  *
  * Manages the underlying `kyo.PostgresClient` inside a supervised `Scope.run` owner fiber with
  * idempotent `close`, native `$1`/`?` query execution through `Connection.extendedQuery` /
  * `Connection.extendedExecute`, and explicit independent-connection leasing for transactions and
  * bootstrap.
  */
final class PgPool private (
    private[postgres] val client: PostgresClient,
    val connectionConfig: PgConnectionConfig,
    val poolConfig: PoolConfig,
    private val closedFlag: AtomicBoolean,
    private val closeRequested: Promise[Unit, Any],
    private val ownerFiber: Fiber[Unit, Any]
):

  /** Returns the configured maximum connection count (`PoolConfig.maxConnections`). */
  def maxSize: Int = poolConfig.maxConnections

  /** Returns whether this `PgPool` has been closed. */
  def isClosed: Boolean < Sync = closedFlag.get

  /** Closes the underlying `kyo.PostgresClient` pool idempotently and uninterruptibly. */
  def close: Unit < Async =
    Async.uninterruptible {
      closedFlag
        .set(true)
        .andThen(closeRequested.completeUnitDiscard)
        .andThen(ownerFiber.getResult.unit)
    }

  /** Leases an independent PostgreSQL connection from the pool for `action`, ensuring the pool is
    * open before leasing.
    */
  private[postgres] def withIndependentConnection[A](
      action: Connection => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    closedFlag.get.map { closed =>
      if closed then Abort.fail(EventStoreError.StorageError("PgPool is closed"))
      else
        Abort
          .run[SqlException] {
            client.useIndependentConnection { conn =>
              Abort.run[EventStoreError](action(conn))
            }
          }
          .map {
            case Result.Success(inner) =>
              Abort.get(inner)
            case Result.Failure(sqlErr) =>
              Abort.fail(PgPool.mapSqlException(sqlErr))
            case Result.Panic(err) =>
              Abort.panic(err)
          }
    }

  /** Runs a raw wire operation on an autocommit connection with the pool's configured
    * `queryTimeout`, closing the connection uninterruptibly on timeout, transport failure, panic,
    * or interruption so the pool never reuses a desynchronized wire socket.
    */
  private[postgres] def runBoundedOnConn[A](
      conn: Connection
  )(
      op: Connection => A < (Async & Abort[SqlException])
  ): Result[SqlException, A] < (Async & Abort[EventStoreError]) =
    val timeout = client.config.queryTimeout
    Scope.run {
      for
        finished <- AtomicBoolean.init(false)
        _ <- Scope.ensure {
          Async.uninterruptible {
            finished.get.flatMap { ok =>
              if ok then ((): Unit < Async)
              else Abort.run[SqlException](conn.close).unit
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
                case _                     => Abort.run[SqlException](conn.close).unit
            Async.uninterruptible(finished.set(true).andThen(cleanup).andThen(inner))
          case Result.Success(inner @ Result.Panic(_)) =>
            Async.uninterruptible(
              finished.set(true).andThen(Abort.run[SqlException](conn.close).unit).andThen(inner)
            )
          case Result.Failure(_) =>
            Async
              .uninterruptible(
                finished.set(true).andThen(Abort.run[SqlException](conn.close).unit)
              )
              .andThen(
                Abort.fail(
                  EventStoreError.StorageError(
                    s"PostgreSQL statement timed out after ${timeout.toMillis}ms"
                  )
                )
              )
          case Result.Panic(err) =>
            Async
              .uninterruptible(
                finished.set(true).andThen(Abort.run[SqlException](conn.close).unit)
              )
              .andThen(Abort.panic(err))
      yield value
    }

  private def runBoundedStatement[A](
      action: Connection => A < (Async & Abort[SqlException])
  ): A < (Async & Abort[EventStoreError]) =
    withIndependentConnection { conn =>
      runBoundedOnConn(conn)(action).map {
        case Result.Success(v)      => v
        case Result.Failure(sqlErr) => Abort.fail(PgPool.mapSqlException(sqlErr))
        case Result.Panic(err)      => Abort.panic(err)
      }
    }

  /** Executes a prepared `PgSql` DML statement with bound `PgParam` values and returns affected row
    * count.
    */
  def executePrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(PgParam.toBoundValues(params))
      affected <- runBoundedStatement(_.extendedExecute(sql.nativeSql, bound))
    yield affected

  /** Executes a `PgQuery` DML statement and returns affected row count. */
  def execute(query: PgQuery): Long < (Async & Abort[EventStoreError]) =
    executePrepared(query.toPgSql, query.params)

  /** Executes a `RawSql` DML statement with bound `PgParam` values and returns affected row count.
    */
  def executeSql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Long < (Async & Abort[EventStoreError]) =
    executePrepared(sql.prepare, params)

  /** Executes a prepared `PgSql` query with bound `PgParam` values and returns all matching rows.
    */
  def queryPrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    for
      bound <- Abort.get(PgParam.toBoundValues(params))
      rows <- runBoundedStatement(_.extendedQuery(sql.nativeSql, bound))
    yield rows

  /** Executes a `PgQuery` and returns all matching rows. */
  def query(q: PgQuery): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    queryPrepared(q.toPgSql, q.params)

  /** Executes a `RawSql` query with bound `PgParam` values and returns all matching rows. */
  def querySql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Chunk[SqlRow] < (Async & Abort[EventStoreError]) =
    queryPrepared(sql.prepare, params)

  /** Executes a prepared `PgSql` query and returns the first row, or `Maybe.Absent` when empty. */
  def queryOnePrepared(
      sql: PgSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    queryPrepared(sql, params).map(rows =>
      if rows.isEmpty then Maybe.empty else Maybe.Present(rows(0))
    )

  /** Executes a `PgQuery` and returns the first row, or `Maybe.Absent` when empty. */
  def queryOne(q: PgQuery): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    queryOnePrepared(q.toPgSql, q.params)

  /** Executes a `RawSql` query and returns the first row, or `Maybe.Absent` when empty. */
  def queryOneSql(
      sql: RawSql,
      params: Chunk[PgParam] = Chunk.empty
  ): Maybe[SqlRow] < (Async & Abort[EventStoreError]) =
    queryOnePrepared(sql.prepare, params)
end PgPool

object PgPool:
  /** Builds a structured `SqlConfig.Url` (requiring zero URL percent-encoding for special
    * characters in passwords, usernames, or database names) and `SqlConfig` with attached
    * `PostgresConfig` from validated `PgConnectionConfig` and `PoolConfig`.
    */
  private[postgres] def buildDriverSettings(
      connection: PgConnectionConfig,
      pool: PoolConfig
  ): (SqlConfig.Url, SqlConfig) =
    val address = SqlConfig.Address.Network(
      scheme = "postgres",
      host = connection.host,
      port = connection.port,
      database = connection.database,
      user = Present(connection.user)
    )
    val options = SqlConfig.Url.Options(
      applicationName = Absent,
      connectTimeout = connection.connectTimeout.map(_.toKyoDuration),
      socketTimeout = Absent,
      tlsMode = connection.tlsMode,
      sslRootCert = connection.caCertPath,
      extra = Map.empty
    )
    val url = SqlConfig.Url(
      address = address,
      password = Present(connection.password),
      options = options
    )
    val baseConfig = SqlConfig.default
      .minConnections(pool.minConnections)
      .maxConnections(pool.maxConnections)
      .acquireTimeout(pool.acquireTimeout.toKyoDuration)
    val withQueryTimeout = connection.queryTimeout match
      case Present(qt) => baseConfig.queryTimeout(qt.toKyoDuration)
      case Absent      => baseConfig
    val withTlsMode = connection.tlsMode match
      case Present(mode) => withQueryTimeout.tlsMode(mode)
      case Absent        => withQueryTimeout
    val withCaCert = connection.caCertPath match
      case Present(path) => withTlsMode.caCertPath(path)
      case Absent        => withTlsMode
    val finalConfig =
      if connection.searchPath.isEmpty then withCaCert
      else withCaCert.extension(PostgresConfig(searchPath = connection.searchPath))
    (url, finalConfig)
  end buildDriverSettings

  private[postgres] def mapSqlException(err: SqlException): EventStoreError =
    err match
      case server: SqlServerException =>
        EventStoreError.StorageError(
          s"PostgreSQL error (SQLSTATE ${server.sqlState}): ${server.serverMessage}"
        )
      case other =>
        EventStoreError.StorageError(s"PostgreSQL driver error: ${other.message}")

  /** Opens a new `PgPool` against PostgreSQL using `kyo-sql-postgres`. */
  def open(
      connection: PgConnectionConfig,
      pool: PoolConfig = PoolConfig.default
  ): PgPool < (Async & Abort[EventStoreError]) =
    openWith(connection, pool, PgBackendPort.live)

  /** Opens a `PgPool` bound to the enclosing Kyo `Scope`, closing it automatically on scope exit.
    */
  def scoped(
      connection: PgConnectionConfig,
      pool: PoolConfig = PoolConfig.default
  ): PgPool < (Async & Scope & Abort[EventStoreError]) =
    Scope.acquireRelease(open(connection, pool))(_.close)

  private[postgres] def openWith(
      connection: PgConnectionConfig,
      pool: PoolConfig,
      backend: PgBackendPort
  ): PgPool < (Async & Abort[EventStoreError]) =
    val (url, sqlConfig) = buildDriverSettings(connection, pool)
    for
      ready <- Promise.init[Result[EventStoreError, PostgresClient], Any]
      closeRequested <- Promise.init[Unit, Any]
      closedFlag <- AtomicBoolean.init(false)
      openedFlag <- AtomicBoolean.init(false)
      startGate <- Promise.init[Unit, Any]
      handedOff <- AtomicBoolean.init(false)
      opened <- Scope.run {
        for
          ownerFiber <- Scope.acquireRelease(
            Fiber.initUnscoped {
              val runOwner: Unit < Async =
                startGate.get.andThen {
                  Scope.run {
                    for
                      openRes <- Abort.run[SqlException](backend.open(url, sqlConfig))
                      _ <- openRes match
                        case Result.Panic(err) =>
                          ready.completeDiscard(
                            Result.succeed(
                              Result.fail(
                                EventStoreError.StorageError(
                                  s"PostgreSQL pool initialization failed: ${Option(err.getMessage).getOrElse(err.getClass.getName)}"
                                )
                              )
                            )
                          )
                        case Result.Failure(sqlErr) =>
                          ready.completeDiscard(
                            Result.succeed(Result.fail(mapSqlException(sqlErr)))
                          )
                        case Result.Success(client) =>
                          client match
                            case pgClient: PostgresClient =>
                              openedFlag
                                .set(true)
                                .andThen(
                                  ready.completeDiscard(Result.succeed(Result.succeed(pgClient)))
                                )
                                .andThen(closeRequested.get)
                            case other =>
                              ready.completeDiscard(
                                Result.succeed(
                                  Result.fail(
                                    EventStoreError.StorageError(
                                      s"Expected PostgresClient from PostgresBackendFactory, got ${other.getClass.getName}"
                                    )
                                  )
                                )
                              )
                    yield ()
                  }
                }
              runOwner
            }
          ) { fiber =>
            Async.uninterruptible {
              handedOff.get.flatMap { ok =>
                if ok then ((): Unit < Async)
                else
                  openedFlag.get.flatMap { wasOpened =>
                    if wasOpened then
                      closeRequested.completeUnitDiscard.andThen(fiber.getResult.unit)
                    else
                      closeRequested.completeUnitDiscard
                        .andThen(fiber.interrupt.unit)
                        .andThen(fiber.getResult.unit)
                  }
              }
            }
          }
          _ <- startGate.completeUnitDiscard
          res <- ready.get
          pgPool <- res match
            case Result.Success(pgClient) =>
              Async.uninterruptible {
                handedOff
                  .set(true)
                  .andThen(
                    new PgPool(
                      client = pgClient,
                      connectionConfig = connection,
                      poolConfig = pool,
                      closedFlag = closedFlag,
                      closeRequested = closeRequested,
                      ownerFiber = ownerFiber
                    )
                  )
              }
            case Result.Failure(err) =>
              Async.uninterruptible {
                closeRequested.completeUnitDiscard
                  .andThen(ownerFiber.getResult.unit)
                  .andThen(Abort.fail(err))
              }
            case Result.Panic(cause) =>
              Async.uninterruptible {
                closeRequested.completeUnitDiscard
                  .andThen(ownerFiber.getResult.unit)
                  .andThen(Abort.panic(cause))
              }
        yield pgPool
      }
    yield opened
  end openWith
end PgPool
