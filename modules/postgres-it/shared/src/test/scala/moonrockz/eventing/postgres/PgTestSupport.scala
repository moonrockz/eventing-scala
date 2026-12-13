package moonrockz.eventing.postgres

import java.util.concurrent.atomic.AtomicLong
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Clock
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.millis
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.Payload
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.Timestamp
import moonrockz.eventing.testing.FakeClock

/** Shared PostgreSQL integration harness providing isolated per-test `ev_t_<unique>` schemas,
  * schema-namespaced `PgChannelName` / `AdvisoryLockKey` values, and strict `Scope.ensure` schema
  * teardown surfacing cleanup failures visibly.
  */
private[postgres] object PgTestSupport:
  private val schemaSeq = new AtomicLong(0L)

  val defaultStartTimestamp: Timestamp =
    must(Timestamp.parse(1_700_000_000_000L))

  def must[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  /** Builds `PgConnectionConfig` from `EVENTING_PG_*` environment variables. */
  def connectionConfig(
      queryTimeout: Maybe[DurationMillis] = Maybe.Present(must(DurationMillis.parse(15_000L)))
  ): PgConnectionConfig =
    val host = TestPgEnv.get("EVENTING_PG_HOST").filter(_.nonEmpty).getOrElse("127.0.0.1")
    val port = TestPgEnv
      .get("EVENTING_PG_PORT")
      .filter(_.nonEmpty)
      .flatMap(_.toIntOption)
      .getOrElse(
        throw new AssertionError(
          "EVENTING_PG_PORT is not set; run PostgreSQL integration tests via `mise run test:docker`"
        )
      )
    val user = TestPgEnv.get("EVENTING_PG_USER").filter(_.nonEmpty).getOrElse("eventing")
    val password = TestPgEnv.get("EVENTING_PG_PASSWORD").getOrElse("eventing")
    val database = TestPgEnv.get("EVENTING_PG_DATABASE").filter(_.nonEmpty).getOrElse("eventing")
    must(
      PgConnectionConfig.parse(
        host = host,
        port = port,
        user = user,
        password = password,
        database = database,
        connectTimeout = Maybe.Present(must(DurationMillis.parse(10_000L))),
        queryTimeout = queryTimeout
      )
    )

  /** Allocates a unique PostgreSQL schema name prefixed with `ev_t_` (never `pg_`). */
  def nextSchemaName(tag: String = "it"): PgSchemaName < Sync =
    for
      nowMs <- Clock.now.map(_.toJava.toEpochMilli)
      seq <- Sync.defer(schemaSeq.incrementAndGet())
      sanitized = tag.toLowerCase
        .filter(c => (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'))
        .take(12)
      suffix = s"${nowMs % 1_000_000L}_$seq"
      raw = s"ev_t_${if sanitized.isEmpty then "it" else sanitized}_$suffix"
      schema = must(PgSchemaName.parse(raw.take(63)))
    yield schema

  /** Derives a schema-namespaced PostgreSQL `LISTEN`/`NOTIFY` channel name. */
  def channelForSchema(schema: PgSchemaName, suffix: String = "ev"): PgChannelName =
    val cleanSuffix =
      suffix.toLowerCase.filter(c => (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')
    val raw = s"ch_${schema.asString}_$cleanSuffix".take(63)
    must(PgChannelName.parse(raw))

  final case class IsolatedPg(
      connConfig: PgConnectionConfig,
      pool: PgPool,
      storeConfig: PgStoreConfig,
      layout: PgSchemaLayout,
      eventStore: PgEventStore,
      checkpointStore: PgCheckpointStore,
      snapshotStore: PgSnapshotStore,
      clock: FakeClock,
      schema: PgSchemaName,
      channel: Maybe[PgChannelName]
  )

  /** Opens an isolated PostgreSQL schema + bootstrapped stores, executes `body`, and drops the
    * schema via `DROP SCHEMA "<name>" CASCADE` in `Scope.ensure` while surfacing any drop error
    * visibly if `body` succeeded.
    */
  def withIsolatedPg[A](
      tag: String = "it",
      poolConfig: PoolConfig = must(PoolConfig.parse(minConnections = 1, maxConnections = 10)),
      withNotifyChannel: Boolean = false,
      prefix: TablePrefix = TablePrefix.none,
      queryTimeout: Maybe[DurationMillis] = Maybe.Present(must(DurationMillis.parse(15_000L)))
  )(
      body: IsolatedPg => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    val connCfg = connectionConfig(queryTimeout = queryTimeout)
    for
      schema <- nextSchemaName(tag)
      clock <- FakeClock.init(defaultStartTimestamp)
      channelOpt =
        if withNotifyChannel then Maybe.Present(channelForSchema(schema))
        else Maybe.empty
      storeCfg = PgStoreConfig(
        schema = schema,
        tablePrefix = prefix,
        clock = clock.clock,
        notifyChannel = channelOpt
      )
      cleanupErrRef <- AtomicRef.init[Option[EventStoreError]](None)
      result <- Scope.run {
        for
          // Register schema drop BEFORE acquiring pool so LIFO closes pool first, then drops schema.
          _ <- Scope.ensure {
            Async.uninterruptible {
              dropSchemaIfExists(connCfg, schema).flatMap {
                case Result.Success(())  => ((): Unit < Async)
                case Result.Failure(err) => cleanupErrRef.set(Some(err))
                case Result.Panic(cause) =>
                  cleanupErrRef.set(
                    Some(EventStoreError.StorageError(s"schema cleanup panic: ${cause.getMessage}"))
                  )
              }
            }
          }
          pool <- Scope.acquireRelease(PgPool.open(connCfg, poolConfig))(_.close)
          store <- PgEventStore.open(pool, storeCfg)
          checkpoints = PgCheckpointStore(pool, storeCfg)
          snapshots = PgSnapshotStore(pool, storeCfg)
          env = IsolatedPg(
            connConfig = connCfg,
            pool = pool,
            storeConfig = storeCfg,
            layout = store.layout,
            eventStore = store,
            checkpointStore = checkpoints,
            snapshotStore = snapshots,
            clock = clock,
            schema = schema,
            channel = channelOpt
          )
          out <- body(env)
        yield out
      }
      cleanupErr <- cleanupErrRef.get
      finalRes <- cleanupErr match
        case Some(err) => Abort.fail(err)
        case None      => (result: A < (Async & Abort[EventStoreError]))
    yield finalRes

  /** Drops `schema` on a fresh 1-connection pool so cleanup works even if the test pool was closed
    * or exhausted.
    */
  def dropSchemaIfExists(
      connCfg: PgConnectionConfig,
      schema: PgSchemaName
  ): Result[EventStoreError, Unit] < Async =
    val cleanupPoolCfg = must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
    Abort
      .run[EventStoreError] {
        Scope.run {
          for
            pool <- PgPool.scoped(connCfg, cleanupPoolCfg)
            _ <- pool.executeSql(RawSql(s"DROP SCHEMA IF EXISTS ${schema.quoted} CASCADE"))
          yield ()
        }
      }
      .map {
        case Result.Success(_)   => Result.unit
        case Result.Failure(err) => Result.fail(err)
        case Result.Panic(err)   =>
          Result.fail(EventStoreError.StorageError(s"schema cleanup panic: ${err.getMessage}"))
      }

  /** Checks whether `schema` exists in `information_schema.schemata`. */
  def schemaExists(
      connCfg: PgConnectionConfig,
      schema: PgSchemaName
  ): Boolean < (Async & Abort[EventStoreError]) =
    val checkPoolCfg = must(PoolConfig.parse(minConnections = 1, maxConnections = 1))
    Scope.run {
      for
        pool <- PgPool.scoped(connCfg, checkPoolCfg)
        q = PgQuery
          .sql("SELECT 1 FROM information_schema.schemata WHERE schema_name = ")
          .param(PgParam.Text(schema.asString))
        rowOpt <- pool.queryOne(q)
      yield rowOpt.isDefined
    }

  def proposedJson(
      id: String,
      eventType: String,
      amount: Long,
      metadata: EventMetadata = EventMetadata.empty,
      schemaVersion: SchemaVersion = SchemaVersion.first
  ): ProposedEvent =
    ProposedEvent(
      eventId = must(EventId.parse(id)),
      eventType = must(EventType.parse(eventType)),
      schemaVersion = schemaVersion,
      payload = Payload.Json(
        Structure.Value.Record(
          Chunk("amount" -> Structure.Value.Integer(amount))
        )
      ),
      metadata = metadata
    )

  def extractAmount(payload: Payload): Long =
    payload match
      case Payload.Json(Structure.Value.Record(fields)) =>
        fields.find(_._1 == "amount").map(_._2) match
          case Some(Structure.Value.Integer(v)) => v
          case other => throw new AssertionError(s"expected amount integer, got $other")
      case other => throw new AssertionError(s"expected JSON record payload, got $other")

  /** Polls `check` with 25ms intervals up to `maxAttempts` until it returns `true`. */
  def waitUntil(
      maxAttempts: Int = 120
  )(
      check: => Boolean < (Async & Abort[EventStoreError])
  ): Boolean < (Async & Abort[EventStoreError]) =
    def loop(remaining: Int): Boolean < (Async & Abort[EventStoreError]) =
      check.flatMap { ok =>
        if ok then (true: Boolean < (Async & Abort[EventStoreError]))
        else if remaining <= 1 then (false: Boolean < (Async & Abort[EventStoreError]))
        else Async.sleep(25.millis).andThen(loop(remaining - 1))
      }
    loop(maxAttempts)

  /** Advances a `FakeClock` inside an `Abort[EventStoreError]` effect. */
  def advanceClock(
      clock: FakeClock,
      deltaMs: Long
  ): Unit < (Async & Abort[EventStoreError]) =
    Abort.run[moonrockz.eventing.testing.FakeClockError](clock.advance(deltaMs)).map {
      case Result.Success(_)   => ()
      case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.toString))
      case Result.Panic(err)   => Abort.panic(err)
    }

  /** Unwraps an `Abort[EventStoreError]` effect in tests, failing the test with a clear message on
    * failure.
    */
  def expectOk[A](effect: A < (Async & Abort[EventStoreError])): A < Async =
    Abort.run[EventStoreError](effect).map {
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(s"Expected success, got failure: $err")
      case Result.Panic(err)   => throw err
    }

  /** Creates a `FakeClock` + `EventClock` starting at `defaultStartTimestamp`. */
  def initClock: FakeClock < Sync = FakeClock.init(defaultStartTimestamp)
  def fixedClock(ms: Long): EventClock = EventClock.fixed(must(Timestamp.parse(ms)))
  def streamId(raw: String): StreamId = must(StreamId.parse(raw))
  def streamType(raw: String): StreamType = must(StreamType.parse(raw))
end PgTestSupport
