package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Maybe
import kyo.`<`
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.ProjectionName

/** Durable PostgreSQL implementation of `CheckpointStore` backed by the `event_progression` table.
  */
final class PgCheckpointStore private (
    val pool: PgPool,
    val config: PgStoreConfig,
    val layout: PgSchemaLayout
) extends CheckpointStore:

  override def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    for
      validName <- Abort.get(PgCodec.validatePgText("projection_name", projection.value))
      q = PgQuery
        .sql(
          "SELECT last_seq_id FROM " + layout.eventProgressionTable + " WHERE projection_name = "
        )
        .param(PgParam.Text(validName))
      rowOpt <- pool.queryOne(q)
      pos <- rowOpt match
        case Maybe.Absent => (Maybe.empty: Maybe[GlobalPosition] < (Async & Abort[EventStoreError]))
        case Maybe.Present(row) =>
          PgCodec.readRequiredLong(row, 0).flatMap {
            case Left(err)  => Abort.fail(err)
            case Right(raw) =>
              Abort
                .get(
                  GlobalPosition
                    .parse(raw)
                    .left
                    .map(e =>
                      EventStoreError.StorageError(s"corrupt checkpoint last_seq_id $raw: $e")
                    )
                )
                .map(Maybe.Present(_))
          }
    yield pos

  override def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    for
      validName <- Abort.get(PgCodec.validatePgText("projection_name", projection.value))
      now <- config.clock.now
      nowMs <- Abort.get(PgCodec.validatePgTimestamp(now))
      q = PgQuery
        .sql(
          "INSERT INTO " + layout.eventProgressionTable +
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
      _ <- pool.execute(q)
    yield ()
end PgCheckpointStore

object PgCheckpointStore:
  /** Constructs a `PgCheckpointStore` over an already-bootstrapped `PgPool` and `PgStoreConfig`. */
  def apply(pool: PgPool, config: PgStoreConfig): PgCheckpointStore =
    new PgCheckpointStore(pool = pool, config = config, layout = PgSchemaLayout.fromConfig(config))

  /** Idempotently bootstraps the schema and returns a ready `PgCheckpointStore`. */
  def open(
      pool: PgPool,
      config: PgStoreConfig
  ): PgCheckpointStore < (Async & Abort[EventStoreError]) =
    PgSchemaBootstrap.ensureSchema(pool, config).andThen(PgCheckpointStore(pool, config))
end PgCheckpointStore
