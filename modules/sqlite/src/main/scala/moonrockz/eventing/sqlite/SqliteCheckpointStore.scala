package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.SqlException
import kyo.`<`
import moonrockz.eventing.CheckpointStore
import moonrockz.eventing.CodecError
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.ProjectionName

/** Durable SQLite implementation of `CheckpointStore` backed by a `SqliteDatabase`.
  *
  * Persists projection checkpoints in the `STRICT` `eventing_checkpoints` table using atomic
  * `BEGIN IMMEDIATE` upserts timestamped with the database's injected `EventClock`.
  */
final class SqliteCheckpointStore private[sqlite] (
    private val db: SqliteDatabase
) extends CheckpointStore:
  override def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    db.withConnection { conn =>
      if SqliteFilePath.hasLoneSurrogate(projection.value) then Maybe.empty
      else
        for
          bound <- Abort.get(SqliteValue.toBoundValues(Chunk(SqliteValue.Text(projection.value))))
          rows <- Abort
            .run[SqlException](
              conn.extendedQuery(
                "SELECT global_position FROM eventing_checkpoints WHERE projection_name = ? LIMIT 1",
                bound
              )
            )
            .map {
              case Result.Success(r)   => r
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
            }
          pos <-
            if rows.isEmpty then
              Maybe.empty[GlobalPosition]: Maybe[GlobalPosition] < (Async & Abort[EventStoreError])
            else
              Abort
                .run[SqlException](rows(0).decode[Long](0))
                .map {
                  case Result.Failure(err) =>
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"failed to read SQLite checkpoint global_position: ${err.message}"
                      )
                    )
                  case Result.Panic(err)      => Abort.panic(err)
                  case Result.Success(rawPos) =>
                    Abort.get(
                      GlobalPosition
                        .parse(rawPos)
                        .map(Maybe.Present(_))
                        .left
                        .map(e =>
                          EventStoreError.StorageError(
                            s"corrupt global_position in SQLite checkpoint row: $e"
                          )
                        )
                    )
                }
        yield pos
    }

  override def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    if SqliteFilePath.hasLoneSurrogate(projection.value) then
      Abort.fail(
        EventStoreError.CodecError(
          CodecError.EncodeFailed("projection_name contains a lone UTF-16 surrogate")
        )
      )
    else
      db.withImmediateTransaction { conn =>
        for
          updatedAt <- db.clock.now
          bound <- Abort.get(
            SqliteValue.toBoundValues(
              Chunk(
                SqliteValue.Text(projection.value),
                SqliteValue.Integer(position.toLong),
                SqliteValue.Integer(updatedAt.epochMillis)
              )
            )
          )
          _ <- Abort
            .run[SqlException](
              conn.extendedExecute(
                "INSERT INTO eventing_checkpoints (projection_name, global_position, updated_at) VALUES (?, ?, ?) ON CONFLICT(projection_name) DO UPDATE SET global_position = excluded.global_position, updated_at = excluded.updated_at",
                bound
              )
            )
            .map {
              case Result.Success(_)   => ()
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
            }
        yield ImmediateTxOutcome.Commit(())
      }
end SqliteCheckpointStore
