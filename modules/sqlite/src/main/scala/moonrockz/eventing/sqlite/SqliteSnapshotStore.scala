package moonrockz.eventing.sqlite

import kyo.Abort
import kyo.Async
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.SqlException
import kyo.`<`
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Snapshot
import moonrockz.eventing.SnapshotStore
import moonrockz.eventing.StreamId

/** Durable SQLite implementation of `SnapshotStore` backed by a `SqliteDatabase`.
  *
  * Validates and encodes the snapshot before acquiring a write transaction (so invalid payloads
  * fail with `EventStoreError.CodecError` without disturbing prior snapshots), then persists the
  * latest snapshot in the `STRICT` `eventing_snapshots` table via an atomic `BEGIN IMMEDIATE`
  * upsert preserving both `Payload.Json` and `Payload.Binary`.
  */
final class SqliteSnapshotStore private[sqlite] (
    private val db: SqliteDatabase
) extends SnapshotStore:
  override def load(
      streamId: StreamId
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    db.withConnection { conn =>
      if SqliteFilePath.hasLoneSurrogate(streamId.value) then Maybe.empty
      else
        for
          bound <- Abort.get(SqliteValue.toBoundValues(Chunk(SqliteValue.Text(streamId.value))))
          rows <- Abort
            .run[SqlException](
              conn.extendedQuery(
                s"SELECT ${SqliteRowCodec.selectSnapshotColumnsSql} FROM eventing_snapshots WHERE stream_id = ? LIMIT 1",
                bound
              )
            )
            .map {
              case Result.Success(r)   => r
              case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
              case Result.Panic(err)   => Abort.panic(err)
            }
          snap <-
            if rows.isEmpty then
              Maybe.empty[Snapshot]: Maybe[Snapshot] < (Async & Abort[EventStoreError])
            else
              for
                dtoEither <- SqliteRowCodec.extractSnapshotRow(rows(0))
                dto <- Abort.get(dtoEither)
                decoded <- Abort.get(SqliteRowCodec.decodeSnapshotRow(dto))
              yield Maybe.Present(decoded)
        yield snap
    }

  override def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    for
      rowDto <- Abort.get(SqliteRowCodec.encodeSnapshotRow(snapshot))
      bound <- Abort.get(SqliteValue.toBoundValues(rowDto.toUpsertParams))
      _ <- db.withImmediateTransaction { conn =>
        Abort
          .run[SqlException](
            conn.extendedExecute(
              "INSERT INTO eventing_snapshots (stream_id, stream_version, schema_version, payload_kind, content_type, payload_json, payload_blob, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(stream_id) DO UPDATE SET stream_version = excluded.stream_version, schema_version = excluded.schema_version, payload_kind = excluded.payload_kind, content_type = excluded.content_type, payload_json = excluded.payload_json, payload_blob = excluded.payload_blob, recorded_at = excluded.recorded_at",
              bound
            )
          )
          .map {
            case Result.Success(_)   => ImmediateTxOutcome.Commit(())
            case Result.Failure(err) => Abort.fail(EventStoreError.StorageError(err.message))
            case Result.Panic(err)   => Abort.panic(err)
          }
      }
    yield ()
end SqliteSnapshotStore
