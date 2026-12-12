package moonrockz.eventing.postgres

import kyo.Abort
import kyo.Async
import kyo.Maybe
import kyo.`<`
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.Snapshot
import moonrockz.eventing.SnapshotStore
import moonrockz.eventing.StreamId

/** Durable PostgreSQL implementation of `SnapshotStore` backed by the `snapshots` table, preserving
  * `'jsonb'`, `'json_raw'` (`\u0000`-bearing JSON), and `'binary'` payloads and checked finite
  * `TIMESTAMPTZ` values.
  */
final class PgSnapshotStore private (
    val pool: PgPool,
    val config: PgStoreConfig,
    val layout: PgSchemaLayout
) extends SnapshotStore:

  override def load(
      streamId: StreamId
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", streamId.value))
      q = PgQuery
        .sql(
          "SELECT stream_id, stream_version, schema_version, payload_kind, data::text, " +
            "data_binary, content_type, " + PgCodec.finiteEpochMillisSql("recorded_at") +
            " FROM " + layout.snapshotsTable + " WHERE stream_id = "
        )
        .param(PgParam.Text(validStreamId))
      rowOpt <- pool.queryOne(q)
      snap <- rowOpt match
        case Maybe.Absent       => (Maybe.empty: Maybe[Snapshot] < (Async & Abort[EventStoreError]))
        case Maybe.Present(row) =>
          PgCodec.decodeSnapshotRow(row).flatMap {
            case Left(err) => Abort.fail(err)
            case Right(s)  => Maybe.Present(s)
          }
    yield snap

  override def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    for
      validStreamId <- Abort.get(PgCodec.validatePgText("stream_id", snapshot.streamId.value))
      recordedAtMs <- Abort.get(PgCodec.validatePgTimestamp(snapshot.recordedAt))
      encoded <- Abort.get(PgEncodedPayload.fromPayload(snapshot.payload))
      q = PgQuery
        .sql(
          "INSERT INTO " + layout.snapshotsTable +
            " (stream_id, stream_version, schema_version, payload_kind, data, data_binary, " +
            "content_type, recorded_at) VALUES ("
        )
        .param(PgParam.Text(validStreamId))
        .sql(", ")
        .param(PgParam.Int64(snapshot.streamVersion.toLong))
        .sql(", ")
        .param(PgParam.Int32(snapshot.schemaVersion.toInt))
        .sql(", ")
        .param(PgParam.Text(encoded.kind.asString))
        .sql(", ")
        .param(PgParam.fromMaybeJson(encoded.dataJson))
        .sql(", ")
        .param(PgParam.fromMaybeBytes(encoded.dataBinary))
        .sql(", ")
        .param(PgParam.fromMaybeText(encoded.contentType))
        .sql(", to_timestamp((")
        .param(PgParam.Int64(recordedAtMs))
        .sql(" / 1000)::double precision) + ((")
        .param(PgParam.Int64(recordedAtMs))
        .sql(
          " % 1000) * INTERVAL '1 millisecond')) " +
            "ON CONFLICT (stream_id) DO UPDATE SET " +
            "stream_version = EXCLUDED.stream_version, " +
            "schema_version = EXCLUDED.schema_version, " +
            "payload_kind = EXCLUDED.payload_kind, " +
            "data = EXCLUDED.data, " +
            "data_binary = EXCLUDED.data_binary, " +
            "content_type = EXCLUDED.content_type, " +
            "recorded_at = EXCLUDED.recorded_at"
        )
      _ <- pool.execute(q)
    yield ()
end PgSnapshotStore

object PgSnapshotStore:
  /** Constructs a `PgSnapshotStore` over an already-bootstrapped `PgPool` and `PgStoreConfig`. */
  def apply(pool: PgPool, config: PgStoreConfig): PgSnapshotStore =
    new PgSnapshotStore(pool = pool, config = config, layout = PgSchemaLayout.fromConfig(config))

  /** Idempotently bootstraps the schema and returns a ready `PgSnapshotStore`. */
  def open(
      pool: PgPool,
      config: PgStoreConfig
  ): PgSnapshotStore < (Async & Abort[EventStoreError]) =
    PgSchemaBootstrap.ensureSchema(pool, config).andThen(PgSnapshotStore(pool, config))
end PgSnapshotStore
