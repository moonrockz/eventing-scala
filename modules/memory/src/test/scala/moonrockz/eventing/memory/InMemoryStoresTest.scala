package moonrockz.eventing.memory

import kyo.Chunk
import kyo.Maybe
import kyo.Span
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*

class InMemoryStoresTest extends Test[Any]:
  private def mustProjection(raw: String): ProjectionName =
    ProjectionName
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustGlobalPosition(raw: Long): GlobalPosition =
    GlobalPosition
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustContentType(raw: String): ContentType =
    ContentType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  "InMemoryCheckpointStore and InMemorySnapshotStore" - {
    "persist, overwrite, and isolate checkpoints across sync and async APIs" in {
      val p1 = mustProjection("proj-alpha")
      val p2 = mustProjection("proj-beta")
      val pos1 = mustGlobalPosition(10L)
      val pos2 = mustGlobalPosition(42L)
      val pos3 = mustGlobalPosition(7L)

      for
        store <- InMemoryCheckpointStore.init
        init1 <- store.loadSync(p1)
        _ <- store.saveSync(p1, pos1)
        _ <- store.save(p2, pos3)
        afterSave1 <- store.load(p1)
        afterSave2 <- store.loadSync(p2)
        _ <- store.save(p1, pos2)
        afterOverwrite1 <- store.loadSync(p1)
        stillP2 <- store.load(p2)
      yield
        assert(init1 == Maybe.empty)
        assert(afterSave1 == Maybe.Present(pos1))
        assert(afterSave2 == Maybe.Present(pos3))
        assert(afterOverwrite1 == Maybe.Present(pos2))
        assert(stillP2 == Maybe.Present(pos3))
    }

    "persist, overwrite, isolate snapshots and deep-copy Structure.Value.Bytes on save and load" in {
      val s1 = mustStreamId("snap-1")
      val s2 = mustStreamId("snap-2")
      val rawBytes = Array[Byte](1, 2, 3, 4)

      val snap1 = Snapshot(
        streamId = s1,
        streamVersion = mustStreamVersion(3L),
        schemaVersion = SchemaVersion.first,
        payload = Payload.Json(
          Structure.Value.Record(Chunk("blob" -> Structure.Value.Bytes(Span.fromUnsafe(rawBytes))))
        ),
        recordedAt = Timestamp.zero
      )
      val snap2 = Snapshot(
        streamId = s2,
        streamVersion = StreamVersion.first,
        schemaVersion = SchemaVersion.first,
        payload = Payload.Binary(Chunk[Byte](9, 8, 7), mustContentType("application/octet-stream")),
        recordedAt = Timestamp.zero
      )

      def extractBlob(snap: Snapshot): Array[Byte] =
        snap.payload match
          case Payload.Json(Structure.Value.Record(fs)) =>
            fs.collectFirst { case ("blob", Structure.Value.Bytes(s)) => s.toArrayUnsafe }
              .getOrElse(Array.emptyByteArray)
          case _ => Array.emptyByteArray

      for
        store <- InMemorySnapshotStore.init
        empty1 <- store.loadSync(s1)
        _ <- store.saveSync(snap1)
        _ = rawBytes(0) = 99
        _ <- store.save(snap2)
        loaded1 <- store.load(s1)
        _ = loaded1.foreach(s => extractBlob(s)(1) = 88)
        loaded1Again <- store.loadSync(s1)
        loaded2 <- store.loadSync(s2)
        updated1 = snap1.copy(streamVersion = mustStreamVersion(5L))
        _ <- store.save(updated1)
        afterOverwrite <- store.load(s1)
      yield
        assert(empty1 == Maybe.empty)
        assert(
          loaded1Again.map(s => Chunk.from(extractBlob(s))) == Maybe.Present(
            Chunk[Byte](1, 2, 3, 4)
          )
        )
        assert(loaded2 == Maybe.Present(snap2))
        assert(afterOverwrite.map(_.streamVersion) == Maybe.Present(mustStreamVersion(5L)))
    }
  }

end InMemoryStoresTest
