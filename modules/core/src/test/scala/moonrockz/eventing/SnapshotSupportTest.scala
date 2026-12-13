package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*

class SnapshotSupportTest extends Test[Any]:
  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustSchemaVersion(raw: Int): SchemaVersion =
    SchemaVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def intCodec(schemaVer: SchemaVersion): SnapshotCodec[Int] =
    SnapshotCodec.instance[Int](schemaVersion = schemaVer)(
      encode = n => Result.succeed(Payload.Json(Structure.Value.Integer(n.toLong))),
      decode = {
        case Payload.Json(Structure.Value.Integer(v)) => Result.succeed(v.toInt)
        case other                                    =>
          Result.fail(
            CodecError.MalformedPayload(
              mustEventType("snapshot.int"),
              s"expected integer payload, got $other"
            )
          )
      }
    )

  "SnapshotPolicy" - {
    "enforces positive intervals and computes shouldSnapshot thresholds" in {
      assert(SnapshotPolicy.every(0) == Result.Failure(SnapshotPolicyError.NonPositiveInterval(0)))
      assert(
        SnapshotPolicy.every(-5) == Result.Failure(SnapshotPolicyError.NonPositiveInterval(-5))
      )
      assert(SnapshotPolicy.every(1) == Result.Success(SnapshotPolicy.always))
      assert(SnapshotPolicy.never.interval == Maybe.empty)
      assert(SnapshotPolicy.always.interval == Maybe.Present(1))

      val v1 = StreamVersion.first
      val v3 = mustStreamVersion(3L)
      val v5 = mustStreamVersion(5L)
      val v8 = mustStreamVersion(8L)

      assert(!SnapshotPolicy.never.shouldSnapshot(Maybe.empty, v5))
      assert(SnapshotPolicy.always.shouldSnapshot(Maybe.empty, v1))
      assert(SnapshotPolicy.always.shouldSnapshot(Maybe.Present(v3), v5))
      assert(!SnapshotPolicy.always.shouldSnapshot(Maybe.Present(v5), v5))
      assert(!SnapshotPolicy.always.shouldSnapshot(Maybe.Present(v8), v5))

      val every3 = SnapshotPolicy
        .every(3)
        .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
      assert(every3.interval == Maybe.Present(3))
      assert(!every3.shouldSnapshot(Maybe.empty, mustStreamVersion(2L)))
      assert(every3.shouldSnapshot(Maybe.empty, v3))
      assert(!every3.shouldSnapshot(Maybe.Present(v3), v5))
      assert(every3.shouldSnapshot(Maybe.Present(v5), v8))
    }
  }

  "SnapshotCodec" - {
    "round-trips snapshots, returns empty on schema mismatch, and errors on malformed matching payload" in {
      val v1Codec = intCodec(SchemaVersion.first)
      val v2Codec = intCodec(mustSchemaVersion(2))
      val sid = mustStreamId("acc-1")
      val ts = mustTimestamp(500L)

      val encoded = v1Codec.encodeSnapshot(sid, mustStreamVersion(4L), 120, ts)
      val snap =
        encoded.fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
      assert(snap.schemaVersion == SchemaVersion.first)
      assert(v1Codec.decodeSnapshot(snap) == Result.Success(Maybe.Present(120)))
      assert(v2Codec.decodeSnapshot(snap) == Result.Success(Maybe.empty))

      val corrupt = snap.copy(payload = Payload.Json(Structure.Value.Str("not-an-int")))
      assert(v1Codec.decodeSnapshot(corrupt).isFailure)
    }
  }

  "SnapshotSource and SnapshotConfig" - {
    "restore matching snapshots, fall back on mismatch or corruption, and propagate store failures" in {
      given SnapshotCodec[Int] = intCodec(mustSchemaVersion(2))
      val sid = mustStreamId("acc-2")
      val otherSid = mustStreamId("acc-other")
      val ts = mustTimestamp(1000L)

      for
        ref <- AtomicRef.init(Maybe.empty[Snapshot])
        store = new SnapshotStore:
          def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
            ref.get
          def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
            ref.set(Maybe.Present(snapshot))
        source = SnapshotSource[Int](store)
        explicitSource = SnapshotSource(store)(using intCodec(SchemaVersion.first))
        rEmpty <- Abort.run[EventStoreError](source.tryRestore(sid))
        _ <- ref.set(
          Maybe.Present(
            Snapshot(
              streamId = sid,
              streamVersion = mustStreamVersion(4L),
              schemaVersion = mustSchemaVersion(2),
              payload = Payload.Json(Structure.Value.Integer(99L)),
              recordedAt = ts
            )
          )
        )
        rMatch <- Abort.run[EventStoreError](source.tryRestore(sid))
        rSchemaMismatch <- Abort.run[EventStoreError](explicitSource.tryRestore(sid))
        _ <- ref.set(
          Maybe.Present(
            Snapshot(
              streamId = otherSid,
              streamVersion = mustStreamVersion(4L),
              schemaVersion = mustSchemaVersion(2),
              payload = Payload.Json(Structure.Value.Integer(99L)),
              recordedAt = ts
            )
          )
        )
        rWrongStream <- Abort.run[EventStoreError](source.tryRestore(sid))
        _ <- ref.set(
          Maybe.Present(
            Snapshot(
              streamId = sid,
              streamVersion = mustStreamVersion(4L),
              schemaVersion = mustSchemaVersion(2),
              payload = Payload.Json(Structure.Value.Str("corrupt")),
              recordedAt = ts
            )
          )
        )
        rCorrupt <- Abort.run[EventStoreError](source.tryRestore(sid))
        failingStore = new SnapshotStore:
          def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
            Abort.fail(EventStoreError.StorageError("disk offline"))
          def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) = ()
        rStoreErr <- Abort.run[EventStoreError](SnapshotSource[Int](failingStore).tryRestore(sid))
      yield
        assert(rEmpty == Result.Success(Maybe.empty))
        assert(rMatch == Result.Success(Maybe.Present((99, mustStreamVersion(4L)))))
        assert(rSchemaMismatch == Result.Success(Maybe.empty))
        assert(rWrongStream == Result.Success(Maybe.empty))
        assert(rCorrupt == Result.Success(Maybe.empty))
        assert(rStoreErr == Result.Failure(EventStoreError.StorageError("disk offline")))
    }

    "respect ReadOnly and ReadWrite SnapshotConfig policies" in {
      given SnapshotCodec[Int] = intCodec(SchemaVersion.first)
      val sid = mustStreamId("acc-cfg")
      val clock = EventClock.fixed(mustTimestamp(777L))

      for
        savedRef <- AtomicRef.init(Chunk.empty[Snapshot])
        store = new SnapshotStore:
          def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
            savedRef.get.map(c => Maybe.fromOption(c.lastOption))
          def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
            savedRef.updateAndGet(_.append(snapshot)).unit
        readOnlyCfg = SnapshotConfig.readOnly[Int](store)
        _ <- Abort.run[EventStoreError](
          readOnlyCfg.maybeSave(sid, Maybe.empty, mustStreamVersion(5L), 50)
        )
        afterReadOnly <- savedRef.get
        rwCfg = SnapshotConfig[Int](store, clock, SnapshotPolicy.always)
        _ <- Abort.run[EventStoreError](
          rwCfg.maybeSave(sid, Maybe.empty, mustStreamVersion(5L), 50)
        )
        afterWrite <- savedRef.get
        every10 = SnapshotPolicy
          .every(10)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        skipCfg = SnapshotConfig[Int](store, clock, every10)
        _ <- Abort.run[EventStoreError](
          skipCfg.maybeSave(sid, Maybe.Present(mustStreamVersion(5L)), mustStreamVersion(8L), 80)
        )
        afterSkip <- savedRef.get
        failingCodec = SnapshotCodec.instance[Int]()(
          encode = _ => Result.fail(CodecError.EncodeFailed("cannot encode snapshot")),
          decode =
            _ => Result.fail(CodecError.MalformedPayload(mustEventType("snapshot.int"), "bad"))
        )
        failCfg = SnapshotConfig[Int](store, clock, SnapshotPolicy.always)(using failingCodec)
        encodeFail <- Abort.run[EventStoreError](
          failCfg.maybeSave(sid, Maybe.empty, mustStreamVersion(9L), 90)
        )
      yield
        assert(readOnlyCfg.policy == SnapshotPolicy.never)
        assert(afterReadOnly.isEmpty)
        assert(rwCfg.policy == SnapshotPolicy.always)
        assert(afterWrite.size == 1)
        assert(afterWrite.headOption.map(_.streamVersion).contains(mustStreamVersion(5L)))
        assert(afterWrite.headOption.map(_.recordedAt).contains(mustTimestamp(777L)))
        assert(afterSkip.size == 1)
        assert(
          encodeFail == Result.Failure(
            EventStoreError.CodecError(CodecError.EncodeFailed("cannot encode snapshot"))
          )
        )
    }
  }
end SnapshotSupportTest
