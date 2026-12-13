package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Clock
import kyo.Instant
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.Sync
import kyo.test.*

class EventStoreContractTest extends Test[Any]:
  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamType(raw: String): StreamType =
    StreamType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustProjection(raw: String): ProjectionName =
    ProjectionName
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustBatchSize(raw: Int): BatchSize =
    BatchSize
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustGlobalPosition(raw: Long): GlobalPosition =
    GlobalPosition
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  "ReadStreamOptions and ReadAllOptions" - {
    "provide defaults and return updated copies without mutating originals" in {
      val s0 = ReadStreamOptions.default
      assert(s0.fromVersion == Maybe.empty)
      assert(s0.direction == ReadDirection.Forward)
      assert(s0.batchSize == Maybe.empty)

      val v2 = mustStreamVersion(2L)
      val bs = mustBatchSize(10)
      val s1 = s0
        .withFromVersion(Maybe.Present(v2))
        .withDirection(ReadDirection.Backward)
        .withBatchSize(Maybe.Present(bs))
      assert(s1.fromVersion == Maybe.Present(v2))
      assert(s1.direction == ReadDirection.Backward)
      assert(s1.batchSize == Maybe.Present(bs))
      assert(s0 == ReadStreamOptions.default)

      val a0 = ReadAllOptions.default
      assert(a0.afterPosition == Maybe.empty)
      assert(a0.streamType == Maybe.empty)
      assert(a0.batchSize == Maybe.empty)

      val p5 = mustGlobalPosition(5L)
      val st = mustStreamType("account")
      val a1 = a0
        .withAfterPosition(Maybe.Present(p5))
        .withStreamType(Maybe.Present(st))
        .withBatchSize(Maybe.Present(bs))
      assert(a1.afterPosition == Maybe.Present(p5))
      assert(a1.streamType == Maybe.Present(st))
      assert(a1.batchSize == Maybe.Present(bs))
      assert(a0 == ReadAllOptions.default)
    }
  }

  "EventStoreError, AppendResult, and Snapshot" - {
    "construct defaults and support exhaustive matching without inspecting messages" in {
      val streamId = mustStreamId("account-1")
      val eventId = mustEventId("evt-1")
      val eventType = mustEventType("account.opened.v1")
      val ts = mustTimestamp(1000L)
      val payload = Payload.Json(Structure.Value.Str("ok"))

      val snap = Snapshot(
        streamId = streamId,
        streamVersion = StreamVersion.first,
        payload = payload,
        recordedAt = ts
      )
      assert(snap.schemaVersion == SchemaVersion.first)
      assert(snap.streamVersion == StreamVersion.first)
      assert(snap.recordedAt == ts)

      val stored = StoredEvent(
        eventId = eventId,
        streamId = streamId,
        streamVersion = StreamVersion.first,
        globalPosition = GlobalPosition.first,
        eventType = eventType,
        recordedAt = ts,
        data = payload
      )
      val receipt = AppendResult(
        streamId = streamId,
        nextExpectedVersion = Maybe.Present(StreamVersion.first),
        lastGlobalPosition = Maybe.Present(GlobalPosition.first),
        recordedEvents = Chunk(stored)
      )
      assert(receipt.recordedEvents == Chunk(stored))

      val err: EventStoreError =
        EventStoreError.ConcurrencyConflict(
          streamId = streamId,
          expected = ExpectedVersion.NoStream,
          actual = Maybe.Present(StreamVersion.first)
        )
      val label = err match
        case EventStoreError.ConcurrencyConflict(id, exp, act) =>
          assert(id == streamId)
          assert(exp == ExpectedVersion.NoStream)
          assert(act == Maybe.Present(StreamVersion.first))
          "conflict"
        case EventStoreError.DuplicateEventId(_, _) => "dup"
        case EventStoreError.CodecError(_)          => "codec"
        case EventStoreError.InvalidStream(_, _)    => "invalid"
        case EventStoreError.StorageError(_)        => "storage"
      assert(label == "conflict")
    }
  }

  "EventClock and IdGenerator" - {
    "return deterministic values for fixed and explicit Sync constructors" in {
      val ts = mustTimestamp(42_000L)
      val fixedClock = EventClock.fixed(ts)
      val fixedId = IdGenerator.fixed(mustEventId("evt-fixed"))

      for
        t1 <- fixedClock.now
        t2 <- fixedClock.now
        id1 <- fixedId.next
        id2 <- fixedId.next
        counter <- AtomicInt.init(0)
        customClock = EventClock(counter.incrementAndGet.map(n => mustTimestamp(n.toLong * 10L)))
        c1 <- customClock.now
        c2 <- customClock.now
        customGen = IdGenerator(counter.incrementAndGet.map(n => mustEventId(s"gen-$n")))
        g1 <- customGen.next
      yield
        assert(t1 == ts)
        assert(t2 == ts)
        assert(id1 == mustEventId("evt-fixed"))
        assert(id2 == mustEventId("evt-fixed"))
        assert(c1 == mustTimestamp(10L))
        assert(c2 == mustTimestamp(20L))
        assert(g1 == mustEventId("gen-3"))
    }

    "convert Kyo Clock instants totally including Instant.Min, negative, post-2262, Long.MaxValue - 1, Long.MaxValue, and Instant.Max" in {
      val maxTs = mustTimestamp(Long.MaxValue)
      val lastValidInstant = Instant.fromJava(java.time.Instant.ofEpochMilli(Long.MaxValue))
      val maxMinusOneInstant = Instant.fromJava(java.time.Instant.ofEpochMilli(Long.MaxValue - 1L))
      val post2262Instant = Instant.fromJava(java.time.Instant.ofEpochMilli(10_000_000_000_000L))
      val minusOneMs = Instant.fromJava(java.time.Instant.ofEpochMilli(-1L))
      val plus123Ms = Instant.fromJava(java.time.Instant.ofEpochMilli(123L))

      Clock.withTimeControl { control =>
        for
          _ <- control.set(Instant.Min)
          atMin <- EventClock.fromKyoClock.now
          _ <- control.set(minusOneMs)
          atNeg <- EventClock.fromKyoClock.now
          _ <- control.set(Instant.Epoch)
          atEpoch <- EventClock.fromKyoClock.now
          _ <- control.set(plus123Ms)
          at123 <- EventClock.fromKyoClock.now
          _ <- control.set(post2262Instant)
          atPost2262 <- EventClock.fromKyoClock.now
          _ <- control.set(maxMinusOneInstant)
          atMaxMinusOne <- EventClock.fromKyoClock.now
          _ <- control.set(lastValidInstant)
          atMaxValid <- EventClock.fromKyoClock.now
          _ <- control.set(Instant.Max)
          atMax <- EventClock.fromKyoClock.now
        yield
          assert(atMin == Timestamp.zero)
          assert(atNeg == Timestamp.zero)
          assert(atEpoch == Timestamp.zero)
          assert(at123 == mustTimestamp(123L))
          assert(atPost2262 == mustTimestamp(10_000_000_000_000L))
          assert(atMaxMinusOne == mustTimestamp(Long.MaxValue - 1L))
          assert(atMaxValid == maxTs)
          assert(atMax == maxTs)
      }
    }
  }

  "RetryPolicy" - {
    "enforces positive attempt bounds and exposes noRetry and default presets" in {
      assert(RetryPolicy.parse(-1) == Result.Failure(RetryPolicyError.NonPositiveMaxAttempts(-1)))
      assert(RetryPolicy.parse(0) == Result.Failure(RetryPolicyError.NonPositiveMaxAttempts(0)))
      assert(RetryPolicy.parse(1) == Result.Success(RetryPolicy.noRetry))
      assert(RetryPolicy.noRetry.maxAttempts == 1)
      assert(RetryPolicy.default.maxAttempts == 3)
      assert(RetryPolicy.parse(3) == Result.Success(RetryPolicy.default))
    }
  }

  "Polymorphic EventStore, CheckpointStore, and SnapshotStore traits" - {
    "execute polymorphically without concrete adapter types" in {
      def useStores(
          store: EventStore,
          checkpoints: CheckpointStore,
          snapshots: SnapshotStore
      ): (Maybe[StreamVersion], Maybe[GlobalPosition], Maybe[Snapshot]) <
        (Async & Abort[EventStoreError]) =
        val sid = mustStreamId("poly-1")
        val proj = mustProjection("poly-proj")
        val snap = Snapshot(
          streamId = sid,
          streamVersion = StreamVersion.first,
          payload = Payload.Json(Structure.Value.Integer(1L)),
          recordedAt = mustTimestamp(100L)
        )
        for
          v0 <- store.streamVersion(sid)
          _ <- checkpoints.save(proj, GlobalPosition.first)
          cp <- checkpoints.load(proj)
          _ <- snapshots.save(snap)
          sn <- snapshots.load(sid)
        yield (v0, cp, sn)

      for
        cpRef <- AtomicRef.init(Map.empty[ProjectionName, GlobalPosition])
        snRef <- AtomicRef.init(Map.empty[StreamId, Snapshot])
        stubStore = new EventStore:
          def append(
              streamId: StreamId,
              expectedVersion: ExpectedVersion,
              events: Chunk[ProposedEvent],
              streamType: Maybe[StreamType]
          ): AppendResult < (Async & Abort[EventStoreError]) =
            AppendResult(streamId, Maybe.empty, Maybe.empty, Chunk.empty)
          def readStream(
              streamId: StreamId,
              options: ReadStreamOptions
          ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
            Chunk.empty
          def readAll(
              options: ReadAllOptions
          ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
            Chunk.empty
          def streamVersion(
              streamId: StreamId
          ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
            Maybe.empty
        stubCp = new CheckpointStore:
          def load(
              projection: ProjectionName
          ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
            cpRef.get.map(m => Maybe.fromOption(m.get(projection)))
          def save(
              projection: ProjectionName,
              position: GlobalPosition
          ): Unit < (Async & Abort[EventStoreError]) =
            cpRef.updateAndGet(_.updated(projection, position)).unit
        stubSn = new SnapshotStore:
          def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
            snRef.get.map(m => Maybe.fromOption(m.get(streamId)))
          def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
            snRef.updateAndGet(_.updated(snapshot.streamId, snapshot)).unit
        res <- Abort.run[EventStoreError](useStores(stubStore, stubCp, stubSn))
      yield
        val expectedSnap = Snapshot(
          streamId = mustStreamId("poly-1"),
          streamVersion = StreamVersion.first,
          payload = Payload.Json(Structure.Value.Integer(1L)),
          recordedAt = mustTimestamp(100L)
        )
        assert(
          res == Result.Success(
            (Maybe.empty, Maybe.Present(GlobalPosition.first), Maybe.Present(expectedSnap))
          )
        )
    }
  }
end EventStoreContractTest
