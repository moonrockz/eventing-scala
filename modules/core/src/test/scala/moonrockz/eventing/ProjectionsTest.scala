package moonrockz.eventing

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicInt
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*

class ProjectionsTest extends Test[Any]:
  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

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

  private def mustProjection(raw: String): ProjectionName =
    ProjectionName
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

  private def mustBatchSize(raw: Int): BatchSize =
    BatchSize
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private val v1Type = mustEventType("counter.added.v1")
  private val v2Type = mustEventType("counter.added.v2")

  private given EventCodec[Int] = EventCodec.instance(
    encode = n =>
      Result.succeed(
        EncodedEvent(v2Type, payload = Payload.Json(Structure.Value.Integer(n.toLong)))
      ),
    decode = (et, payload) =>
      (et, payload) match
        case (t, Payload.Json(Structure.Value.Integer(v))) if t == v2Type => Result.succeed(v.toInt)
        case (t, _) => Result.fail(CodecError.UnknownEventType(t))
  )

  private given SnapshotCodec[Int] = SnapshotCodec.instance[Int]()(
    encode = n => Result.succeed(Payload.Json(Structure.Value.Integer(n.toLong))),
    decode = {
      case Payload.Json(Structure.Value.Integer(v)) => Result.succeed(v.toInt)
      case _ => Result.fail(CodecError.MalformedPayload(v2Type, "bad snap"))
    }
  )

  private val sumView: View[Int, Int] = View(initial = 0, evolve = (acc, n) => acc + n)

  private def mkEvent(
      streamId: StreamId,
      ver: Long,
      pos: Long,
      delta: Int,
      streamType: Maybe[StreamType] = Maybe.empty,
      eventType: EventType = v2Type
  ): StoredEvent[Payload] =
    StoredEvent(
      eventId = mustEventId(s"e-$pos"),
      streamId = streamId,
      streamType = streamType,
      streamVersion = mustStreamVersion(ver),
      globalPosition = mustGlobalPosition(pos),
      eventType = eventType,
      recordedAt = mustTimestamp(pos * 10L),
      data = Payload.Json(Structure.Value.Integer(delta.toLong))
    )

  private def readOnlyStore(events: Vector[StoredEvent[Payload]]) =
    AtomicRef.init(Chunk.empty[ReadStreamOptions]).map { readLog =>
      val store = new EventStore:
        def append(
            streamId: StreamId,
            expectedVersion: ExpectedVersion,
            evts: Chunk[ProposedEvent],
            streamType: Maybe[StreamType]
        ): AppendResult < (Async & Abort[EventStoreError]) =
          Abort.fail(EventStoreError.StorageError("read-only"))

        def readStream(
            streamId: StreamId,
            options: ReadStreamOptions
        ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
          readLog.updateAndGet(_.append(options)).map { _ =>
            val filtered = events.filter { e =>
              e.streamId == streamId &&
              options.fromVersion.fold(true)(from => e.streamVersion.toLong >= from.toLong)
            }
            Chunk.from(options.batchSize.fold(filtered)(bs => filtered.take(bs.toInt)))
          }

        def readAll(
            options: ReadAllOptions
        ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
          val filtered = events.filter { e =>
            options.afterPosition.fold(true)(pos => e.globalPosition.toLong > pos.toLong) &&
            options.streamType.fold(true)(st => e.streamType.contains(st))
          }
          Chunk.from(options.batchSize.fold(filtered)(bs => filtered.take(bs.toInt)))

        def streamVersion(
            streamId: StreamId
        ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
          Maybe.fromOption(events.filter(_.streamId == streamId).lastOption.map(_.streamVersion))
      (store, readLog)
    }

  "Projections.projectStream" - {
    "folds stream with pagination and upcaster, and resumes from snapshot tail only" in {
      val sid = mustStreamId("c-1")
      val events = Vector(
        mkEvent(sid, 1L, 1L, 10, eventType = v1Type),
        mkEvent(sid, 2L, 2L, 20),
        mkEvent(sid, 3L, 3L, 30),
        mkEvent(sid, 4L, 4L, 40),
        mkEvent(sid, 5L, 5L, 50)
      )
      val upcaster = Upcaster.forEventType(v1Type, p => Result.succeed((v2Type, p)))

      for
        t1 <- readOnlyStore(events)
        (store, readLog) = t1
        full <- Abort.run[EventStoreError](
          Projections.projectStream(
            store = store,
            streamId = sid,
            view = sumView,
            upcaster = Maybe.Present(upcaster),
            batchSize = Maybe.Present(mustBatchSize(2))
          )
        )
        t2 <- readOnlyStore(events)
        (store2, readLog2) = t2
        snapStore = new SnapshotStore:
          def load(streamId: StreamId) =
            Maybe.Present(
              Snapshot(
                streamId = sid,
                streamVersion = mustStreamVersion(3L),
                payload = Payload.Json(Structure.Value.Integer(60L)),
                recordedAt = mustTimestamp(30L)
              )
            )
          def save(snapshot: Snapshot) = ()
        fromSnap <- Abort.run[EventStoreError](
          Projections.projectStream(
            store = store2,
            streamId = sid,
            view = sumView,
            snapshots = Maybe.Present(SnapshotSource[Int](snapStore))
          )
        )
        readsFull <- readLog.get
        readsSnap <- readLog2.get
      yield
        assert(full == Result.Success(150))
        assert(readsFull.size == 3)
        assert(fromSnap == Result.Success(150))
        assert(readsSnap.size == 1)
        assert(readsSnap.headOption.flatMap(_.fromVersion.toOption).contains(mustStreamVersion(4L)))
    }
  }

  "CatchUpRunner" - {
    "processes batches with category filter, skips empty runs, preserves checkpoint on handler failure, and replays safely on checkpoint-save failure" in {
      val accType = mustStreamType("account")
      val ordType = mustStreamType("order")
      val sAcc = mustStreamId("a-1")
      val sOrd = mustStreamId("o-1")
      val proj = mustProjection("sum-proj")

      val events = Vector(
        mkEvent(sAcc, 1L, 1L, 10, Maybe.Present(accType)),
        mkEvent(sOrd, 1L, 2L, 999, Maybe.Present(ordType)),
        mkEvent(sAcc, 2L, 3L, 20, Maybe.Present(accType)),
        mkEvent(sAcc, 3L, 4L, 30, Maybe.Present(accType)),
        mkEvent(sAcc, 4L, 5L, 40, Maybe.Present(accType))
      )

      for
        t <- readOnlyStore(events)
        (store, _) = t
        cpRef <- AtomicRef.init(Maybe.empty[GlobalPosition])
        failSaveOnce <- AtomicInt.init(1)
        failHandlerOnPos <- AtomicRef.init[Maybe[GlobalPosition]](
          Maybe.Present(mustGlobalPosition(5L))
        )
        seenPositions <- AtomicRef.init(Set.empty[GlobalPosition])
        totalSum <- AtomicInt.init(0)
        handlerCalls <- AtomicInt.init(0)

        checkpoints = new CheckpointStore:
          def load(projection: ProjectionName) = cpRef.get
          def save(projection: ProjectionName, position: GlobalPosition) =
            failSaveOnce.get.flatMap { rem =>
              if rem > 0 && position == mustGlobalPosition(3L) then
                failSaveOnce
                  .set(0)
                  .flatMap(_ => Abort.fail(EventStoreError.StorageError("cp write failed")))
              else cpRef.set(Maybe.Present(position))
            }

        handler = ProjectionHandler[Int] { batch =>
          handlerCalls.incrementAndGet.flatMap { _ =>
            failHandlerOnPos.get.flatMap { failPos =>
              if failPos.fold(false)(p => batch.exists(_.globalPosition == p)) then
                Abort.fail(EventStoreError.StorageError("handler failed"))
              else
                seenPositions.get.flatMap { seen =>
                  val fresh = batch.filterNot(e => seen.contains(e.globalPosition))
                  val delta = fresh.map(_.data).sum
                  val nextSeen = seen ++ fresh.map(_.globalPosition)
                  seenPositions.set(nextSeen).flatMap(_ => totalSum.addAndGet(delta).unit)
                }
            }
          }
        }

        runner = CatchUpRunner[Int](
          store = store,
          checkpoints = checkpoints,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler,
          streamType = Maybe.Present(accType)
        )

        // Run 1: batch [pos 1, pos 3] handled, then checkpoint save fails -> checkpoint stays empty
        run1 <- Abort.run[EventStoreError](runner.catchUpOnce)
        cpAfter1 <- cpRef.get
        sumAfter1 <- totalSum.get

        // Run 2: redelivers [pos 1, pos 3]; idempotent handler does not double-count; checkpoint advances to 3
        run2 <- Abort.run[EventStoreError](runner.catchUpOnce)
        cpAfter2 <- cpRef.get
        sumAfter2 <- totalSum.get

        // Run 3: catchUpAll hits handler failure on pos 5 -> checkpoint stays at 3
        run3 <- Abort.run[EventStoreError](runner.catchUpAll)
        cpAfter3 <- cpRef.get

        // Clear handler failure, catchUpAll finishes [pos 4, pos 5] -> checkpoint 5, total sum 100
        _ <- failHandlerOnPos.set(Maybe.empty)
        run4 <- Abort.run[EventStoreError](runner.catchUpAll)
        cpAfter4 <- cpRef.get
        sumAfter4 <- totalSum.get
        callsBeforeIdle <- handlerCalls.get

        // Idle run does not call handler
        run5 <- Abort.run[EventStoreError](runner.catchUpOnce)
        callsAfterIdle <- handlerCalls.get
      yield
        assert(run1 == Result.Failure(EventStoreError.StorageError("cp write failed")))
        assert(cpAfter1 == Maybe.empty)
        assert(sumAfter1 == 30)
        assert(run2 == Result.Success(CatchUpSummary(2, Maybe.Present(mustGlobalPosition(3L)))))
        assert(cpAfter2 == Maybe.Present(mustGlobalPosition(3L)))
        assert(sumAfter2 == 30)
        assert(run3 == Result.Failure(EventStoreError.StorageError("handler failed")))
        assert(cpAfter3 == Maybe.Present(mustGlobalPosition(3L)))
        assert(run4 == Result.Success(CatchUpSummary(2, Maybe.Present(mustGlobalPosition(5L)))))
        assert(cpAfter4 == Maybe.Present(mustGlobalPosition(5L)))
        assert(sumAfter4 == 100)
        assert(run5 == Result.Success(CatchUpSummary(0, Maybe.Present(mustGlobalPosition(5L)))))
        assert(callsAfterIdle == callsBeforeIdle)
    }

    "drains multiple batches in one catchUpAll call with upcaster and preserves checkpoint on CodecError" in {
      val sid = mustStreamId("multi-1")
      val proj = mustProjection("multi-proj")
      val unknownType = mustEventType("counter.unknown.v9")
      val upcaster = Upcaster.forEventType(v1Type, p => Result.succeed((v2Type, p)))

      val validEvents = Vector(
        mkEvent(sid, 1L, 1L, 1, eventType = v1Type),
        mkEvent(sid, 2L, 2L, 2),
        mkEvent(sid, 3L, 3L, 3, eventType = v1Type),
        mkEvent(sid, 4L, 4L, 4),
        mkEvent(sid, 5L, 5L, 5)
      )
      val eventsWithBad = validEvents :+ mkEvent(sid, 6L, 6L, 6, eventType = unknownType)

      for
        t1 <- readOnlyStore(validEvents)
        (store1, _) = t1
        cpRef1 <- AtomicRef.init(Maybe.empty[GlobalPosition])
        savedPositions <- AtomicRef.init(Chunk.empty[GlobalPosition])
        sumRef <- AtomicInt.init(0)
        cps1 = new CheckpointStore:
          def load(projection: ProjectionName) = cpRef1.get
          def save(projection: ProjectionName, position: GlobalPosition) =
            savedPositions
              .updateAndGet(_.append(position))
              .flatMap(_ => cpRef1.set(Maybe.Present(position)))
        handler1 = ProjectionHandler[Int](batch => sumRef.addAndGet(batch.map(_.data).sum).unit)
        runner1 = CatchUpRunner[Int](
          store = store1,
          checkpoints = cps1,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler1,
          upcaster = Maybe.Present(upcaster)
        )
        summary <- Abort.run[EventStoreError](runner1.catchUpAll)
        saves <- savedPositions.get
        total <- sumRef.get

        // Decode failure on page 3 (pos 6) aborts with CodecError while preserving checkpoint at pos 4
        t2 <- readOnlyStore(eventsWithBad)
        (store2, _) = t2
        cpRef2 <- AtomicRef.init(Maybe.empty[GlobalPosition])
        cps2 = new CheckpointStore:
          def load(projection: ProjectionName) = cpRef2.get
          def save(projection: ProjectionName, position: GlobalPosition) =
            cpRef2.set(Maybe.Present(position))
        handler2 = ProjectionHandler[Int](_ => ())
        runner2 = CatchUpRunner[Int](
          store = store2,
          checkpoints = cps2,
          projectionName = proj,
          batchSize = mustBatchSize(2),
          handler = handler2,
          upcaster = Maybe.Present(upcaster)
        )
        failRes <- Abort.run[EventStoreError](runner2.catchUpAll)
        cpAfterCodecErr <- cpRef2.get
      yield
        assert(summary == Result.Success(CatchUpSummary(5, Maybe.Present(mustGlobalPosition(5L)))))
        assert(
          saves == Chunk(mustGlobalPosition(2L), mustGlobalPosition(4L), mustGlobalPosition(5L))
        )
        assert(total == 15)
        assert(
          failRes == Result.Failure(
            EventStoreError.CodecError(CodecError.UnknownEventType(unknownType))
          )
        )
        assert(cpAfterCodecErr == Maybe.Present(mustGlobalPosition(4L)))
    }
  }
end ProjectionsTest
