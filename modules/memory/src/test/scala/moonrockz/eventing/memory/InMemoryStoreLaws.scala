package moonrockz.eventing.memory

import kyo.<
import kyo.Abort
import kyo.Chunk
import kyo.Kyo
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.Sync
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.*
import moonrockz.eventing.testing.FakeClock

class InMemoryStoreLaws extends PropertyTest[Any]:
  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId.parse(raw).fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustBatchSize(raw: Int): BatchSize =
    BatchSize
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamVersion(raw: Long): StreamVersion =
    StreamVersion
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustTimestamp(raw: Long): Timestamp =
    Timestamp
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mkEvent(id: String, value: Int): ProposedEvent =
    ProposedEvent(
      eventId = mustEventId(id),
      eventType = mustEventType("law.evt.v1"),
      payload = Payload.Json(Structure.Value.Integer(value.toLong))
    )

  "InMemoryStoreLaws" - {
    "pure InMemoryEventStoreState transitions are deterministic" - {
      forAll(Gen.listOfN(6, genIntRange(0, 100))) { nums =>
        val sid = mustStreamId("law-det")
        def applyAll(initial: InMemoryEventStoreState) =
          nums.zipWithIndex.foldLeft(
            (initial, Chunk.empty[Result[EventStoreError, AppendResult]])
          ) { case ((state, acc), (n, idx)) =>
            val ev = Chunk(mkEvent(s"det-$idx", n))
            state.validateAndPrepareAppend(sid, ExpectedVersion.Any, ev, Maybe.empty) match
              case Result.Failure(err) => (state, acc.append(Result.fail(err)))
              case panic: Result.Panic => (state, acc.append(panic))
              case Result.Success(AppendPlan.AlreadyDone(res)) =>
                (state, acc.append(Result.succeed(res)))
              case Result.Success(commit: AppendPlan.Commit) =>
                val (nextState, res) =
                  state.commitAppend(sid, commit, ev, mustTimestamp(idx.toLong))
                (nextState, acc.append(Result.succeed(res)))
          }

        val (s1, r1) = applyAll(InMemoryEventStoreState.empty)
        val (s2, r2) = applyAll(InMemoryEventStoreState.empty)
        assert(s1 == s2)
        assert(r1 == r2)
      }
    }

    "sync and async EventStore calls observe identical states under interleaved appends" - {
      forAll(Gen.listOfN(5, genIntRange(1, 50))) { values =>
        val sid = mustStreamId("law-sync-async")
        Abort
          .run[EventStoreError](
            for
              c1 <- FakeClock.init(Timestamp.zero)
              c2 <- FakeClock.init(Timestamp.zero)
              s1 <- InMemoryEventStore.init(c1.clock)
              s2 <- InMemoryEventStore.init(c2.clock)
              _ <- Kyo.foreach(Chunk.from(values.zipWithIndex)) { case (v, i) =>
                val batch = Chunk(mkEvent(s"sa-$i", v))
                if i % 2 == 0 then
                  s1.appendSync(sid, ExpectedVersion.Any, batch)
                    .flatMap(_ => s2.append(sid, ExpectedVersion.Any, batch))
                else
                  s1.append(sid, ExpectedVersion.Any, batch)
                    .flatMap(_ => s2.appendSync(sid, ExpectedVersion.Any, batch))
              }
              r1 <- s1.readStreamSync(sid)
              r2 <- s2.readStream(sid)
              a1 <- s1.readAllSync()
              a2 <- s2.readAll()
            yield (r1 == r2) && (a1 == a2)
          )
          .map(res => assert(res == Result.Success(true)))
      }
    }

    "read snapshots are isolated from subsequent appends" - {
      forAll(genIntRange(1, 5), genIntRange(1, 5)) { (firstCount, secondCount) =>
        val sid = mustStreamId("law-iso")
        val batch1 = Chunk.from((1 to firstCount).map(i => mkEvent(s"iso-a-$i", i)))
        val batch2 = Chunk.from((1 to secondCount).map(i => mkEvent(s"iso-b-$i", i)))
        Abort
          .run[EventStoreError](
            for
              c <- FakeClock.init(Timestamp.zero)
              store <- InMemoryEventStore.init(c.clock)
              _ <- store.appendSync(sid, ExpectedVersion.NoStream, batch1)
              snapBefore <- store.readStreamSync(sid)
              snapBeforeCopy = snapBefore.map(_.eventId)
              _ <- store.appendSync(sid, ExpectedVersion.StreamExists, batch2)
              snapAfter <- store.readStreamSync(sid)
            yield (snapBefore.size == firstCount) &&
              (snapBefore.map(_.eventId) == snapBeforeCopy) &&
              (snapAfter.size == firstCount + secondCount)
          )
          .map(res => assert(res == Result.Success(true)))
      }
    }

    "forward, backward, and global pagination match unbounded reads for any BatchSize" - {
      forAll(genIntRange(1, 9), genIntRange(1, 4)) { (eventCount, rawBatchSize) =>
        val sid = mustStreamId("law-page")
        val bs = mustBatchSize(rawBatchSize)
        val events = Chunk.from((1 to eventCount).map(i => mkEvent(s"pg-$i", i)))

        Abort
          .run[EventStoreError](
            for
              c <- FakeClock.init(Timestamp.zero)
              store <- InMemoryEventStore.init(c.clock)
              _ <- store.appendSync(sid, ExpectedVersion.NoStream, events)
              unboundedFwd <- store.readStreamSync(sid)
              unboundedBack <- store.readStreamSync(
                sid,
                ReadStreamOptions.default.withDirection(ReadDirection.Backward)
              )
              unboundedAll <- store.readAllSync()

              pagedFwd <-
                def loop(
                    from: Maybe[StreamVersion],
                    acc: Chunk[StoredEvent[Payload]]
                ): Chunk[StoredEvent[Payload]] < Sync =
                  store
                    .readStreamSync(
                      sid,
                      ReadStreamOptions.default
                        .withFromVersion(from)
                        .withBatchSize(Maybe.Present(bs))
                    )
                    .flatMap { page =>
                      if page.isEmpty then acc
                      else
                        val nextAcc = acc ++ page
                        if page.size < rawBatchSize then nextAcc
                        else
                          page.lastOption.map(_.streamVersion.next) match
                            case Some(Result.Success(nv)) => loop(Maybe.Present(nv), nextAcc)
                            case _                        => nextAcc
                    }
                loop(Maybe.empty, Chunk.empty)

              pagedBack <-
                def loop(
                    from: Maybe[StreamVersion],
                    acc: Chunk[StoredEvent[Payload]]
                ): Chunk[StoredEvent[Payload]] < Sync =
                  store
                    .readStreamSync(
                      sid,
                      ReadStreamOptions.default
                        .withDirection(ReadDirection.Backward)
                        .withFromVersion(from)
                        .withBatchSize(Maybe.Present(bs))
                    )
                    .flatMap { page =>
                      if page.isEmpty then acc
                      else
                        val nextAcc = acc ++ page
                        val oldest = page.lastOption.map(_.streamVersion.toLong).getOrElse(1L)
                        if page.size < rawBatchSize || oldest <= 1L then nextAcc
                        else loop(Maybe.Present(mustStreamVersion(oldest - 1L)), nextAcc)
                    }
                loop(Maybe.empty, Chunk.empty)

              pagedAll <-
                def loop(
                    after: Maybe[GlobalPosition],
                    acc: Chunk[StoredEvent[Payload]]
                ): Chunk[StoredEvent[Payload]] < Sync =
                  store
                    .readAllSync(
                      ReadAllOptions.default
                        .withAfterPosition(after)
                        .withBatchSize(Maybe.Present(bs))
                    )
                    .flatMap { page =>
                      if page.isEmpty then acc
                      else
                        val nextAcc = acc ++ page
                        if page.size < rawBatchSize then nextAcc
                        else
                          page.lastOption.map(_.globalPosition) match
                            case Some(pos) => loop(Maybe.Present(pos), nextAcc)
                            case None      => nextAcc
                    }
                loop(Maybe.empty, Chunk.empty)
            yield (pagedFwd == unboundedFwd) &&
              (pagedBack == unboundedBack) &&
              (pagedBack.reverse == unboundedFwd) &&
              (pagedAll == unboundedAll)
          )
          .map(res => assert(res == Result.Success(true)))
      }
    }
  }
end InMemoryStoreLaws
