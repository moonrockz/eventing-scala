package moonrockz.eventing.testing

import kyo.<
import kyo.Abort
import kyo.Chunk
import kyo.Result
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.Decider
import moonrockz.eventing.Timestamp

class TestDoublesLaws extends PropertyTest[Any]:
  private val prefixChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('0'.to('9')) ++ Seq('-', '_', '.')).toIndexedSeq

  private def genLongRange(min: Long, max: Long): Gen[Long] =
    val span = max - min + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      min + nonNeg
    }

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val genValidPrefix: Gen[String] =
    genIntRange(1, 24).flatMap { len =>
      Gen.listOfN(len, Gen.oneOf(prefixChars*)).map(_.mkString)
    }

  "TestDoublesLaws" - {
    "injected EventClock and IdGenerator produce deterministic identical sequences" - {
      forAll(genLongRange(0L, 1_000_000_000L), genLongRange(0L, 10_000L), genValidPrefix) {
        (baseMillis, deltaMillis, prefix) =>
          val startTs =
            Timestamp
              .parse(baseMillis)
              .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
          def runSeq =
            for
              fc <- FakeClock.init(startTs)
              genRes <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(prefix))
              gen <- genRes.fold[SequentialIdGenerator < Abort[Nothing]](
                g => g,
                e => Abort.panic(new AssertionError(e.toString)),
                c => Abort.panic(c)
              )
              clk = fc.clock
              ids = gen.idGenerator
              t1 <- clk.now
              i1 <- ids.next
              _ <- Abort.run[FakeClockError](fc.advance(deltaMillis))
              t2 <- clk.now
              i2 <- ids.next
              _ <- Abort.run[FakeClockError](fc.advance(deltaMillis))
              t3 <- clk.now
              i3 <- ids.next
            yield Chunk((t1, i1), (t2, i2), (t3, i3))

          for
            first <- runSeq
            second <- runSeq
          yield assert(first == second)
      }
    }

    "FakeClock is monotonic for non-negative deltas and rejects negative deltas" - {
      forAll(
        genLongRange(0L, 1_000_000_000L),
        genLongRange(0L, 1_000_000L),
        genLongRange(1L, 100_000L)
      ) { (baseMillis, posDelta, negMag) =>
        val startTs =
          Timestamp
            .parse(baseMillis)
            .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
        for
          fc <- FakeClock.init(startTs)
          before1 <- fc.now
          before2 <- fc.now
          negRes <- Abort.run[FakeClockError](fc.advance(-negMag))
          posRes <- Abort.run[FakeClockError](fc.advance(posDelta))
          after <- fc.now
        yield
          assert(before1 == startTs && before2 == startTs)
          assert(negRes == Result.Failure(FakeClockError.NegativeDelta(-negMag)))
          assert(posRes == Result.Success(after))
          assert(after.epochMillis == baseMillis + posDelta)
      }
    }

    "SequentialIdGenerator produces distinct prefixed EventIds" - {
      forAll(genValidPrefix) { prefix =>
        for
          genRes <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(prefix))
          gen <- genRes.fold[SequentialIdGenerator < Abort[Nothing]](
            g => g,
            e => Abort.panic(new AssertionError(e.toString)),
            c => Abort.panic(c)
          )
          a <- gen.next
          b <- gen.next
          c <- gen.next
        yield
          assert(a.value == s"$prefix-1")
          assert(b.value == s"$prefix-2")
          assert(c.value == s"$prefix-3")
          assert(a != b && b != c && a != c)
      }
    }

    "SequentialIdGenerator.init aborts with exact first broken rule for invalid prefixes" - {
      val wsChars = IndexedSeq(' ', '\t', '\n', '\r', '\u0085', '\u00a0', '\u2000', '\u3000')
      val ctrlChars = IndexedSeq('\u0000', '\u0007', '\u001f', '\u007f')
      val genWs = Gen.oneOf(wsChars*)
      val genCtrl = Gen.oneOf(ctrlChars*)
      val genExtraLen = genIntRange(1, 30)

      forAll(genValidPrefix, genWs, genCtrl, genExtraLen) { (valid, ws, ctrl, extraLen) =>
        val wsOnly = ws.toString * ((extraLen % 5) + 1)
        val leadingWs = s"$ws$valid"
        val trailingWs = s"$valid$ws"
        val withCtrl = s"${valid}$ctrl$valid"
        val tooLong = ("a" * (SequentialIdGenerator.maxPrefixLength + extraLen))

        for
          rEmpty <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(wsOnly))
          rLead <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(leadingWs))
          rTrail <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(trailingWs))
          rCtrl <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(withCtrl))
          rLong <- Abort.run[SequentialIdGeneratorError](SequentialIdGenerator.init(tooLong))
        yield
          assert(rEmpty == Result.Failure(SequentialIdGeneratorError.EmptyPrefix(wsOnly)))
          assert(
            rLead == Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace(leadingWs))
          )
          assert(
            rTrail == Result.Failure(SequentialIdGeneratorError.SurroundingWhitespace(trailingWs))
          )
          assert(rCtrl == Result.Failure(SequentialIdGeneratorError.ControlCharacter(withCtrl)))
          assert(
            rLong == Result.Failure(
              SequentialIdGeneratorError.PrefixTooLong(
                tooLong,
                SequentialIdGenerator.maxPrefixLength,
                tooLong.length
              )
            )
          )
      }
    }

    "Given / WhenResult matches Decider.decideFrom and fold algebra" - {
      forAll(Gen.listOfN(5, genIntRange(-50, 50)), genIntRange(-100, 100)) { (histList, cmd) =>
        val decider = Decider[Int, Int, Int, String](
          initial = 0,
          decide = (c, _) =>
            if c < 0 then Result.fail("neg")
            else if c == 0 then Result.succeed(Chunk.empty)
            else Result.succeed(Chunk(c)),
          evolve = (s, e) => s + e,
          isTerminal = s => s >= 100
        )
        val history = Chunk.from(histList)
        val expectedStateBefore = decider.fold(history)
        val expectedOutcome = decider.decideFrom(history, cmd)
        val expectedStateAfter = expectedOutcome match
          case Result.Success(evts)                => decider.foldFrom(expectedStateBefore, evts)
          case Result.Failure(_) | Result.Panic(_) => expectedStateBefore

        val res = Given(decider, history).when(cmd)
        assert(res.stateBefore == expectedStateBefore)
        assert(res.outcome == expectedOutcome)
        assert(res.stateAfter == expectedStateAfter)
        assert(res.isTerminal == decider.isTerminal(expectedStateAfter))
      }
    }
  }
end TestDoublesLaws
