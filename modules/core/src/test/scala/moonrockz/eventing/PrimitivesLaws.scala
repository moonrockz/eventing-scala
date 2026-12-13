package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
import scala.collection.mutable

class PrimitivesLaws extends PropertyTest[Any]:
  private val edgeChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('-', '_', '.', ':', '+',
      '@')).toIndexedSeq

  private val interiorChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('0'.to('9')) ++ Seq('-', '_', '.', ':', ' ')).toIndexedSeq

  private val mediaTokenChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('0'.to('9')) ++ Seq('-', '.', '+')).toIndexedSeq

  private val controlChars: IndexedSeq[Char] =
    IndexedSeq('\u0000', '\u0001', '\u0007', '\u0008', '\u0009', '\u000a', '\u000d', '\u001f',
      '\u007f')

  private val sourceWhitespaces: IndexedSeq[String] = IndexedSeq(
    "\u0009",
    "\u000a",
    "\u000b",
    "\u000c",
    "\u000d",
    "\u0020",
    "\u0085",
    "\u00a0",
    "\u1680",
    "\u2000",
    "\u2001",
    "\u2002",
    "\u2003",
    "\u2004",
    "\u2005",
    "\u2006",
    "\u2007",
    "\u2008",
    "\u2009",
    "\u200a",
    "\u2028",
    "\u2029",
    "\u202f",
    "\u205f",
    "\u3000"
  )

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private def genLongRange(min: Long, max: Long): Gen[Long] =
    val span = max - min + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      min + nonNeg
    }

  private val genEdgeChar: Gen[Char] = Gen.oneOf(edgeChars*)
  private val genInteriorChar: Gen[Char] = Gen.oneOf(interiorChars*)
  private val genMediaTokenChar: Gen[Char] = Gen.oneOf(mediaTokenChars*)

  private val genValidIdentifierText: Gen[String] =
    genIntRange(1, 64).flatMap { len =>
      if len == 1 then genEdgeChar.map(_.toString)
      else
        for
          first <- genEdgeChar
          middle <- Gen.listOfN(len - 2, genInteriorChar)
          last <- genEdgeChar
        yield s"$first${middle.mkString}$last"
    }

  private val genValidContentTypeText: Gen[String] =
    for
      majorLen <- genIntRange(1, 32)
      minorLen <- genIntRange(1, 32)
      major <- Gen.listOfN(majorLen, genMediaTokenChar)
      minor <- Gen.listOfN(minorLen, genMediaTokenChar)
    yield s"${major.mkString}/${minor.mkString}"

  private val genSteppableLong: Gen[Long] = genLongRange(1L, 1_000_000L)
  private val genSteppableInt: Gen[Int] = genIntRange(1, 100_000)

  private val genNonPositiveLong: Gen[Long] =
    Gen.frequency(
      1 -> Gen.const(0L),
      1 -> Gen.const(Long.MinValue),
      8 -> genLongRange(1L, 1_000_000L).map(v => -v)
    )

  private val genNonPositiveInt: Gen[Int] =
    Gen.frequency(
      1 -> Gen.const(0),
      1 -> Gen.const(Int.MinValue),
      8 -> genIntRange(1, 100_000).map(v => -v)
    )

  private val genTimestampPair: Gen[(Long, Long)] =
    Gen.zip(genLongRange(0L, 1_000_000_000L), genLongRange(0L, 1_000_000_000L))

  private val genMetadataEntries: Gen[Chunk[(String, String)]] =
    genIntRange(1, 12).flatMap { count =>
      Gen.listOfN(count, genValidIdentifierText).map { values =>
        values.zipWithIndex.map { case (v, i) => (s"k-$i", v) }
      }
    }

  private val genControlInjection: Gen[(String, String, Char, String)] =
    Gen.zip4(
      genValidIdentifierText,
      genValidIdentifierText,
      Gen.oneOf(controlChars*),
      Gen.oneOf(sourceWhitespaces*)
    )

  "PrimitivesLaws" - {
    "all identifier parsers round-trip canonical text and preserve ordering" - {
      forAll(genValidIdentifierText, genValidIdentifierText) { (a, b) =>
        val expectedSign = Integer.signum(SourceStringOrdering.compare(a, b))
        val check =
          for
            sA <- StreamId.parse(a)
            sB <- StreamId.parse(b)
            stA <- StreamType.parse(a)
            stB <- StreamType.parse(b)
            eA <- EventId.parse(a)
            eB <- EventId.parse(b)
            etA <- EventType.parse(a)
            etB <- EventType.parse(b)
            coA <- CorrelationId.parse(a)
            coB <- CorrelationId.parse(b)
            caA <- CausationId.parse(a)
            caB <- CausationId.parse(b)
            pA <- ProjectionName.parse(a)
            pB <- ProjectionName.parse(b)
          yield
            val roundTrips =
              sA.value == a && StreamId.parse(sA.value) == Result.Success(sA) &&
                stA.value == a && StreamType.parse(stA.value) == Result.Success(stA) &&
                eA.value == a && EventId.parse(eA.value) == Result.Success(eA) &&
                etA.value == a && EventType.parse(etA.value) == Result.Success(etA) &&
                coA.value == a && CorrelationId.parse(coA.value) == Result.Success(coA) &&
                caA.value == a && CausationId.parse(caA.value) == Result.Success(caA) &&
                pA.value == a && ProjectionName.parse(pA.value) == Result.Success(pA)
            val orders =
              Integer.signum(summon[Ordering[StreamId]].compare(sA, sB)) == expectedSign &&
                Integer.signum(summon[Ordering[StreamType]].compare(stA, stB)) == expectedSign &&
                Integer.signum(summon[Ordering[EventId]].compare(eA, eB)) == expectedSign &&
                Integer.signum(summon[Ordering[EventType]].compare(etA, etB)) == expectedSign &&
                Integer.signum(summon[Ordering[CorrelationId]].compare(coA, coB)) == expectedSign &&
                Integer.signum(summon[Ordering[CausationId]].compare(caA, caB)) == expectedSign &&
                Integer.signum(summon[Ordering[ProjectionName]].compare(pA, pB)) == expectedSign
            roundTrips && orders
        assert(check == Result.Success(true))
      }
    }

    "ContentType round-trips valid type/subtype, preserves ordering, and rejects surrounding whitespace" - {
      forAll(
        genValidContentTypeText,
        genValidContentTypeText,
        Gen.oneOf(sourceWhitespaces*)
      ) { (rawA, rawB, ws) =>
        val parsedA = ContentType.parse(rawA)
        val parsedB = ContentType.parse(rawB)
        val expectedSign = Integer.signum(SourceStringOrdering.compare(rawA, rawB))
        val orderCheck =
          for
            ctA <- parsedA
            ctB <- parsedB
          yield Integer.signum(summon[Ordering[ContentType]].compare(ctA, ctB)) == expectedSign
        val leftPadded = s"$ws$rawA"
        val rightPadded = s"$rawA$ws"
        assert(parsedA.map(_.value) == Result.Success(rawA))
        assert(parsedA.flatMap(ct => ContentType.parse(ct.value)) == parsedA)
        assert(orderCheck == Result.Success(true))
        assert(
          ContentType.parse(leftPadded) == Result.Failure(
            IdentifierError(
              IdentifierKind.ContentType,
              leftPadded,
              IdentifierRule.SurroundingWhitespace
            )
          )
        )
        assert(
          ContentType.parse(rightPadded) == Result.Failure(
            IdentifierError(
              IdentifierKind.ContentType,
              rightPadded,
              IdentifierRule.SurroundingWhitespace
            )
          )
        )
      }
    }

    "identifier parsers reject surrounding whitespace, control characters, and overlong inputs" - {
      forAll(genControlInjection) { case (prefix, suffix, ctrl, ws) =>
        val padded = s"$ws$prefix"
        val withCtrl = s"$prefix$ctrl$suffix"
        val overlong = ("x" * 257) + prefix

        val parsers: List[(IdentifierKind, String => Result[IdentifierError, Any])] = List(
          IdentifierKind.StreamId -> StreamId.parse,
          IdentifierKind.StreamType -> StreamType.parse,
          IdentifierKind.EventId -> EventId.parse,
          IdentifierKind.EventType -> EventType.parse,
          IdentifierKind.CorrelationId -> CorrelationId.parse,
          IdentifierKind.CausationId -> CausationId.parse,
          IdentifierKind.ProjectionName -> ProjectionName.parse,
          IdentifierKind.ContentType -> ContentType.parse
        )

        val allRejected = parsers.forall { case (kind, parse) =>
          parse(padded) == Result.Failure(
            IdentifierError(kind, padded, IdentifierRule.SurroundingWhitespace)
          ) &&
          parse(withCtrl) == Result.Failure(
            IdentifierError(kind, withCtrl, IdentifierRule.ControlCharacter)
          ) &&
          parse(overlong) == Result.Failure(
            IdentifierError(kind, overlong, IdentifierRule.TooLong(256, overlong.length))
          )
        }
        assert(allRejected)
      }
    }

    "positive Long primitives round-trip, step strictly, and preserve order" - {
      forAll(genSteppableLong, genSteppableLong) { (a, b) =>
        val expectedSign = Integer.signum(a.compare(b))
        val check =
          for
            svA <- StreamVersion.parse(a)
            svB <- StreamVersion.parse(b)
            svNext <- svA.next
            gpA <- GlobalPosition.parse(a)
            gpB <- GlobalPosition.parse(b)
            gpNext <- gpA.next
            snA <- SnapshotVersion.parse(a)
            snB <- SnapshotVersion.parse(b)
            snNext <- snA.next
          yield svA.toLong == a && svNext.toLong == a + 1L &&
            summon[Ordering[StreamVersion]].compare(svA, svNext) < 0 &&
            summon[Ordering[StreamVersion]].compare(StreamVersion.first, svA) <= 0 &&
            Integer.signum(summon[Ordering[StreamVersion]].compare(svA, svB)) == expectedSign &&
            gpA.toLong == a && gpNext.toLong == a + 1L &&
            summon[Ordering[GlobalPosition]].compare(gpA, gpNext) < 0 &&
            summon[Ordering[GlobalPosition]].compare(GlobalPosition.first, gpA) <= 0 &&
            Integer.signum(summon[Ordering[GlobalPosition]].compare(gpA, gpB)) == expectedSign &&
            snA.toLong == a && snNext.toLong == a + 1L &&
            summon[Ordering[SnapshotVersion]].compare(snA, snNext) < 0 &&
            summon[Ordering[SnapshotVersion]].compare(SnapshotVersion.first, snA) <= 0 &&
            Integer.signum(summon[Ordering[SnapshotVersion]].compare(snA, snB)) == expectedSign
        assert(check == Result.Success(true))
      }
    }

    "positive Int primitives round-trip, step strictly, and preserve order" - {
      forAll(genSteppableInt, genSteppableInt) { (a, b) =>
        val expectedSign = Integer.signum(a.compare(b))
        val check =
          for
            scA <- SchemaVersion.parse(a)
            scB <- SchemaVersion.parse(b)
            scNext <- scA.next
            bsA <- BatchSize.parse(a)
            bsB <- BatchSize.parse(b)
            bsNext <- bsA.next
          yield scA.toInt == a && scNext.toInt == a + 1 &&
            summon[Ordering[SchemaVersion]].compare(scA, scNext) < 0 &&
            summon[Ordering[SchemaVersion]].compare(SchemaVersion.first, scA) <= 0 &&
            Integer.signum(summon[Ordering[SchemaVersion]].compare(scA, scB)) == expectedSign &&
            bsA.toInt == a && bsNext.toInt == a + 1 &&
            summon[Ordering[BatchSize]].compare(bsA, bsNext) < 0 &&
            summon[Ordering[BatchSize]].compare(BatchSize.first, bsA) <= 0 &&
            Integer.signum(summon[Ordering[BatchSize]].compare(bsA, bsB)) == expectedSign
        assert(check == Result.Success(true))
      }
    }

    "non-positive integers are rejected by all positive numeric primitives" - {
      forAll(genNonPositiveLong, genNonPositiveInt) { (badLong, badInt) =>
        val longChecks =
          StreamVersion.parse(badLong) == Result.Failure(
            NonPositiveError(NumericKind.StreamVersion, badLong)
          ) &&
            GlobalPosition.parse(badLong) == Result.Failure(
              NonPositiveError(NumericKind.GlobalPosition, badLong)
            ) &&
            SnapshotVersion.parse(badLong) == Result.Failure(
              NonPositiveError(NumericKind.SnapshotVersion, badLong)
            ) &&
            (badLong == 0L || Timestamp.parse(badLong) == Result.Failure(
              TimestampError.Negative(badLong)
            ))
        val intChecks =
          SchemaVersion.parse(badInt) == Result.Failure(
            NonPositiveError(NumericKind.SchemaVersion, badInt.toLong)
          ) &&
            BatchSize.parse(badInt) == Result.Failure(
              NonPositiveError(NumericKind.BatchSize, badInt.toLong)
            )
        assert(longChecks && intChecks)
      }
    }

    "Timestamp addition is monotonic and invertible within bounds" - {
      forAll(genTimestampPair) { case (baseRaw, delta) =>
        val ord = summon[Ordering[Timestamp]]
        val check =
          for
            base <- Timestamp.parse(baseRaw)
            shifted <- base.addMillis(delta)
            roundTrip <- shifted.addMillis(-delta)
          yield ord.compare(Timestamp.zero, base) <= 0 &&
            ord.compare(base, shifted) <= 0 &&
            shifted.epochMillis == baseRaw + delta &&
            roundTrip == base
        assert(check == Result.Success(true))
      }
    }

    "ExpectedVersion matches stream states exhaustively" - {
      forAll(genSteppableLong, genSteppableLong) { (a, b) =>
        val check =
          for
            v1 <- StreamVersion.parse(a)
            v2 <- StreamVersion.parse(b)
          yield ExpectedVersion.Any.matches(Maybe.empty) &&
            ExpectedVersion.Any.matches(Maybe.Present(v1)) &&
            ExpectedVersion.NoStream.matches(Maybe.empty) &&
            !ExpectedVersion.NoStream.matches(Maybe.Present(v1)) &&
            !ExpectedVersion.StreamExists.matches(Maybe.empty) &&
            ExpectedVersion.StreamExists.matches(Maybe.Present(v1)) &&
            !ExpectedVersion.Exact(v1).matches(Maybe.empty) &&
            ExpectedVersion.Exact(v1).matches(Maybe.Present(v2)) == (v1 == v2)
        assert(check == Result.Success(true))
      }
    }

    "EventMetadata is immutable against external Map mutation and independent of insertion order" - {
      forAll(genMetadataEntries) { pairs =>
        val callerMap = mutable.Map.from(pairs)
        val metaFromMap = EventMetadata(custom = callerMap)

        callerMap.update("k-extra", "v-extra")
        pairs.headOption.foreach { case (firstKey, _) =>
          callerMap.update(firstKey, "MUTATED")
        }

        val metaReverse = pairs.reverse.foldLeft(EventMetadata.empty) { case (acc, (k, v)) =>
          acc.withCustom(k, v)
        }

        val updated = metaFromMap.withCustom("k-extra", "v-extra")
        val removed = updated.withoutCustom("k-extra")

        val firstIntact = pairs.headOption.forall { case (k, v) =>
          metaFromMap.get(k) == Maybe.Present(v)
        }
        val orderedKeys =
          metaFromMap.entries.map(_._1).toList ==
            metaFromMap.entries.map(_._1).toList.sorted(using SourceStringOrdering)

        assert(
          metaFromMap == metaReverse &&
            metaFromMap.entries == metaReverse.entries &&
            metaFromMap.get("k-extra") == Maybe.empty &&
            firstIntact &&
            updated.get("k-extra") == Maybe.Present("v-extra") &&
            removed == metaFromMap &&
            orderedKeys
        )
      }
    }

    "Payload equality and StoredEvent.map obey functor laws" - {
      forAll(
        genValidIdentifierText,
        genValidIdentifierText,
        genSteppableLong,
        genSteppableInt
      ) { (idText, typeText, pos64, pos32) =>
        val f: Int => Long = x => x.toLong + 1L
        val g: Long => String = y => y.toString
        val check =
          for
            eventId <- EventId.parse(idText)
            streamId <- StreamId.parse(idText)
            streamType <- StreamType.parse(typeText)
            eventType <- EventType.parse(typeText)
            schemaVersion <- SchemaVersion.parse(pos32)
            streamVersion <- StreamVersion.parse(pos64)
            globalPosition <- GlobalPosition.parse(pos64)
            recordedAt <- Timestamp.parse(pos64)
          yield
            val payload1 = Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "items" -> Structure.Value.Sequence(Chunk(Structure.Value.Str(idText))),
                  "count" -> Structure.Value.Integer(pos64)
                )
              )
            )
            val payload2 = Payload.Json(
              Structure.Value.Record(
                Chunk(
                  "items" -> Structure.Value.Sequence(Chunk(Structure.Value.Str(idText))),
                  "count" -> Structure.Value.Integer(pos64)
                )
              )
            )
            val metadata = EventMetadata.empty.withCustom("k", typeText)
            val proposed = ProposedEvent(
              eventId = eventId,
              eventType = eventType,
              schemaVersion = schemaVersion,
              payload = payload1,
              metadata = metadata
            )
            val stored = StoredEvent(
              eventId = eventId,
              streamId = streamId,
              streamType = Maybe.Present(streamType),
              streamVersion = streamVersion,
              globalPosition = globalPosition,
              eventType = eventType,
              schemaVersion = schemaVersion,
              recordedAt = recordedAt,
              metadata = metadata,
              data = pos32
            )
            payload1 == payload2 &&
            proposed.payload == payload2 &&
            stored.map(identity) == stored &&
            stored.map(f).map(g) == stored.map(x => g(f(x)))
        assert(check == Result.Success(true))
      }
    }

    "deterministic execution with caller-supplied Timestamp and EventId gives equal values" - {
      forAll(
        genValidIdentifierText,
        genValidIdentifierText,
        genSteppableLong,
        genLongRange(0L, 1_000_000L)
      ) { (idText, typeText, verRaw, tsRaw) =>
        def buildEnvelope(): Result[
          IdentifierError | NonPositiveError | TimestampError,
          (ProposedEvent, StoredEvent[Payload])
        ] =
          for
            eventId <- EventId.parse(idText)
            streamId <- StreamId.parse(idText)
            eventType <- EventType.parse(typeText)
            version <- StreamVersion.parse(verRaw)
            position <- GlobalPosition.parse(verRaw)
            ts <- Timestamp.parse(tsRaw)
          yield
            val payload = Payload.Json(Structure.Value.Str(typeText))
            val proposed =
              ProposedEvent(eventId = eventId, eventType = eventType, payload = payload)
            val stored = StoredEvent(
              eventId = eventId,
              streamId = streamId,
              streamVersion = version,
              globalPosition = position,
              eventType = eventType,
              recordedAt = ts,
              data = payload
            )
            (proposed, stored)

        val first = buildEnvelope()
        val second = buildEnvelope()
        assert(first.isSuccess && first == second)
      }
    }
  }
end PrimitivesLaws
