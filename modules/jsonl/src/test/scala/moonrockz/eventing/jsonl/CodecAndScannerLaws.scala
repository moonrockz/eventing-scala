package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.Chunk
import kyo.Maybe
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.*

class CodecAndScannerLaws extends PropertyTest[Any]:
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

  private val genIdent: Gen[String] =
    for
      len <- genIntRange(1, 20)
      chars <- Gen.listOfN(
        len,
        Gen.oneOf('a', 'b', 'Z', '0', '9', '-', '_', '/', ':', 'é')
      )
    yield chars.mkString

  private val genJsonPayload: Gen[Payload] =
    for
      n <- Gen.long
      s <- Gen.oneOf("plain", "line1\nline2", "nul\u0000byte", "é🌙", "")
      b <- Gen.boolean
    yield Payload.Json(
      Structure.Value.Record(
        Chunk(
          "n" -> Structure.Value.Integer(n),
          "s" -> Structure.Value.Str(s),
          "b" -> Structure.Value.Bool(b),
          "u" -> Structure.Value.Null
        )
      )
    )

  private val genBinaryPayload: Gen[Payload] =
    for
      len <- genIntRange(0, 32)
      raw <- Gen.listOfN(len, genIntRange(0, 255).map(_.toByte))
    yield Payload.Binary(
      Chunk.from(raw),
      ContentType.parse("application/octet-stream").toOption.get
    )

  private val genPayload: Gen[Payload] =
    Gen.boolean.flatMap(isJson => if isJson then genJsonPayload else genBinaryPayload)

  private val genPositiveLong: Gen[Long] =
    Gen.frequency(
      4 -> genLongRange(1L, 1_000L),
      3 -> genLongRange((1L << 53) - 10L, (1L << 53) + 100L),
      3 -> genLongRange(Long.MaxValue - 100L, Long.MaxValue)
    )

  private val genMetadata: Gen[EventMetadata] =
    for
      hasCorr <- Gen.boolean
      hasCaus <- Gen.boolean
      hasCustom <- Gen.boolean
      token <- genIdent
    yield
      val corr =
        if hasCorr then Maybe.Present(CorrelationId.parse(s"corr-$token").toOption.get)
        else Maybe.empty
      val caus =
        if hasCaus then Maybe.Present(CausationId.parse(s"caus-$token").toOption.get)
        else Maybe.empty
      val custom =
        if hasCustom then Map("actor" -> s"agent-$token", "note" -> "a\u0000b\nc")
        else Map.empty[String, String]
      EventMetadata(correlationId = corr, causationId = caus, custom = custom)

  private val genStoredEvent: Gen[StoredEvent[Payload]] =
    for
      eid <- genIdent
      sid <- genIdent
      hasType <- Gen.boolean
      st <- genIdent
      et <- genIdent
      sv <- genPositiveLong
      gp <- genPositiveLong
      ts <- genLongRange(0L, Long.MaxValue - 100L)
      meta <- genMetadata
      payload <- genPayload
    yield StoredEvent(
      eventId = EventId.parse(s"e-$eid").toOption.get,
      streamId = StreamId.parse(s"s-$sid").toOption.get,
      streamType =
        if hasType then Maybe.Present(StreamType.parse(s"st-$st").toOption.get)
        else Maybe.empty,
      streamVersion = StreamVersion.parse(sv).toOption.get,
      globalPosition = GlobalPosition.parse(gp).toOption.get,
      eventType = EventType.parse(s"t-$et").toOption.get,
      schemaVersion = SchemaVersion.first,
      recordedAt = Timestamp.parse(ts).toOption.get,
      metadata = meta,
      data = payload
    )

  "CodecAndScannerLaws" - {
    "event lines round-trip losslessly as single newline-free lines" - {
      forAll(genStoredEvent) { event =>
        val line = JsonlCodec.encodeEventLine(event).toOption.get
        assert(!line.contains("\n"))
        assert(!line.contains("\r"))
        val decoded = JsonlCodec.decodeEventLine(line).toOption.get
        assert(decoded.event == event)
        assert(decoded.batch == Maybe.Absent)
      }
    }

    "StoreManifest, CheckpointRecord, and Snapshot round-trip losslessly" - {
      forAll(
        Gen.zip(Gen.oneOf(JsonlLayout.SingleLog, JsonlLayout.PerStream), genIdent),
        genPositiveLong,
        genLongRange(0L, Long.MaxValue - 100L),
        genPayload
      ) { (layoutAndIdent, coord, ts, payload) =>
        val (layout, ident) = layoutAndIdent
        val manifest = StoreManifest.parse(layout).toOption.get
        val encodedManifest = JsonlCodec.encodeManifest(manifest)
        assert(!encodedManifest.contains("\n"))
        assert(JsonlCodec.decodeManifest(encodedManifest) == Right(manifest))

        val cp = CheckpointRecord(
          projectionName = ProjectionName.parse(s"proj-$ident").toOption.get,
          globalPosition = GlobalPosition.parse(coord).toOption.get,
          updatedAt = Timestamp.parse(ts).toOption.get
        )
        val encodedCp = JsonlCodec.encodeCheckpoint(cp).toOption.get
        assert(!encodedCp.contains("\n"))
        assert(JsonlCodec.decodeCheckpoint(encodedCp) == Right(cp))

        val snap = Snapshot(
          streamId = StreamId.parse(s"s-$ident").toOption.get,
          streamVersion = StreamVersion.parse(coord).toOption.get,
          schemaVersion = SchemaVersion.first,
          payload = payload,
          recordedAt = Timestamp.parse(ts).toOption.get
        )
        val encodedSnap = JsonlCodec.encodeSnapshot(snap).toOption.get
        assert(!encodedSnap.contains("\n"))
        assert(JsonlCodec.decodeSnapshot(encodedSnap) == Right(snap))
      }
    }

    "same-stream batches scan as Complete and truncating a trailing batch preserves the committed prefix" - {
      val genTwoBatchesAndCut: Gen[(String, Chunk[Payload], Chunk[Payload], Int)] =
        for
          sid <- genIdent
          c1 <- genIntRange(1, 2)
          c2 <- genIntRange(1, 3)
          p1 <- Gen.listOfN(c1, genPayload)
          p2 <- Gen.listOfN(c2, genPayload)
          cutRatio <- genIntRange(1, 99)
        yield (s"s-$sid", p1, p2, cutRatio)

      forAll(genTwoBatchesAndCut) { case (sidRaw, p1, p2, cutRatio) =>
        val sid = StreamId.parse(sidRaw).toOption.get
        val b1Events = Chunk.from(p1.zipWithIndex.map { case (p, idx) =>
          StoredEvent(
            eventId = EventId.parse(s"evt-a-$idx").toOption.get,
            streamId = sid,
            streamType = Maybe.empty,
            streamVersion = StreamVersion.parse(idx.toLong + 1L).toOption.get,
            globalPosition = GlobalPosition.parse(idx.toLong + 1L).toOption.get,
            eventType = EventType.parse("law.evt.v1").toOption.get,
            schemaVersion = SchemaVersion.first,
            recordedAt = Timestamp.parse(1_700_000_000_000L + idx.toLong).toOption.get,
            metadata = EventMetadata.empty,
            data = p
          )
        })
        val offsetIdx = p1.size
        val b2Events = Chunk.from(p2.zipWithIndex.map { case (p, idx) =>
          StoredEvent(
            eventId = EventId.parse(s"evt-b-$idx").toOption.get,
            streamId = sid,
            streamType = Maybe.empty,
            streamVersion = StreamVersion.parse((offsetIdx + idx + 1).toLong).toOption.get,
            globalPosition = GlobalPosition.parse((offsetIdx + idx + 1).toLong).toOption.get,
            eventType = EventType.parse("law.evt.v1").toOption.get,
            schemaVersion = SchemaVersion.first,
            recordedAt = Timestamp.parse(1_700_000_000_100L + idx.toLong).toOption.get,
            metadata = EventMetadata.empty,
            data = p
          )
        })

        val b1Bytes = JsonlCodec.encodeEventBatch(b1Events).toOption.get
        val b2Bytes = JsonlCodec.encodeEventBatch(b2Events).toOption.get
        val combined = b1Bytes ++ b2Bytes
        LogScanner.scanLogBytes(combined) match
          case LogScanOutcome.Complete(recs, nextOffset) =>
            assert(recs.size == b1Events.size + b2Events.size)
            assert(recs.map(_.event) == (b1Events ++ b2Events))
            assert(nextOffset.value == combined.size.toLong)
          case other =>
            assert(false, s"expected Complete, got $other")

        val cutLen = math.max(1, (b2Bytes.size * cutRatio) / 100)
        val trimmedLen = if cutLen >= b2Bytes.size then b2Bytes.size - 1 else cutLen
        val torn = b1Bytes ++ b2Bytes.slice(0, trimmedLen)
        LogScanner.scanLogBytes(torn) match
          case LogScanOutcome.TornTail(recs, validPrefix, _) =>
            assert(recs.map(_.event) == b1Events)
            assert(validPrefix.value == b1Bytes.size.toLong)
          case other =>
            assert(false, s"expected TornTail preserving prefix, got $other")
      }
    }

    "mid-file corruption, complete EOF v:2 records, and byte-offset overflow are always fatal" - {
      forAll(genStoredEvent) { event =>
        val valid = JsonlCodec.encodeEventBatch(Chunk(event)).toOption.get
        val corrupt = Chunk.from("{corrupt\n".getBytes(StandardCharsets.UTF_8))
        LogScanner.scanLogBytes(corrupt ++ valid) match
          case LogScanOutcome.MidFileCorruption(1, offset, _) =>
            assert(offset == ByteOffset.zero)
          case other =>
            assert(false, s"expected MidFileCorruption, got $other")

        val v2Line = Chunk.from(
          """{"v":2,"global_position":1,"stream_id":"s1","stream_version":1,"event_id":"e-v2","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}"""
            .getBytes(StandardCharsets.UTF_8)
        ) :+ '\n'.toByte
        LogScanner.scanLogBytes(valid ++ v2Line) match
          case LogScanOutcome.MidFileCorruption(2, offset, _) =>
            assert(offset.value == valid.size.toLong)
          case other =>
            assert(false, s"expected MidFileCorruption for EOF v:2, got $other")

        val overflowBase = ByteOffset.parse(Long.MaxValue - valid.size.toLong + 1L).toOption.get
        LogScanner.scanLogBytes(valid, overflowBase) match
          case LogScanOutcome.OffsetOverflow(1, _) => assert(true)
          case other                               =>
            assert(false, s"expected OffsetOverflow, got $other")
      }
    }
  }
end CodecAndScannerLaws
