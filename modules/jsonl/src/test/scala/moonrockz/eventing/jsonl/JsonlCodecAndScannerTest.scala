package moonrockz.eventing.jsonl

import JsonlTestSupport.*

import java.nio.charset.StandardCharsets
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*

class JsonlCodecAndScannerTest extends Test[Any]:
  private def utf8(s: String): Chunk[Byte] =
    Chunk.from(s.getBytes(StandardCharsets.UTF_8))

  private def makeEvent(
      stream: String = "s1",
      version: Long = 1L,
      pos: Long = 1L,
      id: String = "e1",
      payload: Payload =
        Payload.Json(Structure.Value.Record(Chunk("n" -> Structure.Value.Integer(1L)))),
      streamType: Maybe[StreamType] = Maybe.empty,
      metadata: EventMetadata = EventMetadata.empty,
      recordedAt: Long = 1_700_000_000_000L
  ): StoredEvent[Payload] =
    StoredEvent(
      eventId = EventId.parse(id).mustOk,
      streamId = StreamId.parse(stream).mustOk,
      streamType = streamType,
      streamVersion = StreamVersion.parse(version).mustOk,
      globalPosition = GlobalPosition.parse(pos).mustOk,
      eventType = EventType.parse("test.event.v1").mustOk,
      schemaVersion = SchemaVersion.first,
      recordedAt = Timestamp.parse(recordedAt).mustOk,
      metadata = metadata,
      data = payload
    )

  "JsonlCodec" - {
    "round-trips externally tagged JSON and Binary payloads with exact 64-bit precision and optional field omission" in {
      val meta = EventMetadata.empty
        .withCorrelationId(Maybe.Present(CorrelationId.parse("corr-1").mustOk))
        .withCausationId(Maybe.Present(CausationId.parse("caus-2").mustOk))
        .withCustom("actor", "agent-7")
        .withCustom("nul_val", "a\u0000b\nc\rdé🌙")

      val jsonEvt = makeEvent(
        stream = "session/Agent:42",
        version = Long.MaxValue,
        pos = Long.MaxValue - 1L,
        id = "evt-json-1",
        streamType = Maybe.Present(StreamType.parse("agent_session").mustOk),
        metadata = meta,
        recordedAt = Long.MaxValue - 2L,
        payload = Payload.Json(
          Structure.Value.Record(
            Chunk(
              "model" -> Structure.Value.Str("gemini"),
              "big" -> Structure.Value.Integer(9007199254740993L),
              "multiline" -> Structure.Value.Str("line1\nline2\u0000\r\nendé🌙")
            )
          )
        )
      )

      val encodedJson = JsonlCodec.encodeEventLine(jsonEvt).mustOk
      assert(!encodedJson.contains("\n"))
      assert(!encodedJson.contains("\r"))
      assert(encodedJson.contains("\"payload\":{\"json\":"))
      assert(encodedJson.contains("9223372036854775807"))
      assert(encodedJson.contains("9007199254740993"))
      assert(!encodedJson.contains("\"batch\""))

      val decodedJson = JsonlCodec.decodeEventLine(encodedJson).mustOk
      assert(decodedJson.event == jsonEvt)
      assert(decodedJson.batch == Maybe.Absent)

      val rawBytes = Chunk[Byte](0x00.toByte, 0x01.toByte, 0x7f.toByte, 0xfe.toByte, 0xff.toByte)
      val binEvt = makeEvent(
        stream = "session/Agent:42",
        version = 2L,
        pos = 2L,
        id = "evt-bin-2",
        payload = Payload.Binary(
          rawBytes,
          ContentType.parse("application/octet-stream").mustOk
        )
      )
      val bp = BatchPosition.parse(0, 2).mustOk
      val encodedBin = JsonlCodec.encodeEventLine(binEvt, Maybe.Present(bp)).mustOk
      assert(encodedBin.contains("\"payload\":{\"binary\":"))
      assert(encodedBin.contains("\"batch\":{\"index\":0,\"size\":2}"))
      assert(!encodedBin.contains("\"metadata\""))
      assert(!encodedBin.contains("\"stream_type\""))

      val decodedBin = JsonlCodec.decodeEventLine(encodedBin).mustOk
      assert(decodedBin.event == binEvt)
      assert(decodedBin.batch == Maybe.Present(bp))
    }

    "decodes and re-encodes MoonBit v1 golden documents for event, manifest, checkpoint, and snapshot" in {
      val moonManifest = """{"format_version":1,"layout":"per_stream"}"""
      val m = JsonlCodec.decodeManifest(moonManifest).mustOk
      assert(m.formatVersion == 1 && m.layout == JsonlLayout.PerStream)
      assert(JsonlCodec.encodeManifest(m) == moonManifest)

      val moonCheckpoint =
        """{"v":1,"projection_name":"session-audit","global_position":9223372036854775807,"updated_at":1733600000000}"""
      val cp = JsonlCodec.decodeCheckpoint(moonCheckpoint).mustOk
      assert(cp.globalPosition.toLong == Long.MaxValue)
      assert(JsonlCodec.encodeCheckpoint(cp) == Result.Success(moonCheckpoint))

      val moonSnapshot =
        """{"v":1,"stream_id":"session-1","stream_version":50,"schema_version":2,"recorded_at":1733600000000,"payload":{"json":{"ok":true}}}"""
      val snap = JsonlCodec.decodeSnapshot(moonSnapshot).mustOk
      assert(snap.streamVersion.toLong == 50L)
      assert(JsonlCodec.encodeSnapshot(snap) == Result.Success(moonSnapshot))

      val moonEvent =
        """{"v":1,"global_position":1,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1700000000001,"payload":{"json":{"n":1}}}"""
      val evt = JsonlCodec.decodeEventLine(moonEvent).mustOk
      assert(JsonlCodec.encodeEventLine(evt.event) == Result.Success(moonEvent))

      // Future manifest with known OR unknown layout token returns UnsupportedRecordVersion (P2-4).
      assert(
        JsonlCodec.decodeManifest("""{"format_version":2,"layout":"single_log"}""") ==
          Result.Failure(JsonlFormatError.UnsupportedRecordVersion(2, 1))
      )
      assert(
        JsonlCodec.decodeManifest("""{"format_version":2,"layout":"future_sharded"}""") ==
          Result.Failure(JsonlFormatError.UnsupportedRecordVersion(2, 1))
      )
    }

    "rejects non-persistable Payload.Json leaves before encoding" in {
      val badValues: Chunk[Structure.Value] = Chunk(
        Structure.Value.Bytes(Span.from(Array(1.toByte, 2.toByte))),
        Structure.Value.Record(
          Chunk("nested" -> Structure.Value.Bytes(Span.from(Array(1.toByte, 2.toByte))))
        ),
        Structure.Value.MapEntries(Chunk(Structure.Value.Integer(1L) -> Structure.Value.Str("a"))),
        Structure.Value.VariantCase("A", Structure.Value.Null),
        Structure.Value.Instant(java.time.Instant.EPOCH),
        Structure.Value.Duration(java.time.Duration.ZERO),
        Structure.Value.Decimal(Double.NaN),
        Structure.Value.Decimal(Double.PositiveInfinity),
        Structure.Value.BigNum(BigDecimal("1e10001")),
        Structure.Value.BigNum(BigDecimal("1e-10001")),
        Structure.Value.Str("bad\uD800surrogate"),
        Structure.Value.Record(Chunk("bad\uDC00key" -> Structure.Value.Null))
      )
      badValues.foreach { bad =>
        val evt = makeEvent(payload = Payload.Json(bad))
        assert(JsonlCodec.encodeEventLine(evt).isFailure)
        val snap = Snapshot(
          streamId = StreamId.parse("s1").mustOk,
          streamVersion = StreamVersion.first,
          schemaVersion = SchemaVersion.first,
          payload = Payload.Json(bad),
          recordedAt = Timestamp.parse(0L).mustOk
        )
        assert(JsonlCodec.encodeSnapshot(snap).isFailure)
      }

      // Depth round-trip boundary: payload depth 510 (+2 envelope levels = 512) encodes AND decodes
      // safely on JVM, Scala.js (V8), and Scala Native; payload depth 511 (+2 = 513) is rejected at
      // encode time so no undecodable line is emitted.
      def nestEmptyArrays(levels: Int): Structure.Value =
        (0 until levels).foldLeft[Structure.Value](Structure.Value.Sequence(Chunk.empty)) {
          case (inner, _) => Structure.Value.Sequence(Chunk(inner))
        }
      val depth510 = nestEmptyArrays(509)
      val depth511 = nestEmptyArrays(510)
      val okLine = JsonlCodec.encodeEventLine(makeEvent(payload = Payload.Json(depth510)))
      assert(okLine.isSuccess)
      assert(JsonlCodec.decodeEventLine(okLine.mustOk).isSuccess)
      assert(JsonlCodec.encodeEventLine(makeEvent(payload = Payload.Json(depth511))).isFailure)
      assert(
        JsonlCodec
          .validatePersistableJsonWith(nestEmptyArrays(3), maxDepth = 3, maxCollectionEntries = 10)
          .isFailure
      )
    }

    "enforces strict RFC 8259 syntax, integer-token strictness, duplicate-key rejection, depth, and exponent limits" in {
      val base =
        """{"v":1,"global_position":1,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":"""

      // Non-integer tokens (1.0, 1e2, > Long.MaxValue) in integer coordinate fields fail with InvalidField.
      val badIntCoords = Chunk(
        """{"v":1,"global_position":1.0,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}""",
        """{"v":1,"global_position":1e2,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}""",
        """{"v":1,"global_position":9223372036854775808,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}"""
      )
      badIntCoords.foreach { line =>
        JsonlCodec.decodeEventLine(line) match
          case Result.Failure(JsonlFormatError.InvalidField("global_position", _)) => assert(true)
          case other                                                               =>
            assert(false, s"expected InvalidField(global_position) for $line, got $other")
      }

      // Malformed RFC 8259 spellings rejected as InvalidJson on all 3 targets.
      val badJsonLines = Chunk(
        """{"v":01,"global_position":1,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}""",
        s"""$base{"json":1.}}""",
        s"""$base{"json":"\\q"}}""",
        s"""$base{"json":"a\u0000b"}}""",
        s"""$base{"json":"a\nb"}}""",
        s"""$base{"json":"\\uD800"}}""",
        s"""$base{"json":1e2147483648}}"""
      )
      badJsonLines.foreach { line =>
        JsonlCodec.decodeEventLine(line) match
          case Result.Failure(JsonlFormatError.InvalidJson(_)) => assert(true)
          case other => assert(false, s"expected InvalidJson for $line, got $other")
      }

      // Valid escaped controls & paired surrogate escape accepted.
      val goodEscapes = s"""$base{"json":"a\\u0000b\\nc\\uD83C\\uDF19"}}"""
      assert(JsonlCodec.decodeEventLine(goodEscapes).isSuccess)

      // Duplicate envelope keys and union keys rejected.
      assert(
        JsonlCodec
          .decodeEventLine(
            """{"v":1,"v":2,"global_position":1,"stream_id":"s1","stream_version":1,"event_id":"e1","event_type":"t1","schema_version":1,"recorded_at":1,"payload":{"json":1}}"""
          )
          .isFailure
      )
      assert(
        JsonlCodec.decodeEventLine(s"""$base{"json":1,"json":2}}""").isFailure
      )
      assert(
        JsonlCodec.decodeEventLine(s"""$base{}}""") match
          case Result.Failure(JsonlFormatError.InvalidPayloadUnion(_)) => true
          case _                                                       => false
      )
      assert(
        JsonlCodec
          .decodeEventLine(
            s"""$base{"json":1,"binary":{"content_type":"a/b","data_base64":""}}}"""
          ) match
          case Result.Failure(JsonlFormatError.InvalidPayloadUnion(_)) => true
          case _                                                       => false
      )
      assert(
        JsonlCodec.decodeEventLine(s"""$base{"xml":"<a/>"}}""") match
          case Result.Failure(JsonlFormatError.InvalidPayloadUnion(_)) => true
          case _                                                       => false
      )

      // Depth boundary: 500 levels accepted (within maxJsonDepth = 512), 515 rejected.
      val deepOk = ("[" * 500) + "1" + ("]" * 500)
      assert(JsonlCodec.decodeEventLine(s"""$base{"json":$deepOk}}""").isSuccess)
      val deepBad = ("[" * 515) + "1" + ("]" * 515)
      assert(JsonlCodec.decodeEventLine(s"""$base{"json":$deepBad}}""").isFailure)

      // Effective collection entry limit helper check (both JSON collections and custom metadata).
      assert(
        JsonlCodec.validateRfc8259Json("[1,2]", maxDepth = 16, maxCollectionEntries = 1).isFailure
      )
      assert(
        JsonlCodec
          .validateRfc8259Json("""{"x":1,"y":2}""", maxDepth = 16, maxCollectionEntries = 1)
          .isFailure
      )
      val metaTwo = EventMetadata.empty.withCustom("a", "1").withCustom("b", "2")
      assert(JsonlCodec.validateMetadataForEncodeWith(metaTwo, maxCollectionEntries = 2).isSuccess)
      assert(
        JsonlCodec.validateMetadataForEncodeWith(metaTwo, maxCollectionEntries = 1) match
          case Result.Failure(JsonlFormatError.InvalidField("metadata.custom", _)) => true
          case _                                                                   => false
      )
    }

    "enforces strict Base64 matrix matching MoonBit v1 reader parity" in {
      assert(JsonlCodec.decodeBase64Strict("") == Result.Success(Chunk.empty))
      assert(JsonlCodec.decodeBase64Strict("AA==") == Result.Success(Chunk(0.toByte)))
      assert(JsonlCodec.decodeBase64Strict("AAA=") == Result.Success(Chunk(0.toByte, 0.toByte)))
      // MoonBit v1 unpadded 2/3-char groups accepted on read; encode writes canonical padded.
      assert(JsonlCodec.decodeBase64Strict("AA") == Result.Success(Chunk(0.toByte)))
      assert(JsonlCodec.decodeBase64Strict("AAA") == Result.Success(Chunk(0.toByte, 0.toByte)))
      assert(JsonlCodec.encodeBase64(Chunk(0.toByte)) == "AA==")
      assert(JsonlCodec.encodeBase64(Chunk(0.toByte, 0.toByte)) == "AAA=")

      val invalidBase64 = Chunk(
        "AB==",
        "AAB=",
        "AB",
        "AAB",
        "AA=A",
        "AAA=AAAA",
        "AA==AAAA",
        "A",
        "AA= ",
        " AA==",
        "AA\n==",
        "ab-_",
        "===="
      )
      invalidBase64.foreach { raw =>
        JsonlCodec.decodeBase64Strict(raw) match
          case Result.Failure(JsonlFormatError.InvalidField("payload.binary.data_base64", _)) =>
            assert(true)
          case other =>
            assert(
              false,
              s"expected InvalidField(payload.binary.data_base64) for '$raw', got $other"
            )
      }
    }

    "enforces strict RFC 3629 UTF-8 decoding and rejects mixed-stream encodeEventBatch" in {
      assert(JsonlCodec.decodeUtf8Strict(utf8("hello é🌙\uD83F\uDFFF")).isSuccess)
      // Valid U+10FFFF (F4 8F BF BF)
      assert(
        JsonlCodec
          .decodeUtf8Strict(Chunk(0xf4.toByte, 0x8f.toByte, 0xbf.toByte, 0xbf.toByte))
          .isSuccess
      )
      // Overlong, surrogate, out-of-range, truncated, stray continuation
      val badUtf8 = Chunk(
        Chunk(0xc0.toByte, 0xaf.toByte),
        Chunk(0xed.toByte, 0xa0.toByte, 0x80.toByte),
        Chunk(0xf4.toByte, 0x90.toByte, 0x80.toByte, 0x80.toByte),
        Chunk(0xe2.toByte, 0x82.toByte),
        Chunk(0x80.toByte)
      )
      badUtf8.foreach(raw => assert(JsonlCodec.decodeUtf8Strict(raw).isFailure))

      val e1 = makeEvent(stream = "s1", version = 1L, pos = 1L, id = "e1")
      val e2 = makeEvent(stream = "s2", version = 1L, pos = 2L, id = "e2")
      assert(JsonlCodec.encodeEventBatch(Chunk(e1, e2)) match
        case Result.Failure(JsonlFormatError.InvalidBatchFraming(_)) => true
        case _                                                       => false)
    }
  }

  "LogScanner" - {
    "classifies complete batches, CRLF, torn tails, mid-file corruption, fatal EOF v:2, and OffsetOverflow" in {
      val e1 = makeEvent(stream = "s1", version = 1L, pos = 1L, id = "e1")
      val e2 = makeEvent(stream = "s1", version = 2L, pos = 2L, id = "e2")
      val e3 = makeEvent(stream = "s1", version = 3L, pos = 3L, id = "e3")
      val b1 = JsonlCodec.encodeEventBatch(Chunk(e1)).mustOk
      val b2 = JsonlCodec.encodeEventBatch(Chunk(e2, e3)).mustOk
      val base100 = ByteOffset.parse(100L).mustOk

      // Complete single + multi-event batches with exact offsets.
      LogScanner.scanLogBytes(b1 ++ b2, base100) match
        case LogScanOutcome.Complete(recs, nextOffset) =>
          assert(recs.size == 3)
          assert(recs(0).byteOffset == base100)
          assert(nextOffset.value == 100L + (b1.size + b2.size).toLong)
        case other => assert(false, s"expected Complete, got $other")

      // CRLF excludes \r from byteLength while advancing nextOffset by 2.
      val line1 = JsonlCodec.encodeEventLine(e1).mustOk
      val crlfBytes = utf8(s"$line1\r\n")
      LogScanner.scanLogBytes(crlfBytes) match
        case LogScanOutcome.Complete(recs, nextOffset) =>
          assert(recs.size == 1)
          assert(recs(0).byteLength.value == utf8(line1).size)
          assert(nextOffset.value == crlfBytes.size.toLong)
        case other => assert(false, s"expected Complete for CRLF, got $other")

      // TornTail: unterminated JSON, invalid UTF-8 + LF at EOF, trailing empty line, incomplete batch.
      val truncated = b1 ++ utf8("""{"v":1,"global_po""")
      assert(LogScanner.scanLogBytes(truncated) match
        case LogScanOutcome.TornTail(recs, validPrefix, _) =>
          recs.size == 1 && validPrefix.value == b1.size.toLong
        case _ => false)
      val badUtf8Tail = b1 ++ Chunk(0xff.toByte, 0xfe.toByte, '\n'.toByte)
      assert(LogScanner.scanLogBytes(badUtf8Tail) match
        case LogScanOutcome.TornTail(recs, validPrefix, _) =>
          recs.size == 1 && validPrefix.value == b1.size.toLong
        case _ => false)
      val trailingEmpty = b1 ++ utf8("\n")
      assert(LogScanner.scanLogBytes(trailingEmpty) match
        case LogScanOutcome.TornTail(recs, validPrefix, _) =>
          recs.size == 1 && validPrefix.value == b1.size.toLong
        case _ => false)
      val partialBatchLine =
        JsonlCodec
          .encodeEventLine(e2, Maybe.Present(BatchPosition.parse(0, 2).mustOk))
          .toMaybe
          .get
      assert(LogScanner.scanLogBytes(b1 ++ utf8(s"$partialBatchLine\n")) match
        case LogScanOutcome.TornTail(recs, validPrefix, _) =>
          recs.size == 1 && validPrefix.value == b1.size.toLong
        case _ => false)

      // P1.1 regression: complete LF-terminated v:2, duplicate-key, or invalid-domain-field line at EOF MUST be fatal MidFileCorruption (never TornTail).
      val futureV2Line =
        """{"v":2,"global_position":2,"stream_id":"s1","stream_version":2,"event_id":"e2","event_type":"t1","schema_version":1,"recorded_at":1700000000002,"payload":{"json":{"n":2}}}"""
      assert(LogScanner.scanLogBytes(b1 ++ utf8(s"$futureV2Line\n")) match
        case LogScanOutcome.MidFileCorruption(lineNumber, offset, _) =>
          lineNumber == 2 && offset.value == b1.size.toLong
        case _ => false)
      val dupKeyEofLine =
        """{"v":1,"v":1,"global_position":2,"stream_id":"s1","stream_version":2,"event_id":"e2","event_type":"t1","schema_version":1,"recorded_at":1700000000002,"payload":{"json":{"n":2}}}"""
      assert(LogScanner.scanLogBytes(b1 ++ utf8(s"$dupKeyEofLine\n")) match
        case LogScanOutcome.MidFileCorruption(2, _, _) => true
        case _                                         => false)
      val invalidDomainEofLine =
        """{"v":1,"global_position":0,"stream_id":"s1","stream_version":2,"event_id":"e2","event_type":"t1","schema_version":1,"recorded_at":1700000000002,"payload":{"json":{"n":2}}}"""
      assert(LogScanner.scanLogBytes(b1 ++ utf8(s"$invalidDomainEofLine\n")) match
        case LogScanOutcome.MidFileCorruption(2, _, _) => true
        case _                                         => false)

      // Raw final-line StreamId mismatch in a multi-event batch is fatal MidFileCorruption.
      val otherStreamEvt = makeEvent(stream = "s2", version = 1L, pos = 3L, id = "e3")
      val wrongStreamLine2 = JsonlCodec
        .encodeEventLine(otherStreamEvt, Maybe.Present(BatchPosition.parse(1, 2).mustOk))
        .toMaybe
        .get
      assert(
        LogScanner.scanLogBytes(utf8(s"$partialBatchLine\n$wrongStreamLine2\n")) match
          case LogScanOutcome.MidFileCorruption(2, _, _) => true
          case _                                         => false
      )

      // Interior empty line & corrupt line before valid line -> MidFileCorruption.
      assert(LogScanner.scanLogBytes(b1 ++ utf8("\n") ++ b2) match
        case LogScanOutcome.MidFileCorruption(2, _, _) => true
        case _                                         => false)
      assert(LogScanner.scanLogBytes(b1 ++ utf8("{bad}\n") ++ b2) match
        case LogScanOutcome.MidFileCorruption(2, _, _) => true
        case _                                         => false)

      // P2.4 OffsetOverflow boundary matrix.
      val maxOff = ByteOffset.parse(Long.MaxValue).mustOk
      assert(
        LogScanner.scanLogBytes(Chunk.empty, maxOff) == LogScanOutcome.Complete(Chunk.empty, maxOff)
      )
      val exactFitBase = ByteOffset.parse(Long.MaxValue - b1.size.toLong).mustOk
      assert(LogScanner.scanLogBytes(b1, exactFitBase) match
        case LogScanOutcome.Complete(recs, next) => recs.size == 1 && next == maxOff
        case _                                   => false)
      val overflowBase = ByteOffset.parse(Long.MaxValue - b1.size.toLong + 1L).mustOk
      assert(LogScanner.scanLogBytes(b1, overflowBase) match
        case LogScanOutcome.OffsetOverflow(1, _) => true
        case _                                   => false)
      assert(LogScanner.scanLogBytes(utf8("x"), maxOff) match
        case LogScanOutcome.OffsetOverflow(1, _) => true
        case _                                   => false)
    }

    "produces identical outcomes under Incremental chunked scanning across arbitrary chunk boundaries" in {
      val e1 = makeEvent(version = 1L, pos = 1L, id = "e1")
      val e2 = makeEvent(version = 2L, pos = 2L, id = "e2")
      val e3 = makeEvent(version = 3L, pos = 3L, id = "e3")
      val batch2 = JsonlCodec.encodeEventBatch(Chunk(e1, e2)).mustOk
      val single3 = JsonlCodec.encodeEventBatch(Chunk(e3)).mustOk
      val line1 = JsonlCodec
        .encodeEventLine(e1, Maybe.Present(BatchPosition.parse(0, 2).mustOk))
        .toMaybe
        .get
      val v2Line =
        """{"v":2,"global_position":9,"stream_id":"s1","stream_version":9,"event_id":"e9","event_type":"t","recorded_at":1,"payload":{"json":1}}"""

      val samples = Chunk(
        batch2 ++ single3,
        utf8(s"$line1\r\n") ++ single3,
        batch2 ++ utf8("{\"v\":1,truncated"),
        batch2 ++ utf8("{broken json}\n"),
        batch2 ++ utf8("{broken json}\n") ++ single3,
        batch2 ++ utf8(s"$line1\n"),
        batch2 ++ utf8(s"$v2Line\n"),
        batch2 ++ utf8("\n") ++ single3
      )

      def runChunked(bytes: Chunk[Byte], chunkSize: Int): LogScanOutcome =
        @scala.annotation.tailrec
        def loop(pos: Int, state: LogScanner.Incremental): LogScanOutcome =
          if pos >= bytes.size then state.finish()
          else
            val nextEnd = math.min(bytes.size, pos + chunkSize)
            state.feed(bytes.slice(pos, nextEnd)) match
              case Result.Failure(terminal)  => terminal
              case Result.Success(nextState) => loop(nextEnd, nextState)
              case Result.Panic(cause)       => throw cause
        loop(0, LogScanner.Incremental.init(ByteOffset.zero))

      val chunkSizes = Chunk(1, 7, 37, 128, 1024)
      samples.foreach { sample =>
        val expected = LogScanner.scanLogBytes(sample, ByteOffset.zero)
        chunkSizes.foreach { cs =>
          val actual = runChunked(sample, cs)
          assert(actual == expected, s"chunkSize=$cs diverged: expected=$expected actual=$actual")
        }
      }
    }
  }
end JsonlCodecAndScannerTest
