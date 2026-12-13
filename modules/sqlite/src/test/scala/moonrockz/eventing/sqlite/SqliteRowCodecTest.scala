package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Span
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.CausationId
import moonrockz.eventing.CodecError
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventClock
import moonrockz.eventing.EventId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.EventType
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.Payload
import moonrockz.eventing.ProposedEvent
import moonrockz.eventing.SchemaVersion
import moonrockz.eventing.StreamId
import moonrockz.eventing.StreamType
import moonrockz.eventing.Timestamp

class SqliteRowCodecTest extends Test:
  private val fixedClock: EventClock =
    EventClock.fixed(
      Timestamp
        .parse(1_700_000_000_000L)
        .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
    )

  private def mustStreamId(raw: String): StreamId =
    StreamId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustStreamType(raw: String): StreamType =
    StreamType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventId(raw: String): EventId =
    EventId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustEventType(raw: String): EventType =
    EventType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustContentType(raw: String): ContentType =
    ContentType
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustCorrelationId(raw: String): CorrelationId =
    CorrelationId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  private def mustCausationId(raw: String): CausationId =
    CausationId
      .parse(raw)
      .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)

  "SqliteRowCodec round-trips and canonicalization" - {
    "round-trips JSON, empty Binary, non-empty Binary, metadata, and >2^53-1 64-bit integers losslessly" in {
      Scope.run {
        for
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(fixedClock))
          store = db.eventStore
          stream = mustStreamId("codec-stream-1")
          meta = EventMetadata(
            correlationId = Maybe.Present(mustCorrelationId("corr-42")),
            causationId = Maybe.Present(mustCausationId("caus-99")),
            custom = Map("actor" -> "alice", "emoji" -> "🌙")
          )
          jsonPayload = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "gt2p53" -> Structure.Value.Integer(9_007_199_254_740_993L),
                "maxLong" -> Structure.Value.Integer(Long.MaxValue),
                "minLong" -> Structure.Value.Integer(Long.MinValue),
                "nested" -> Structure.Value.Sequence(
                  Chunk(
                    Structure.Value.Bool(true),
                    Structure.Value.Null,
                    Structure.Value.Decimal(1.5)
                  )
                )
              )
            )
          )
          emptyBin = Payload.Binary(Chunk.empty, mustContentType("application/octet-stream"))
          nonEmptyBin =
            Payload.Binary(
              Chunk(0.toByte, 127.toByte, 255.toByte),
              mustContentType("application/x-bin")
            )
          batch = Chunk(
            ProposedEvent(
              mustEventId("c-1"),
              mustEventType("JsonEv"),
              SchemaVersion.first,
              jsonPayload,
              meta
            ),
            ProposedEvent(
              mustEventId("c-2"),
              mustEventType("EmptyBinEv"),
              SchemaVersion.first,
              emptyBin,
              EventMetadata.empty
            ),
            ProposedEvent(
              mustEventId("c-3"),
              mustEventType("BinEv"),
              SchemaVersion.first,
              nonEmptyBin,
              meta
            )
          )
          appended <- store.append(
            stream,
            ExpectedVersion.NoStream,
            batch,
            Maybe.Present(mustStreamType("codec"))
          )
          readBack <- store.readStream(stream)
          allBack <- store.readAll()
        yield
          assert(appended.recordedEvents == readBack)
          assert(readBack == allBack)
          assert(readBack(0).data == jsonPayload)
          assert(readBack(0).metadata == meta)
          assert(readBack(1).data == emptyBin)
          assert(readBack(2).data == nonEmptyBin)
      }
    }

    "canonicalizes BigNum consistently across AppendResult, readStream, readAll, and idempotent retry" in {
      Scope.run {
        for
          db <- SqliteDatabase.scoped(SqliteConfig.inMemory(fixedClock))
          store = db.eventStore
          stream = mustStreamId("canon-stream")
          bigPayload = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "whole" -> Structure.Value.BigNum(BigDecimal(1)),
                "frac" -> Structure.Value.BigNum(BigDecimal("1.25"))
              )
            )
          )
          expectedCanonical = Payload.Json(
            Structure.Value.Record(
              Chunk(
                "whole" -> Structure.Value.Integer(1L),
                "frac" -> Structure.Value.Decimal(1.25)
              )
            )
          )
          batch = Chunk(
            ProposedEvent(mustEventId("canon-1"), mustEventType("CanonEv"), payload = bigPayload)
          )
          first <- store.append(stream, ExpectedVersion.NoStream, batch)
          readBack <- store.readStream(stream)
          allBack <- store.readAll()
          retried <- store.append(stream, ExpectedVersion.NoStream, batch)
        yield
          assert(first.recordedEvents(0).data == expectedCanonical)
          assert(first.recordedEvents == readBack)
          assert(readBack == allBack)
          assert(retried == first)
      }
    }
  }

  "SqliteRowCodec validation and corrupt-row errors" - {
    "rejects non-persistable Structure.Value leaves, non-finite decimals, extreme exponents, duplicate keys, and lone surrogates with CodecError" in {
      val badPayloads: List[Payload] = List(
        Payload.Json(Structure.Value.Bytes(Span.from(Array[Byte](1)))),
        Payload.Json(Structure.Value.MapEntries(Chunk.empty)),
        Payload.Json(Structure.Value.VariantCase("A", Structure.Value.Null)),
        Payload.Json(Structure.Value.Instant(java.time.Instant.EPOCH)),
        Payload.Json(Structure.Value.Duration(java.time.Duration.ZERO)),
        Payload.Json(Structure.Value.Decimal(Double.NaN)),
        Payload.Json(Structure.Value.Decimal(Double.PositiveInfinity)),
        Payload.Json(Structure.Value.BigNum(BigDecimal("1e400"))),
        Payload.Json(Structure.Value.Str("bad\uD800surrogate")),
        Payload.Json(
          Structure.Value.Record(
            Chunk("a" -> Structure.Value.Integer(1L), "a" -> Structure.Value.Integer(2L))
          )
        )
      )
      badPayloads.foreach { p =>
        val res = SqliteRowCodec.encodePayload(p)
        assert(res match
          case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
          case _                                                                      => false)
      }

      // Lone surrogate in scalar identifier column or custom metadata
      val badStreamId = mustStreamId("stream-\uD800-bad")
      val ev = ProposedEvent(
        mustEventId("ok-1"),
        mustEventType("Ev"),
        payload = Payload.Json(Structure.Value.Null)
      )
      val idRes = SqliteRowCodec.encodeProposedRow(
        badStreamId,
        Maybe.empty,
        moonrockz.eventing.StreamVersion.first,
        Timestamp
          .parse(0L)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause),
        ev
      )
      assert(idRes match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)

      val badMetaRes =
        SqliteRowCodec.encodeMetadataJson(EventMetadata(custom = Map("k" -> "v\uDC00")))
      assert(badMetaRes match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)
    }

    "rejects non-RFC-8259 syntax and duplicate decoded keys on corrupt stored rows with StorageError" in {
      val badJsonTexts = List(
        "01",
        "1.",
        "{\"x\":1,\"\\u0078\":2}",
        "{\"nested\":{\"a\":1,\"\\u0061\":2}}",
        "\"\\q\"",
        "{\"a\":1e999}"
      )
      badJsonTexts.foreach { bad =>
        val res = SqliteRowCodec.decodePayload("json", None, Some(bad), None)
        assert(res match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
      val badKind = SqliteRowCodec.decodePayload("xml", None, Some("{}"), None)
      assert(badKind match
        case Result.Failure(EventStoreError.StorageError(_)) => true
        case _                                               => false)

      // Corrupt metadata_json: non-object, non-string entry, duplicate key
      val badMetas = List("[]", "{\"k\":123}", "{\"k\":\"a\",\"\\u006b\":\"b\"}")
      badMetas.foreach { raw =>
        assert(SqliteRowCodec.decodeMetadata(None, None, raw) match
          case Result.Failure(EventStoreError.StorageError(_)) => true
          case _                                               => false)
      }
      assert(true)
    }

    "enforces maxJsonDepth boundary (512 accepted, 513 rejected including empty containers) and rejects lone surrogates on Snapshot/Binary" in {
      def nestArray(depth: Int): Structure.Value =
        @scala.annotation.tailrec
        def loop(remaining: Int, acc: Structure.Value): Structure.Value =
          if remaining <= 0 then acc
          else loop(remaining - 1, Structure.Value.Sequence(Chunk(acc)))
        loop(depth - 1, Structure.Value.Sequence(Chunk.empty))

      def nestRecord(depth: Int): Structure.Value =
        @scala.annotation.tailrec
        def loop(remaining: Int, acc: Structure.Value): Structure.Value =
          if remaining <= 0 then acc
          else loop(remaining - 1, Structure.Value.Record(Chunk("a" -> acc)))
        loop(depth - 1, Structure.Value.Record(Chunk.empty))

      val arr512 = nestArray(SqliteRowCodec.maxJsonDepth)
      val arr513 = nestArray(SqliteRowCodec.maxJsonDepth + 1)
      val rec512 = nestRecord(SqliteRowCodec.maxJsonDepth)
      val rec513 = nestRecord(SqliteRowCodec.maxJsonDepth + 1)

      assert(SqliteRowCodec.validatePersistableJson(arr512).isSuccess)
      assert(SqliteRowCodec.validatePersistableJson(rec512).isSuccess)
      assert(SqliteRowCodec.validatePersistableJson(arr513) match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)
      assert(SqliteRowCodec.validatePersistableJson(rec513) match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)

      val raw512 = "[" * SqliteRowCodec.maxJsonDepth + "]" * SqliteRowCodec.maxJsonDepth
      val raw513 = "[" * (SqliteRowCodec.maxJsonDepth + 1) + "]" * (SqliteRowCodec.maxJsonDepth + 1)
      assert(SqliteRowCodec.validateStrictJsonText(raw512).isSuccess)
      assert(SqliteRowCodec.validateStrictJsonText(raw513).isFailure)

      // Lone surrogate in Snapshot.streamId and Payload.Binary contentType
      val badSnap = moonrockz.eventing.Snapshot(
        streamId = mustStreamId("snap-\uD800"),
        streamVersion = moonrockz.eventing.StreamVersion.first,
        schemaVersion = SchemaVersion.first,
        payload = Payload.Json(Structure.Value.Null),
        recordedAt = Timestamp
          .parse(0L)
          .fold(v => v, e => throw new AssertionError(e.toString), cause => throw cause)
      )
      assert(SqliteRowCodec.encodeSnapshotRow(badSnap) match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)
      val badBinPayload = Payload.Binary(Chunk.empty, mustContentType("application/x-\uDC00"))
      assert(SqliteRowCodec.encodePayload(badBinPayload) match
        case Result.Failure(EventStoreError.CodecError(CodecError.EncodeFailed(_))) => true
        case _                                                                      => false)
    }
  }
end SqliteRowCodecTest
