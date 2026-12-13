package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Structure
import kyo.test.*
import moonrockz.eventing.CausationId
import moonrockz.eventing.ContentType
import moonrockz.eventing.CorrelationId
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.ExpectedVersion
import moonrockz.eventing.Payload
import moonrockz.eventing.StreamVersion
import moonrockz.eventing.Timestamp

class PgCodecTest extends Test:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  "PgPayloadKind and PgEncodedPayload" - {
    "round-trips Jsonb, JsonRaw (with NUL), and Binary payloads losslessly" in {
      assert(PgPayloadKind.parse("jsonb") == Result.Success(PgPayloadKind.Jsonb))
      assert(PgPayloadKind.parse("json_raw") == Result.Success(PgPayloadKind.JsonRaw))
      assert(PgPayloadKind.parse("binary") == Result.Success(PgPayloadKind.Binary))
      assert(PgPayloadKind.parse("xml").isFailure)

      val normalJson = Payload.Json(
        Structure.Value.Record(
          Chunk(
            "zz" -> Structure.Value.Integer(1L),
            "a" -> Structure.Value.Str("hello")
          )
        )
      )
      val encJsonb = unwrap(PgEncodedPayload.fromPayload(normalJson))
      assert(encJsonb.kind == PgPayloadKind.Jsonb)
      assert(encJsonb.dataJson.isDefined)
      assert(encJsonb.dataBinary.isEmpty)
      assert(encJsonb.contentType.isEmpty)
      val decJsonb = unwrap(
        PgCodec.decodePgPayload(
          "jsonb",
          encJsonb.dataJson,
          encJsonb.dataBinary,
          encJsonb.contentType
        )
      )
      assert(decJsonb == encJsonb.canonicalPayload)

      // Canonical key-order invariance: {"zz":1,"a":"hello"} == {"a":"hello","zz":1}
      val reorderedJson = Payload.Json(
        Structure.Value.Record(
          Chunk(
            "a" -> Structure.Value.Str("hello"),
            "zz" -> Structure.Value.Integer(1L)
          )
        )
      )
      val encReordered = unwrap(PgEncodedPayload.fromPayload(reorderedJson))
      assert(encJsonb.dataJson == encReordered.dataJson)
      assert(encJsonb.canonicalPayload == encReordered.canonicalPayload)

      // JSON containing \u0000 routes to 'json_raw' BYTEA and decodes back as Payload.Json.
      val nulVal = Structure.Value.Record(
        Chunk("k\u00001" -> Structure.Value.Str("a\u0000b"))
      )
      val nulJson = Payload.Json(nulVal)
      assert(PgCodec.jsonContainsNul(nulVal))
      val encRaw = unwrap(PgEncodedPayload.fromPayload(nulJson))
      assert(encRaw.kind == PgPayloadKind.JsonRaw)
      assert(encRaw.dataJson.isEmpty)
      assert(encRaw.dataBinary.isDefined)
      assert(encRaw.contentType.isEmpty)
      val decRaw = unwrap(
        PgCodec.decodePgPayload("json_raw", encRaw.dataJson, encRaw.dataBinary, encRaw.contentType)
      )
      assert(decRaw == encRaw.canonicalPayload)

      // Negative zero (-0.0) normalizes to 0.0 across targets and matches PostgreSQL JSONB numeric.
      val negZero =
        unwrap(PgEncodedPayload.fromPayload(Payload.Json(Structure.Value.Decimal(-0.0))))
      val posZero = unwrap(PgEncodedPayload.fromPayload(Payload.Json(Structure.Value.Decimal(0.0))))
      assert(negZero.dataJson == posZero.dataJson)
      assert(negZero.canonicalPayload == posZero.canonicalPayload)

      // Control characters, quotes, and backslashes in JSON object keys escape per RFC 8259.
      val trickyKeyVal = Structure.Value.Record(
        Chunk("a\nb\tc\u0001\"\\" -> Structure.Value.Str("ok"))
      )
      val encTricky = unwrap(PgEncodedPayload.fromPayload(Payload.Json(trickyKeyVal)))
      assert(encTricky.kind == PgPayloadKind.Jsonb)
      val decTricky = unwrap(
        PgCodec.decodePgPayload(
          "jsonb",
          encTricky.dataJson,
          encTricky.dataBinary,
          encTricky.contentType
        )
      )
      assert(decTricky == encTricky.canonicalPayload)

      // Binary payload preserves arbitrary bytes including 0x00 and 0xff.
      val ct = unwrap(ContentType.parse("application/octet-stream"))
      val bin = Payload.Binary(Chunk[Byte](0, 1, 127, -128, -1), ct)
      val encBin = unwrap(PgEncodedPayload.fromPayload(bin))
      assert(encBin.kind == PgPayloadKind.Binary)
      assert(encBin.dataJson.isEmpty)
      assert(encBin.dataBinary == Maybe.Present(Chunk[Byte](0, 1, 127, -128, -1)))
      assert(encBin.contentType == Maybe.Present("application/octet-stream"))
      val decBin = unwrap(
        PgCodec.decodePgPayload("binary", encBin.dataJson, encBin.dataBinary, encBin.contentType)
      )
      assert(decBin == bin)
    }

    "rejects non-finite numbers, extreme exponents, lone surrogates, duplicate keys, and corrupt rows" in {
      assert(
        PgEncodedPayload
          .fromPayload(Payload.Json(Structure.Value.Decimal(Double.NaN)))
          .isFailure
      )
      assert(
        PgEncodedPayload
          .fromPayload(Payload.Json(Structure.Value.Decimal(Double.PositiveInfinity)))
          .isFailure
      )
      assert(
        PgEncodedPayload
          .fromPayload(Payload.Json(Structure.Value.Decimal(Double.NegativeInfinity)))
          .isFailure
      )
      assert(
        PgEncodedPayload
          .fromPayload(Payload.Json(Structure.Value.BigNum(BigDecimal("1e400"))))
          .isFailure
      )
      assert(
        PgEncodedPayload
          .fromPayload(Payload.Json(Structure.Value.Str("bad\uD800surrogate")))
          .isFailure
      )
      assert(
        PgEncodedPayload
          .fromPayload(
            Payload.Json(
              Structure.Value.Record(
                Chunk("dup" -> Structure.Value.Integer(1L), "dup" -> Structure.Value.Integer(2L))
              )
            )
          )
          .isFailure
      )
      assert(PgCodec.validateStrictJsonText("01").isFailure)
      assert(PgCodec.validateStrictJsonText("{\"a\":1,\"a\":2}").isFailure)
      assert(PgCodec.validateStrictJsonText("{\"a\":1} trailing").isFailure)

      // Corrupt stored row shapes fail with StorageError.
      assert(
        PgCodec
          .decodePgPayload("jsonb", Maybe.empty, Maybe.empty, Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
      assert(
        PgCodec
          .decodePgPayload("json_raw", Maybe.empty, Maybe.Present(Chunk[Byte](-1, -2)), Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
      assert(
        PgCodec
          .decodePgPayload("binary", Maybe.empty, Maybe.Present(Chunk[Byte](1)), Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
      assert(
        PgCodec
          .decodePgPayload("bogus", Maybe.empty, Maybe.empty, Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
    }
  }

  "PgEncodedMetadata, timestamps, and ExpectedVersion encoding" - {
    "round-trips normal and NUL-bearing custom metadata and rejects NUL in correlation/causation" in {
      val corr = unwrap(CorrelationId.parse("corr-1"))
      val caus = unwrap(CausationId.parse("caus-1"))
      val normalMeta = EventMetadata(
        correlationId = Maybe.Present(corr),
        causationId = Maybe.Present(caus),
        custom = Map("tenant" -> "acme", "region" -> "us")
      )
      val encNormal = unwrap(PgEncodedMetadata.fromMetadata(normalMeta))
      assert(encNormal.metadataRaw.isEmpty)
      val decNormal = unwrap(
        PgCodec.decodePgMetadata(
          encNormal.correlationId,
          encNormal.causationId,
          encNormal.metadataJson,
          encNormal.metadataRaw
        )
      )
      assert(decNormal == normalMeta)

      val nulMeta = EventMetadata(custom = Map("trace" -> "a\u0000b"))
      val encNul = unwrap(PgEncodedMetadata.fromMetadata(nulMeta))
      assert(encNul.metadataJson == "{}")
      assert(encNul.metadataRaw.isDefined)
      val decNul = unwrap(
        PgCodec.decodePgMetadata(
          encNul.correlationId,
          encNul.causationId,
          encNul.metadataJson,
          encNul.metadataRaw
        )
      )
      assert(decNul == nulMeta)

      assert(CorrelationId.parse("bad\u0000corr").isFailure)
      assert(PgCodec.validatePgText("correlation_id", "bad\u0000corr").isFailure)
      // Corrupt metadata shapes (non-object JSON or non-string custom value) fail with StorageError.
      assert(
        PgCodec
          .decodePgMetadata(Maybe.empty, Maybe.empty, "[1,2]", Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
      assert(
        PgCodec
          .decodePgMetadata(Maybe.empty, Maybe.empty, "{\"count\":42}", Maybe.empty)
          .failure
          .exists(_.isInstanceOf[EventStoreError.StorageError])
      )
    }

    "enforces finite PostgreSQL TIMESTAMPTZ bounds and encodes all ExpectedVersion variants" in {
      assert(PgCodec.validatePgTimestamp(Timestamp.zero) == Result.Success(0L))
      val maxTs = unwrap(Timestamp.parse(PgCodec.maxPgTimestampMillis))
      assert(PgCodec.validatePgTimestamp(maxTs) == Result.Success(PgCodec.maxPgTimestampMillis))
      val overTs = unwrap(Timestamp.parse(PgCodec.maxPgTimestampMillis + 1L))
      assert(PgCodec.validatePgTimestamp(overTs).isFailure)
      assert(PgCodec.finiteEpochMillisSql("e.timestamp").contains("isfinite(e.timestamp)"))

      assert(PgCodec.encodeExpectedVersion(ExpectedVersion.Any) == ("any", Maybe.empty))
      assert(PgCodec.encodeExpectedVersion(ExpectedVersion.NoStream) == ("no_stream", Maybe.empty))
      assert(
        PgCodec.encodeExpectedVersion(ExpectedVersion.StreamExists) == (
          "stream_exists",
          Maybe.empty
        )
      )
      val v7 = unwrap(StreamVersion.parse(7L))
      assert(
        PgCodec.encodeExpectedVersion(ExpectedVersion.Exact(v7)) == ("exact", Maybe.Present(7L))
      )
    }
  }
end PgCodecTest
