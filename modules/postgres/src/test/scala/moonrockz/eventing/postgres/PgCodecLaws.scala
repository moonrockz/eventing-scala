package moonrockz.eventing.postgres

import kyo.Chunk
import kyo.Result
import kyo.Structure
import kyo.test.*
import kyo.test.prop.*
import moonrockz.eventing.EventMetadata
import moonrockz.eventing.Payload

class PgCodecLaws extends PropertyTest[Any]:
  private def unwrap[E, A](result: Result[E, A]): A =
    result match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(err.toString)
      case Result.Panic(cause) => throw cause

  private def genIntRange(min: Int, max: Int): Gen[Int] =
    val span = max.toLong - min.toLong + 1L
    Gen.long.map { raw =>
      val rem = raw % span
      val nonNeg = if rem < 0L then rem + span else rem
      (min.toLong + nonNeg).toInt
    }

  private val asciiChars: IndexedSeq[Char] =
    (('a'.to('z')) ++ ('A'.to('Z')) ++ ('0'.to('9')) ++ Seq('_', '-', ' ')).toIndexedSeq

  private val genAsciiString: Gen[String] =
    for
      len <- genIntRange(1, 12)
      idxs <- Gen.listOfN(len, genIntRange(0, asciiChars.length - 1))
    yield idxs.map(asciiChars).mkString

  "PgCodec laws" - {
    "canonicalizes JSON object key order identically and round-trips through Jsonb" - {
      forAll(genAsciiString, genAsciiString, Gen.long) { (k1Raw, k2Raw, num) =>
        val k1 = s"a_$k1Raw"
        val k2 = s"z_$k2Raw"
        val p1 = Payload.Json(
          Structure.Value.Record(
            Chunk(k1 -> Structure.Value.Integer(num), k2 -> Structure.Value.Str(k1Raw))
          )
        )
        val p2 = Payload.Json(
          Structure.Value.Record(
            Chunk(k2 -> Structure.Value.Str(k1Raw), k1 -> Structure.Value.Integer(num))
          )
        )
        val e1 = unwrap(PgEncodedPayload.fromPayload(p1))
        val e2 = unwrap(PgEncodedPayload.fromPayload(p2))
        assert(e1.kind == PgPayloadKind.Jsonb)
        assert(e1.dataJson == e2.dataJson)
        assert(e1.canonicalPayload == e2.canonicalPayload)
        val decoded = unwrap(
          PgCodec.decodePgPayload(e1.kind.asString, e1.dataJson, e1.dataBinary, e1.contentType)
        )
        assert(decoded == e1.canonicalPayload)
      }
    }

    "routes any NUL-bearing JSON string to JsonRaw and round-trips losslessly" - {
      forAll(genAsciiString, genAsciiString) { (prefix, suffix) =>
        val payload = Payload.Json(
          Structure.Value.Record(Chunk("msg" -> Structure.Value.Str(s"$prefix\u0000$suffix")))
        )
        val enc = unwrap(PgEncodedPayload.fromPayload(payload))
        assert(enc.kind == PgPayloadKind.JsonRaw)
        assert(enc.dataJson.isEmpty && enc.dataBinary.isDefined)
        val decoded = unwrap(
          PgCodec.decodePgPayload(enc.kind.asString, enc.dataJson, enc.dataBinary, enc.contentType)
        )
        assert(decoded == enc.canonicalPayload)
      }
    }

    "round-trips custom EventMetadata with or without NUL bytes" - {
      forAll(genAsciiString, genAsciiString, Gen.boolean) { (k, v, injectNul) =>
        val value = if injectNul then s"$v\u0000x" else v
        val meta = EventMetadata(custom = Map(k -> value))
        val enc = unwrap(PgEncodedMetadata.fromMetadata(meta))
        assert(enc.metadataRaw.isDefined == injectNul)
        val dec = unwrap(
          PgCodec.decodePgMetadata(
            enc.correlationId,
            enc.causationId,
            enc.metadataJson,
            enc.metadataRaw
          )
        )
        assert(dec == meta)
      }
    }
  }
end PgCodecLaws
