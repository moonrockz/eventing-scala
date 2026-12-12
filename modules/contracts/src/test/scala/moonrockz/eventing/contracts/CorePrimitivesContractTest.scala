package moonrockz.eventing.contracts

import kyo.Structure
import kyo.test.*
import moonrockz.eventing.*

/** Executes every boundary vector in `contracts/core/v1/primitives.json` (340 assertions across all
  * 15 domain primitives) identically on JVM, Scala.js, and Scala Native.
  */
class CorePrimitivesContractTest extends Test:
  import ContractJsonHelper.*

  private lazy val rootObj: Map[String, Structure.Value] =
    asObj(parseJson(ContractFixtures.corePrimitivesJson, "core/v1/primitives.json"), "root")

  private def parseIdentifierByKind(kind: String, input: String): Either[IdentifierError, String] =
    kind match
      case "streamId"       => StreamId.parse(input).map(_.value)
      case "streamType"     => StreamType.parse(input).map(_.value)
      case "eventId"        => EventId.parse(input).map(_.value)
      case "eventType"      => EventType.parse(input).map(_.value)
      case "correlationId"  => CorrelationId.parse(input).map(_.value)
      case "causationId"    => CausationId.parse(input).map(_.value)
      case "projectionName" => ProjectionName.parse(input).map(_.value)
      case other            => throw new AssertionError(s"Unknown identifier kind: $other")

  private def encodeIdentifierOutcome(res: Either[IdentifierError, String]): Structure.Value =
    res match
      case Right(value) => obj("ok" -> str(value))
      case Left(err)    =>
        val ruleJson = err.rule match
          case IdentifierRule.Empty                    => unitVariant("empty")
          case IdentifierRule.SurroundingWhitespace    => unitVariant("surroundingWhitespace")
          case IdentifierRule.ControlCharacter         => unitVariant("controlCharacter")
          case IdentifierRule.InvalidContentTypeFormat => unitVariant("invalidFormat")
          case IdentifierRule.TooLong(max, actual)     =>
            wireTag("tooLong", obj("maxLength" -> intVal(max), "actualLength" -> intVal(actual)))
        obj("err" -> ruleJson)

  "contracts/core/v1/primitives.json" - {
    "verifies contract metadata and all 7 identifier kinds x 37 boundary samples (259 vectors)" in {
      assert(ContractFixtures.version.trim == "0.1.0")
      assert(asInt(field(rootObj, "contractVersion", "root"), "contractVersion") == 1)

      val kinds = asSeq(field(rootObj, "identifierKinds", "root"), "identifierKinds").map(
        asStr(_, "identifierKind")
      )
      val samples = asSeq(field(rootObj, "identifierSamples", "root"), "identifierSamples")
      assert(kinds.length == 7)
      assert(samples.length == 37)

      val mismatches = for
        kind <- kinds
        sample <- samples
        sObj = asObj(sample, s"identifierSample($kind)")
        name = asStr(field(sObj, "name", "sample"), "name")
        input = asStr(field(sObj, "input", name), "input")
        expected = field(sObj, "expected", name)
        actual = encodeIdentifierOutcome(parseIdentifierByKind(kind, input))
        if !jsonEquals(actual, expected)
      yield s"$kind/$name: expected=$expected actual=$actual"

      assert(mismatches.isEmpty)
    }

    "verifies all 14 ContentType boundary samples" in {
      val samples = asSeq(field(rootObj, "contentTypeSamples", "root"), "contentTypeSamples")
      assert(samples.length == 14)

      val mismatches = samples.flatMap { sample =>
        val sObj = asObj(sample, "contentTypeSample")
        val name = asStr(field(sObj, "name", "sample"), "name")
        val input = asStr(field(sObj, "input", name), "input")
        val expected = field(sObj, "expected", name)
        val actual = encodeIdentifierOutcome(ContentType.parse(input).map(_.value))
        if jsonEquals(actual, expected) then None
        else Some(s"contentType/$name: expected=$expected actual=$actual")
      }
      assert(mismatches.isEmpty)
    }

    "verifies all 3 positive Int64 kinds x 10 samples (30 vectors) and 10 Timestamp samples" in {
      val kinds = asSeq(field(rootObj, "positiveInt64Kinds", "root"), "positiveInt64Kinds").map(
        asStr(_, "positiveInt64Kind")
      )
      val posSamples =
        asSeq(field(rootObj, "positiveInt64Samples", "root"), "positiveInt64Samples")
      assert(kinds.length == 3)
      assert(posSamples.length == 10)

      val posMismatches = for
        kind <- kinds
        sample <- posSamples
        sObj = asObj(sample, s"pos64($kind)")
        name = asStr(field(sObj, "name", "sample"), "name")
        raw = asDecimalLong(field(sObj, "input", name), s"$name.input")
        expected = field(sObj, "expected", name)
        parsed = kind match
          case "streamVersion"   => StreamVersion.parse(raw).map(_.toLong)
          case "globalPosition"  => GlobalPosition.parse(raw).map(_.toLong)
          case "snapshotVersion" => SnapshotVersion.parse(raw).map(_.toLong)
          case other             => throw new AssertionError(s"Unknown positiveInt64Kind: $other")
        actual = parsed match
          case Right(v) => obj("ok" -> longStr(v))
          case Left(_)  => obj("err" -> unitVariant("nonPositive"))
        if !jsonEquals(actual, expected)
      yield s"$kind/$name: expected=$expected actual=$actual"

      val tsSamples = asSeq(field(rootObj, "timestampSamples", "root"), "timestampSamples")
      assert(tsSamples.length == 10)

      val tsMismatches = tsSamples.flatMap { sample =>
        val sObj = asObj(sample, "timestampSample")
        val name = asStr(field(sObj, "name", "sample"), "name")
        val raw = asDecimalLong(field(sObj, "input", name), s"$name.input")
        val expected = field(sObj, "expected", name)
        val actual = Timestamp.parse(raw) match
          case Right(ts) => obj("ok" -> longStr(ts.epochMillis))
          case Left(_)   => obj("err" -> unitVariant("negative"))
        if jsonEquals(actual, expected) then None
        else Some(s"timestamp/$name: expected=$expected actual=$actual")
      }

      assert(posMismatches.isEmpty)
      assert(tsMismatches.isEmpty)
    }

    "verifies all 2 positive Int32 kinds x 9 samples (18 vectors) and 9 RetryPolicy samples" in {
      val kinds = asSeq(field(rootObj, "positiveInt32Kinds", "root"), "positiveInt32Kinds").map(
        asStr(_, "positiveInt32Kind")
      )
      val int32Samples =
        asSeq(field(rootObj, "positiveInt32Samples", "root"), "positiveInt32Samples")
      assert(kinds.length == 2)
      assert(int32Samples.length == 9)

      val int32Mismatches = for
        kind <- kinds
        sample <- int32Samples
        sObj = asObj(sample, s"pos32($kind)")
        name = asStr(field(sObj, "name", "sample"), "name")
        raw = asInt(field(sObj, "input", name), s"$name.input")
        expected = field(sObj, "expected", name)
        parsed = kind match
          case "schemaVersion" => SchemaVersion.parse(raw).map(_.toInt)
          case "batchSize"     => BatchSize.parse(raw).map(_.toInt)
          case other           => throw new AssertionError(s"Unknown positiveInt32Kind: $other")
        actual = parsed match
          case Right(v) => obj("ok" -> intVal(v))
          case Left(_)  => obj("err" -> unitVariant("nonPositive"))
        if !jsonEquals(actual, expected)
      yield s"$kind/$name: expected=$expected actual=$actual"

      val retrySamples = asSeq(field(rootObj, "retryPolicySamples", "root"), "retryPolicySamples")
      assert(retrySamples.length == 9)

      val retryMismatches = retrySamples.flatMap { sample =>
        val sObj = asObj(sample, "retryPolicySample")
        val name = asStr(field(sObj, "name", "sample"), "name")
        val raw = asInt(field(sObj, "input", name), s"$name.input")
        val expected = field(sObj, "expected", name)
        val actual = RetryPolicy.parse(raw) match
          case Right(rp) => obj("ok" -> intVal(rp.maxAttempts))
          case Left(RetryPolicyError.NonPositiveMaxAttempts(_)) =>
            obj("err" -> unitVariant("nonPositiveMaxAttempts"))
        if jsonEquals(actual, expected) then None
        else Some(s"retryPolicy/$name: expected=$expected actual=$actual")
      }

      assert(int32Mismatches.isEmpty)
      assert(retryMismatches.isEmpty)
    }
  }
end CorePrimitivesContractTest
