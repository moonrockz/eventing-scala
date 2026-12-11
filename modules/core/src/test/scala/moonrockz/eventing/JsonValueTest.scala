package moonrockz.eventing

import kyo.Chunk
import kyo.Maybe
import kyo.test.*
import scala.collection.immutable.ListMap

class JsonValueTest extends Test[Any]:
  "JsonNumber" - {
    "keeps exact RFC 8259 number text including huge exponents and high precision integers" in {
      val hugeText = "1e9999999999999999999999999"
      val n1Text = "9007199254740992"
      val n2Text = "9007199254740993"

      val parsed =
        for
          huge <- JsonNumber.parse(hugeText)
          n1 <- JsonNumber.parse(n1Text)
          n2 <- JsonNumber.parse(n2Text)
        yield (huge, n1, n2)

      assert(parsed.map(_._1.text) == Right(hugeText))
      assert(parsed.map(_._1.toDouble) == Right(Double.PositiveInfinity))
      assert(parsed.map(_._1.toLong) == Right(Maybe.empty))
      assert(parsed.map { case (_, n1, n2) => n1 != n2 } == Right(true))
      assert(parsed.map(_._2.toLong) == Right(Maybe.Present(9007199254740992L)))
      assert(parsed.map(_._3.toLong) == Right(Maybe.Present(9007199254740993L)))
    }

    "supports valid forms, fromLong, and fromDouble" in {
      val validTexts = List("0", "-0", "42", "-42", "0.5", "-0.25", "1e0", "1E+10", "1.25e-3")
      validTexts.foreach { raw =>
        assert(JsonNumber.parse(raw).map(_.text) == Right(raw))
      }

      val fromMax = JsonNumber.fromLong(Long.MaxValue)
      assert(fromMax.text == Long.MaxValue.toString)
      assert(fromMax.toLong == Maybe.Present(Long.MaxValue))

      val fromMin = JsonNumber.fromLong(Long.MinValue)
      assert(fromMin.text == Long.MinValue.toString)
      assert(fromMin.toLong == Maybe.Present(Long.MinValue))

      assert(JsonNumber.fromDouble(Double.NaN) == Maybe.empty)
      assert(JsonNumber.fromDouble(Double.PositiveInfinity) == Maybe.empty)
      assert(JsonNumber.fromDouble(Double.NegativeInfinity) == Maybe.empty)
      val finite = JsonNumber.fromDouble(12.5)
      assert(finite.map(_.toDouble) == Maybe.Present(12.5))
      assert(finite.map(n => JsonNumber.parse(n.text).isRight) == Maybe.Present(true))
    }

    "rejects text that is not a valid RFC 8259 JSON number" in {
      val invalidTexts = List(
        "",
        "-",
        "+1",
        "01",
        "-01",
        "00",
        ".5",
        "-.5",
        "1.",
        "0.",
        "1e",
        "1E",
        "1e+",
        "1e-",
        " 1",
        "1 ",
        "NaN",
        "Infinity",
        "-Infinity",
        "1.2.3",
        "1e2e3",
        "1_000",
        "0x10",
        "abc"
      )
      invalidTexts.foreach { bad =>
        assert(JsonNumber.parse(bad) == Left(JsonNumberError(bad)))
      }
    }
  }

  "JsonValue" - {
    "preserves structure, compares objects independent of order, and folds" in {
      val obj1 = JsonValue.Obj(
        ListMap(
          "a" -> JsonValue.Number(JsonNumber.fromLong(1L)),
          "b" -> JsonValue.Arr(Chunk(JsonValue.Bool(true), JsonValue.Null, JsonValue.Str("ok")))
        )
      )
      val obj2 = JsonValue.Obj(
        ListMap(
          "b" -> JsonValue.Arr(Chunk(JsonValue.Bool(true), JsonValue.Null, JsonValue.Str("ok"))),
          "a" -> JsonValue.Number(JsonNumber.fromLong(1L))
        )
      )

      assert(obj1 == obj2)

      val nodeCount = obj1.fold[Int](
        onNull = 1,
        onBool = _ => 1,
        onNumber = _ => 1,
        onStr = _ => 1,
        onArr = items => 1 + items.foldLeft(0)(_ + _),
        onObj = fields => 1 + fields.values.foldLeft(0)(_ + _)
      )
      assert(nodeCount == 6)
    }
  }
end JsonValueTest
