package moonrockz.eventing.contracts

import kyo.Chunk
import kyo.Json
import kyo.Result
import kyo.Structure

/** Pure JSON navigation and structural equality helpers for cross-runtime contract tests. */
private[contracts] object ContractJsonHelper:

  def parseJson(raw: String, label: String): Structure.Value =
    Json.decode[Structure.Value](raw) match
      case Result.Success(v)   => v
      case Result.Failure(err) => throw new AssertionError(s"Failed to decode $label: $err")
      case Result.Panic(err)   => throw new AssertionError(s"Panic decoding $label: $err")

  def asObj(v: Structure.Value, ctx: String): Map[String, Structure.Value] =
    v match
      case Structure.Value.Record(fields) => fields.toMap
      case other => throw new AssertionError(s"Expected JSON object at $ctx, got: $other")

  def asSeq(v: Structure.Value, ctx: String): Chunk[Structure.Value] =
    v match
      case Structure.Value.Sequence(items) => items
      case other => throw new AssertionError(s"Expected JSON array at $ctx, got: $other")

  def asStr(v: Structure.Value, ctx: String): String =
    v match
      case Structure.Value.Str(s) => s
      case other => throw new AssertionError(s"Expected JSON string at $ctx, got: $other")

  def asLong(v: Structure.Value, ctx: String): Long =
    v match
      case Structure.Value.Integer(n)                                 => n
      case Structure.Value.BigNum(bd) if bd.isWhole && bd.isValidLong => bd.toLong
      case other => throw new AssertionError(s"Expected JSON integer at $ctx, got: $other")

  def asInt(v: Structure.Value, ctx: String): Int =
    val n = asLong(v, ctx)
    if n < Int.MinValue.toLong || n > Int.MaxValue.toLong then
      throw new AssertionError(s"JSON integer out of Int32 range at $ctx: $n")
    else n.toInt

  def asDecimalLong(v: Structure.Value, ctx: String): Long =
    val s = asStr(v, ctx)
    s.toLongOption.getOrElse(
      throw new AssertionError(s"Expected decimal Int64 string at $ctx, got: '$s'")
    )

  def asBool(v: Structure.Value, ctx: String): Boolean =
    v match
      case Structure.Value.Bool(b) => b
      case other => throw new AssertionError(s"Expected JSON boolean at $ctx, got: $other")

  def asDoubleToken(v: Structure.Value, ctx: String): Double =
    v match
      case Structure.Value.Decimal(d)       => d
      case Structure.Value.Integer(n)       => n.toDouble
      case Structure.Value.BigNum(bd)       => bd.toDouble
      case Structure.Value.Str("NaN")       => Double.NaN
      case Structure.Value.Str("Infinity")  => Double.PositiveInfinity
      case Structure.Value.Str("-Infinity") => Double.NegativeInfinity
      case other => throw new AssertionError(s"Expected JSON double/token at $ctx, got: $other")

  def field(obj: Map[String, Structure.Value], key: String, ctx: String): Structure.Value =
    obj.getOrElse(key, throw new AssertionError(s"Missing required field '$key' at $ctx"))

  def obj(entries: (String, Structure.Value)*): Structure.Value =
    Structure.Value.Record(Chunk.from(entries))

  def arr(items: Structure.Value*): Structure.Value =
    Structure.Value.Sequence(Chunk.from(items))

  def str(s: String): Structure.Value = Structure.Value.Str(s)

  def intVal(n: Int): Structure.Value = Structure.Value.Integer(n.toLong)

  def longStr(n: Long): Structure.Value = Structure.Value.Str(n.toString)

  def boolVal(b: Boolean): Structure.Value = Structure.Value.Bool(b)

  def unitVariant(tag: String): Structure.Value = obj(tag -> obj())

  def wireTag(tag: String, payload: Structure.Value): Structure.Value = obj(tag -> payload)

  def doubleWire(d: Double): Structure.Value =
    if d.isNaN then str("NaN")
    else if d == Double.PositiveInfinity then str("Infinity")
    else if d == Double.NegativeInfinity then str("-Infinity")
    else Structure.Value.Decimal(d)

  /** Order-independent structural JSON equality normalizing integer, decimal, and BigNum leaves,
    * without silently deduplicating duplicate object keys or calling `BigDecimal` on non-finite
    * doubles.
    */
  def jsonEquals(a: Structure.Value, b: Structure.Value): Boolean =
    (a, b) match
      case (Structure.Value.Null, Structure.Value.Null)             => true
      case (Structure.Value.Bool(x), Structure.Value.Bool(y))       => x == y
      case (Structure.Value.Str(x), Structure.Value.Str(y))         => x == y
      case (Structure.Value.Integer(x), Structure.Value.Integer(y)) => x == y
      case (Structure.Value.Decimal(x), Structure.Value.Decimal(y)) =>
        (x.isNaN && y.isNaN) || x == y
      case (Structure.Value.Decimal(x), Structure.Value.BigNum(y)) =>
        !x.isNaN && !x.isInfinite && BigDecimal(x) == y
      case (Structure.Value.BigNum(x), Structure.Value.Decimal(y)) =>
        !y.isNaN && !y.isInfinite && x == BigDecimal(y)
      case (Structure.Value.Integer(x), Structure.Value.BigNum(y)) =>
        y.isWhole && y.isValidLong && x == y.toLong
      case (Structure.Value.BigNum(x), Structure.Value.Integer(y)) =>
        x.isWhole && x.isValidLong && x.toLong == y
      case (Structure.Value.BigNum(x), Structure.Value.BigNum(y))       => x == y
      case (Structure.Value.Sequence(xs), Structure.Value.Sequence(ys)) =>
        xs.length == ys.length && xs.zip(ys).forall((l, r) => jsonEquals(l, r))
      case (Structure.Value.Record(xs), Structure.Value.Record(ys)) =>
        val xm = xs.toMap
        val ym = ys.toMap
        xs.length == xm.size &&
        ys.length == ym.size &&
        xm.keySet == ym.keySet &&
        xm.forall { case (k, xv) => ym.get(k).exists(yv => jsonEquals(xv, yv)) }
      case _ => false
end ContractJsonHelper
