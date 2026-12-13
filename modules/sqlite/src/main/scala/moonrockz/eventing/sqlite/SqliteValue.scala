package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Span
import kyo.Sql
import kyo.SqlSchema
import moonrockz.eventing.EventStoreError
import scala.annotation.tailrec

/** Immutable SQL bind value supported by `SqliteDatabase` and `SqliteTransaction` helpers.
  *
  * Mirrors SQLite's five storage classes (`NULL`, `INTEGER`, `REAL`, `TEXT`, `BLOB`) without
  * exposing `null` or mutable `Array[Byte]` references.
  */
enum SqliteValue:
  /** SQL `NULL`. */
  case Null

  /** 64-bit signed SQLite `INTEGER`. */
  case Integer(value: Long)

  /** 64-bit IEEE-754 SQLite `REAL` (`Double.NaN` is rejected on bind as `StorageError`). */
  case Real(value: Double)

  /** UTF-8 SQLite `TEXT`. */
  case Text(value: String)

  /** Immutable SQLite `BLOB`. */
  case Blob(value: Chunk[Byte])
end SqliteValue

object SqliteValue:
  private val nullableTextSchema: SqlSchema.Column[Option[String]] =
    SqlSchema.option[String](using SqlSchema.string)

  /** Constructs a `SqliteValue.Integer` from an `Int`. */
  def fromInt(value: Int): SqliteValue = SqliteValue.Integer(value.toLong)

  /** Constructs a `SqliteValue.Integer` (`1` or `0`) from a `Boolean`. */
  def fromBool(value: Boolean): SqliteValue = SqliteValue.Integer(if value then 1L else 0L)

  /** Constructs a `SqliteValue.Text` or `SqliteValue.Null` from an `Option[String]`. */
  def fromOptionText(value: Option[String]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Text.apply)

  /** Constructs a `SqliteValue.Text` or `SqliteValue.Null` from a `Maybe[String]`. */
  def fromMaybeText(value: Maybe[String]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Text.apply)

  /** Constructs a `SqliteValue.Integer` or `SqliteValue.Null` from an `Option[Long]`. */
  def fromOptionLong(value: Option[Long]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Integer.apply)

  /** Constructs a `SqliteValue.Integer` or `SqliteValue.Null` from a `Maybe[Long]`. */
  def fromMaybeLong(value: Maybe[Long]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Integer.apply)

  /** Constructs a `SqliteValue.Blob` or `SqliteValue.Null` from an `Option[Chunk[Byte]]`. */
  def fromOptionBlob(value: Option[Chunk[Byte]]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Blob.apply)

  /** Constructs a `SqliteValue.Blob` or `SqliteValue.Null` from a `Maybe[Chunk[Byte]]`. */
  def fromMaybeBlob(value: Maybe[Chunk[Byte]]): SqliteValue =
    value.fold(SqliteValue.Null)(SqliteValue.Blob.apply)

  private[sqlite] def toBoundValues(
      params: Chunk[SqliteValue]
  ): Result[EventStoreError, Chunk[Sql.BoundValue[?]]] =
    @tailrec
    def loop(
        idx: Int,
        acc: List[Sql.BoundValue[?]]
    ): Result[EventStoreError, Chunk[Sql.BoundValue[?]]] =
      if idx >= params.length then Result.succeed(Chunk.from(acc.reverse))
      else
        params(idx) match
          case SqliteValue.Null =>
            loop(idx + 1, Sql.BoundValue(None, nullableTextSchema, "TEXT") :: acc)
          case SqliteValue.Integer(v) =>
            loop(idx + 1, Sql.BoundValue(v, SqlSchema.long, "INTEGER") :: acc)
          case SqliteValue.Real(v) =>
            if v.isNaN then
              Result.fail(
                EventStoreError.StorageError("SQLite REAL parameter cannot be NaN")
              )
            else loop(idx + 1, Sql.BoundValue(v, SqlSchema.double, "REAL") :: acc)
          case SqliteValue.Text(v) =>
            loop(idx + 1, Sql.BoundValue(v, SqlSchema.string, "TEXT") :: acc)
          case SqliteValue.Blob(v) =>
            loop(idx + 1, Sql.BoundValue(Span.from(v.toArray), SqlSchema.spanByte, "BLOB") :: acc)
    loop(0, Nil)
end SqliteValue
