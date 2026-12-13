package moonrockz.eventing.indexeddb.core

import kyo.Chunk
import kyo.Result
import moonrockz.eventing.GlobalPosition
import moonrockz.eventing.StreamVersion
import scala.annotation.tailrec

/** Typed codec errors returned when encoding or decoding IndexedDB keys, ranges, and records. */
enum IndexedDbCodecError:
  case InvalidKeyLength(expected: Int, actual: Int)
  case NegativeKey(value: Long)
  case NegativeKeyBytes
  case InvalidKeyRange(reason: String)
  case InvalidCommitRange(first: GlobalPosition, last: GlobalPosition)
  case InvalidRecord(reason: String)

/** Lossless 8-byte unsigned big-endian `Long` IndexedDB key encoder, decoder, and comparator.
  *
  * Non-negative 64-bit integers (`0L..=Long.MaxValue`) map bijectively to 8-byte keys with top byte
  * `0x00..=0x7F`, preserving exact total ordering under W3C IndexedDB unsigned byte-order
  * comparisons beyond JavaScript's `Number.MAX_SAFE_INTEGER` (`2^53 - 1`).
  */
object IdbKeys:
  /** Minimum 8-byte non-negative `Long` key (`0L`). */
  val minInt64Key: Chunk[Byte] =
    Chunk(0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte, 0.toByte)

  /** Maximum 8-byte non-negative `Long` key (`Long.MaxValue`). */
  val maxInt64Key: Chunk[Byte] =
    Chunk(
      0x7f.toByte,
      0xff.toByte,
      0xff.toByte,
      0xff.toByte,
      0xff.toByte,
      0xff.toByte,
      0xff.toByte,
      0xff.toByte
    )

  /** Encodes a non-negative `Long` into an 8-byte unsigned big-endian `Chunk[Byte]`. */
  def encodeInt64Key(value: Long): Result[IndexedDbCodecError, Chunk[Byte]] =
    if value < 0L then Result.fail(IndexedDbCodecError.NegativeKey(value))
    else
      Result.succeed(
        Chunk(
          ((value >>> 56) & 0xffL).toByte,
          ((value >>> 48) & 0xffL).toByte,
          ((value >>> 40) & 0xffL).toByte,
          ((value >>> 32) & 0xffL).toByte,
          ((value >>> 24) & 0xffL).toByte,
          ((value >>> 16) & 0xffL).toByte,
          ((value >>> 8) & 0xffL).toByte,
          (value & 0xffL).toByte
        )
      )

  /** Decodes an 8-byte unsigned big-endian `Chunk[Byte]` back into a non-negative `Long`. */
  def decodeInt64Key(bytes: Chunk[Byte]): Result[IndexedDbCodecError, Long] =
    if bytes.length != 8 then Result.fail(IndexedDbCodecError.InvalidKeyLength(8, bytes.length))
    else if (bytes(0) & 0xff) >= 0x80 then Result.fail(IndexedDbCodecError.NegativeKeyBytes)
    else
      @tailrec
      def loop(idx: Int, acc: Long): Long =
        if idx >= 8 then acc
        else loop(idx + 1, (acc << 8) | (bytes(idx) & 0xffL))
      Result.succeed(loop(0, 0L))

  /** Unsigned byte-lexicographical comparison matching W3C IndexedDB binary key ordering. */
  def compareKeyBytes(a: Chunk[Byte], b: Chunk[Byte]): Int =
    val minLen = math.min(a.length, b.length)
    @tailrec
    def loop(idx: Int): Int =
      if idx >= minLen then
        if a.length < b.length then -1
        else if a.length > b.length then 1
        else 0
      else
        val ba = a(idx) & 0xff
        val bb = b(idx) & 0xff
        if ba < bb then -1
        else if ba > bb then 1
        else loop(idx + 1)
    loop(0)

  /** Encodes a `GlobalPosition` into its canonical 8-byte big-endian IndexedDB key. */
  def globalPositionKey(position: GlobalPosition): Chunk[Byte] =
    encodeInt64Key(position.toLong).getOrElse(minInt64Key)

  /** Encodes a `StreamVersion` into its canonical 8-byte big-endian IndexedDB key. */
  def streamVersionKey(version: StreamVersion): Chunk[Byte] =
    encodeInt64Key(version.toLong).getOrElse(minInt64Key)
end IdbKeys
