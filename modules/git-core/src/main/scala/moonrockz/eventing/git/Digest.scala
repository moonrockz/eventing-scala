package moonrockz.eventing.git

import java.nio.charset.StandardCharsets.UTF_8
import kyo.{Chunk, Result}

/** A canonical SHA-256 digest. Trust in the writer is a separate host decision. */
opaque type Digest = String
object Digest:
  /** Read exactly 64 lower-case hexadecimal digits. */
  def parse(hex: String): Result[ArchiveError, Digest] =
    if hex.length == 64 && hex.forall("0123456789abcdef".contains(_)) then Result.succeed(hex)
    else Result.fail(ArchiveError.InvalidDigest)

  extension (d: Digest)
    /** Lower-case hexadecimal representation. */
    def hex: String = d

  private[git] def of(data: Array[Byte]): Digest = Sha256.hash(data)
  private[git] def text(value: String): Digest = of(value.getBytes(UTF_8))

/** Format 1 has big-endian lengths. Build one contiguous preimage without boxing each payload byte.
  */
private[git] object Framing:
  def wellFormed(text: String): Boolean =
    new String(text.getBytes(UTF_8), UTF_8) == text

  def int(n: Int): Array[Byte] =
    Array((n >>> 24).toByte, (n >>> 16).toByte, (n >>> 8).toByte, n.toByte)
  def long(n: Long): Array[Byte] = int((n >>> 32).toInt) ++ int(n.toInt)
  def frame(s: String): Array[Byte] = frameBytes(s.getBytes(UTF_8))
  def frame(b: Chunk[Byte]): Array[Byte] = frameBytes(b.toArray)
  private def frameBytes(bytes: Array[Byte]): Array[Byte] = int(bytes.length) ++ bytes
  def hash(parts: Iterator[Array[Byte]]): Digest =
    val out = new java.io.ByteArrayOutputStream()
    parts.foreach(bytes => out.write(bytes, 0, bytes.length))
    Digest.of(out.toByteArray)

/** FIPS 180-4 compression, shared with JS and Native where JCA is unavailable. Reuse one private
  * 64-word schedule for all blocks of a multi-megabyte batch.
  */
private object Sha256:
  private val k = Array(
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
  )
  private def r(x: Int, n: Int): Int = (x >>> n) | (x << (32 - n))
  def hash(input: Array[Byte]): String =
    val h = Array(0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c,
      0x1f83d9ab, 0x5be0cd19)
    val w = new Array[Int](64)
    val length = input.length
    val padded = (length.toLong + 72L) / 64L * 64L
    def octet(i: Long): Int =
      if i < length then input(i.toInt) & 255
      else if i == length then 128
      else if i < padded - 8 then 0
      else ((length.toLong * 8L >>> ((padded - 1 - i).toInt * 8)) & 255L).toInt
    var offset = 0L
    while offset < padded do
      var a = h(0)
      var b = h(1)
      var c = h(2)
      var d = h(3)
      var e = h(4)
      var f = h(5)
      var g = h(6)
      var z = h(7)
      var i = 0
      while i < 64 do
        if i < 16 then
          val j = offset + i * 4
          w(i) = (octet(j) << 24) | (octet(j + 1) << 16) | (octet(j + 2) << 8) | octet(j + 3)
        else
          val x = w(i - 15)
          val y = w(i - 2)
          w(i) = w(i - 16) + (r(x, 7) ^ r(x, 18) ^ (x >>> 3)) + w(i - 7) + (r(y, 17) ^ r(
            y,
            19
          ) ^ (y >>> 10))
        val t = z + (r(e, 6) ^ r(e, 11) ^ r(e, 25)) + ((e & f) ^ (~e & g)) + k(i) + w(i)
        val u = (r(a, 2) ^ r(a, 13) ^ r(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))
        z = g
        g = f
        f = e
        e = d + t
        d = c
        c = b
        b = a
        a = t + u
        i += 1
      h(0) += a
      h(1) += b
      h(2) += c
      h(3) += d
      h(4) += e
      h(5) += f
      h(6) += g
      h(7) += z
      offset += 64
    h.iterator.map(n => ("00000000" + Integer.toHexString(n)).takeRight(8)).mkString
