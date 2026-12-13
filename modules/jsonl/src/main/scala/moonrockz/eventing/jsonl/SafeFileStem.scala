package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.Result
import moonrockz.eventing.ProjectionName
import moonrockz.eventing.StreamId
import scala.annotation.tailrec

/** Cross-platform collision-resistant ASCII filename stem in `<slug>--<16-hex-fnv1a64>` form.
  *
  * Contains only `[a-z0-9_-]`, has length at most 66 ASCII characters, never matches bare Windows
  * reserved device names, rejects lone UTF-16 surrogates, and produces distinct hashes for
  * case-only identifier differences.
  */
opaque type SafeFileStem = String

object SafeFileStem:
  private val maxSlugLength: Int = 48
  private val fnv1a64OffsetBasis: Long = 0xcbf29ce484222325L
  private val fnv1a64Prime: Long = 0x100000001b3L

  private[jsonl] def hasLoneSurrogate(text: String): Boolean =
    val len = text.length
    @tailrec
    def loop(index: Int): Boolean =
      if index >= len then false
      else
        val ch = text.charAt(index)
        if Character.isHighSurrogate(ch) then
          if index + 1 < len && Character.isLowSurrogate(text.charAt(index + 1)) then
            loop(index + 2)
          else true
        else if Character.isLowSurrogate(ch) then true
        else loop(index + 1)
    loop(0)

  private def fnv1a64Utf8(text: String): Long =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    @tailrec
    def loop(index: Int, hash: Long): Long =
      if index >= bytes.length then hash
      else
        val next = (hash ^ (bytes(index).toLong & 0xffL)) * fnv1a64Prime
        loop(index + 1, next)
    loop(0, fnv1a64OffsetBasis)

  private def hexNibble(nibble: Int): Char =
    val v = nibble & 0xf
    if v < 10 then ('0' + v).toChar
    else ('a' + (v - 10)).toChar

  private def formatHex64(value: Long): String =
    (0 until 16)
      .map(index => hexNibble(((value >>> ((15 - index) * 4)) & 0xfL).toInt))
      .mkString

  private def buildReadableSlug(text: String): String =
    val len = text.length
    @tailrec
    def collect(index: Int, count: Int, lastWasDash: Boolean, acc: List[Char]): List[Char] =
      if index >= len || count >= maxSlugLength then acc
      else
        val cp = Character.codePointAt(text, index)
        val nextIdx = index + Character.charCount(cp)
        if (cp >= 'a' && cp <= 'z') || (cp >= '0' && cp <= '9') || cp == '_' then
          collect(nextIdx, count + 1, lastWasDash = false, cp.toChar :: acc)
        else if cp >= 'A' && cp <= 'Z' then
          collect(nextIdx, count + 1, lastWasDash = false, (cp + 32).toChar :: acc)
        else if count > 0 && !lastWasDash then
          collect(nextIdx, count + 1, lastWasDash = true, '-' :: acc)
        else collect(nextIdx, count, lastWasDash, acc)

    val trimmed = collect(0, 0, lastWasDash = false, Nil).dropWhile(_ == '-')
    if trimmed.isEmpty then "id"
    else trimmed.reverse.mkString

  private def derive(raw: String, field: String): Result[JsonlFormatError, SafeFileStem] =
    if hasLoneSurrogate(raw) then
      Result.fail(
        JsonlFormatError.InvalidField(
          field,
          "identifier contains an unpaired UTF-16 surrogate"
        )
      )
    else
      val slug = buildReadableSlug(raw)
      val digest = formatHex64(fnv1a64Utf8(raw))
      Result.succeed(s"$slug--$digest")

  /** Derives a deterministic `SafeFileStem` for a scalar-valid `StreamId`. */
  def forStream(streamId: StreamId): Result[JsonlFormatError, SafeFileStem] =
    derive(streamId.value, "stream_id")

  /** Derives a deterministic `SafeFileStem` for a scalar-valid `ProjectionName`. */
  def forProjection(projection: ProjectionName): Result[JsonlFormatError, SafeFileStem] =
    derive(projection.value, "projection_name")

  extension (stem: SafeFileStem)
    /** Returns the cross-platform safe ASCII stem string (without file extension). */
    def value: String = stem
end SafeFileStem
