package moonrockz.eventing.jsonl

import kyo.Chunk
import kyo.Maybe
import moonrockz.eventing.Payload
import moonrockz.eventing.StoredEvent
import moonrockz.eventing.StreamId
import scala.annotation.tailrec

/** A committed JSONL event line paired with its exact file byte offset and byte length (excluding
  * the terminating line ending) for lazy range reads.
  */
final case class ScannedEventRecord private[jsonl] (
    event: StoredEvent[Payload],
    byteOffset: ByteOffset,
    byteLength: ByteLength
)

/** Classification outcome produced by scanning raw JSONL log bytes. */
enum LogScanOutcome:
  /** All bytes formed complete valid committed batches with no trailing corruption. */
  case Complete(records: Chunk[ScannedEventRecord], nextOffset: ByteOffset)

  /** A valid committed prefix was followed at EOF by an unterminated line, trailing empty line,
    * invalid UTF-8 at EOF, malformed JSON syntax at EOF, or an incomplete multi-event batch.
    */
  case TornTail(
      records: Chunk[ScannedEventRecord],
      validPrefixBytes: ByteOffset,
      reason: String
  )

  /** A corrupt line, broken batch framing, or complete LF-terminated unsupported-version /
    * semantic-error line occurred. Never authorizes truncation or repair.
    */
  case MidFileCorruption(lineNumber: Int, byteOffset: ByteOffset, reason: String)

  /** Absolute byte offset calculation exceeded `Long.MaxValue`. Never authorizes repair. */
  case OffsetOverflow(lineNumber: Int, reason: String)

/** Pure raw-byte JSONL log scanner distinguishing committed batches, recoverable EOF torn tails,
  * fatal corruption, and 64-bit byte-offset overflow.
  */
object LogScanner:
  private final case class PendingBatch(
      streamId: StreamId,
      expectedSize: Int,
      nextIndex: Int,
      records: Vector[ScannedEventRecord]
  )

  private def findLf(bytes: Chunk[Byte], from: Int): Int =
    val len = bytes.size
    @tailrec
    def loop(i: Int): Int =
      if i >= len then -1
      else if bytes(i) == '\n'.toByte then i
      else loop(i + 1)
    loop(from)

  private def isRepairableEofFormatError(err: JsonlFormatError): Boolean =
    err match
      case JsonlFormatError.InvalidUtf8(_)                 => true
      case JsonlFormatError.InvalidJson(_)                 => true
      case JsonlFormatError.ExpectedObject(_)              => false
      case JsonlFormatError.MissingField(_)                => false
      case JsonlFormatError.InvalidField(_, _)             => false
      case JsonlFormatError.UnsupportedRecordVersion(_, _) => false
      case JsonlFormatError.InvalidPayloadUnion(_)         => false
      case JsonlFormatError.InvalidBatchFraming(_)         => false

  /** Scans raw JSONL bytes starting at `baseOffset` and classifies committed records, recoverable
    * EOF `TornTail`, fatal `MidFileCorruption`, or fatal `OffsetOverflow`.
    *
    * Complete `\n`-terminated records with unsupported record version (`v != 1`), duplicate keys,
    * invalid domain fields, or broken batch progression are always classified as
    * `MidFileCorruption` even at EOF so `RepairTornTail` never deletes future-version data.
    */
  def scanLogBytes(
      bytes: Chunk[Byte],
      baseOffset: ByteOffset = ByteOffset.zero
  ): LogScanOutcome =
    val totalLen = bytes.size
    if totalLen == 0 then LogScanOutcome.Complete(Chunk.empty, baseOffset)
    else
      @tailrec
      def loop(
          pos: Int,
          lineNumber: Int,
          committed: Vector[ScannedEventRecord],
          lastCommittedOffset: ByteOffset,
          pending: Maybe[PendingBatch]
      ): LogScanOutcome =
        if pos >= totalLen then
          pending match
            case Maybe.Present(state) =>
              LogScanOutcome.TornTail(
                records = Chunk.from(committed),
                validPrefixBytes = lastCommittedOffset,
                reason =
                  s"incomplete multi-event batch at EOF (saw ${state.nextIndex} of ${state.expectedSize})"
              )
            case Maybe.Absent =>
              LogScanOutcome.Complete(Chunk.from(committed), lastCommittedOffset)
        else
          val nextLine = lineNumber + 1
          val lfPos = findLf(bytes, pos)
          if lfPos < 0 then
            // Unterminated trailing bytes at EOF; still verify EOF offset fits in 64-bit signed Long.
            baseOffset.advanceLong(totalLen.toLong) match
              case Left(_) =>
                LogScanOutcome.OffsetOverflow(
                  nextLine,
                  s"byte offset overflow at unterminated line $nextLine"
                )
              case Right(_) =>
                LogScanOutcome.TornTail(
                  records = Chunk.from(committed),
                  validPrefixBytes = lastCommittedOffset,
                  reason = "unterminated trailing line at EOF"
                )
          else
            val nextPos = lfPos + 1
            val isLastSegment = nextPos == totalLen
            val contentEnd =
              if lfPos > pos && bytes(lfPos - 1) == '\r'.toByte then lfPos - 1
              else lfPos

            val lineStartRes = baseOffset.advanceLong(pos.toLong)
            val lineEndRes = baseOffset.advanceLong(nextPos.toLong)
            (lineStartRes, lineEndRes) match
              case (Left(_), _) | (_, Left(_)) =>
                LogScanOutcome.OffsetOverflow(
                  nextLine,
                  s"byte offset overflow on line $nextLine (baseOffset=${baseOffset.value}, endDelta=$nextPos)"
                )
              case (Right(lineStartAbs), Right(lineEndAbs)) =>
                val lineSlice = bytes.slice(pos, contentEnd)
                if lineSlice.isEmpty then
                  if isLastSegment then
                    LogScanOutcome.TornTail(
                      records = Chunk.from(committed),
                      validPrefixBytes = lastCommittedOffset,
                      reason = s"empty trailing line at EOF on line $nextLine"
                    )
                  else
                    LogScanOutcome.MidFileCorruption(
                      lineNumber = nextLine,
                      byteOffset = lineStartAbs,
                      reason = s"empty line on line $nextLine"
                    )
                else
                  JsonlCodec.decodeUtf8Strict(lineSlice) match
                    case Left(err) =>
                      val reason = s"invalid UTF-8 on line $nextLine: $err"
                      if isLastSegment then
                        LogScanOutcome.TornTail(
                          records = Chunk.from(committed),
                          validPrefixBytes = lastCommittedOffset,
                          reason = reason
                        )
                      else
                        LogScanOutcome.MidFileCorruption(
                          lineNumber = nextLine,
                          byteOffset = lineStartAbs,
                          reason = reason
                        )
                    case Right(lineText) =>
                      JsonlCodec.decodeEventLine(lineText) match
                        case Left(err) =>
                          val reason = s"malformed JSONL record on line $nextLine: $err"
                          if isLastSegment && isRepairableEofFormatError(err) then
                            LogScanOutcome.TornTail(
                              records = Chunk.from(committed),
                              validPrefixBytes = lastCommittedOffset,
                              reason = reason
                            )
                          else
                            LogScanOutcome.MidFileCorruption(
                              lineNumber = nextLine,
                              byteOffset = lineStartAbs,
                              reason = reason
                            )
                        case Right(decoded) =>
                          ByteLength.parse(contentEnd - pos) match
                            case Left(err) =>
                              LogScanOutcome.MidFileCorruption(
                                lineNumber = nextLine,
                                byteOffset = lineStartAbs,
                                reason = s"invalid line byte length on line $nextLine: $err"
                              )
                            case Right(byteLen) =>
                              val rec = ScannedEventRecord(decoded.event, lineStartAbs, byteLen)
                              pending match
                                case Maybe.Absent =>
                                  decoded.batch match
                                    case Maybe.Absent =>
                                      loop(
                                        nextPos,
                                        nextLine,
                                        committed :+ rec,
                                        lineEndAbs,
                                        Maybe.empty
                                      )
                                    case Maybe.Present(bp) =>
                                      if bp.index != 0 then
                                        LogScanOutcome.MidFileCorruption(
                                          lineNumber = nextLine,
                                          byteOffset = lineStartAbs,
                                          reason =
                                            s"unexpected batch index ${bp.index} without starting index 0"
                                        )
                                      else
                                        val nextPending = PendingBatch(
                                          streamId = rec.event.streamId,
                                          expectedSize = bp.size,
                                          nextIndex = 1,
                                          records = Vector(rec)
                                        )
                                        loop(
                                          nextPos,
                                          nextLine,
                                          committed,
                                          lastCommittedOffset,
                                          Maybe.Present(nextPending)
                                        )
                                case Maybe.Present(state) =>
                                  decoded.batch match
                                    case Maybe.Absent =>
                                      LogScanOutcome.MidFileCorruption(
                                        lineNumber = nextLine,
                                        byteOffset = lineStartAbs,
                                        reason =
                                          "incomplete multi-event batch followed by another event record"
                                      )
                                    case Maybe.Present(bp) =>
                                      if bp.size != state.expectedSize ||
                                        bp.index != state.nextIndex ||
                                        rec.event.streamId != state.streamId
                                      then
                                        LogScanOutcome.MidFileCorruption(
                                          lineNumber = nextLine,
                                          byteOffset = lineStartAbs,
                                          reason =
                                            s"broken multi-event batch progression (expected index ${state.nextIndex} of ${state.expectedSize})"
                                        )
                                      else
                                        val nextRecs = state.records :+ rec
                                        val nextIdx = state.nextIndex + 1
                                        if nextIdx == state.expectedSize then
                                          loop(
                                            nextPos,
                                            nextLine,
                                            committed ++ nextRecs,
                                            lineEndAbs,
                                            Maybe.empty
                                          )
                                        else
                                          loop(
                                            nextPos,
                                            nextLine,
                                            committed,
                                            lastCommittedOffset,
                                            Maybe.Present(
                                              state.copy(nextIndex = nextIdx, records = nextRecs)
                                            )
                                          )

      loop(0, 0, Vector.empty, baseOffset, Maybe.empty)
end LogScanner
