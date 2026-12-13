package moonrockz.eventing.jsonl

import kyo.Chunk
import kyo.Maybe
import kyo.Result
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

  private final case class DeferredTornLine(
      lineNumber: Int,
      byteOffset: ByteOffset,
      eofReason: String,
      midFileReason: String
  )

  /** Immutable incremental scanner that processes log files in bounded chunks without requiring the
    * entire file to fit in a single `Chunk[Byte]` (supporting files larger than `Int.MaxValue`
    * bytes).
    *
    * Feeding any chunk partitioning produces the exact same `LogScanOutcome` as `scanLogBytes` over
    * the concatenated bytes.
    */
  final class Incremental private (
      private val lineStartOffset: ByteOffset,
      private val carry: Chunk[Byte],
      private val lineNumber: Int,
      private val committed: Vector[ScannedEventRecord],
      private val lastCommittedOffset: ByteOffset,
      private val pending: Maybe[PendingBatch],
      private val deferredTorn: Maybe[DeferredTornLine]
  ):
    /** Feeds the next bounded chunk of bytes into the scanner.
      *
      * Returns `Result.Failure(outcome)` immediately on fatal `MidFileCorruption` or
      * `OffsetOverflow` so callers can abort scanning without reading remaining chunks; otherwise
      * returns `Result.Success(next)`.
      */
    def feed(chunk: Chunk[Byte]): Result[LogScanOutcome, Incremental] =
      if chunk.isEmpty then Result.succeed(this)
      else
        deferredTorn match
          case Maybe.Present(deferred) =>
            // A previous line had a repairable-at-EOF error, but additional bytes followed -> fatal!
            Result.fail(
              LogScanOutcome.MidFileCorruption(
                lineNumber = deferred.lineNumber,
                byteOffset = deferred.byteOffset,
                reason = deferred.midFileReason
              )
            )
          case Maybe.Absent =>
            val combinedLen = carry.size.toLong + chunk.size.toLong
            if combinedLen > Int.MaxValue.toLong then
              Result.fail(
                LogScanOutcome.MidFileCorruption(
                  lineNumber = lineNumber + 1,
                  byteOffset = lineStartOffset,
                  reason = s"single JSONL line exceeds Int.MaxValue bytes ($combinedLen)"
                )
              )
            else
              val buf = if carry.isEmpty then chunk else carry ++ chunk
              val totalLen = buf.size

              @tailrec
              def loop(
                  pos: Int,
                  curLineNumber: Int,
                  curCommitted: Vector[ScannedEventRecord],
                  curLastCommittedOffset: ByteOffset,
                  curPending: Maybe[PendingBatch]
              ): Result[LogScanOutcome, Incremental] =
                if pos >= totalLen then
                  lineStartOffset.advanceLong(totalLen.toLong) match
                    case Result.Failure(_) =>
                      Result.fail(
                        LogScanOutcome.OffsetOverflow(
                          curLineNumber + 1,
                          s"byte offset overflow after line $curLineNumber"
                        )
                      )
                    case panic: Result.Panic      => panic
                    case Result.Success(nextBase) =>
                      Result.succeed(
                        new Incremental(
                          lineStartOffset = nextBase,
                          carry = Chunk.empty,
                          lineNumber = curLineNumber,
                          committed = curCommitted,
                          lastCommittedOffset = curLastCommittedOffset,
                          pending = curPending,
                          deferredTorn = Maybe.empty
                        )
                      )
                else
                  val nextLine = curLineNumber + 1
                  val lfPos = findLf(buf, pos)
                  if lfPos < 0 then
                    // Incomplete line at the end of this chunk; carry it to the next chunk or EOF.
                    val rem = buf.slice(pos, totalLen)
                    lineStartOffset.advanceLong(pos.toLong) match
                      case Result.Failure(_) =>
                        Result.fail(
                          LogScanOutcome.OffsetOverflow(
                            nextLine,
                            s"byte offset overflow at unterminated line $nextLine"
                          )
                        )
                      case panic: Result.Panic      => panic
                      case Result.Success(remStart) =>
                        lineStartOffset.advanceLong(totalLen.toLong) match
                          case Result.Failure(_) =>
                            Result.fail(
                              LogScanOutcome.OffsetOverflow(
                                nextLine,
                                s"byte offset overflow at unterminated line $nextLine"
                              )
                            )
                          case panic: Result.Panic => panic
                          case Result.Success(_)   =>
                            Result.succeed(
                              new Incremental(
                                lineStartOffset = remStart,
                                carry = rem,
                                lineNumber = curLineNumber,
                                committed = curCommitted,
                                lastCommittedOffset = curLastCommittedOffset,
                                pending = curPending,
                                deferredTorn = Maybe.empty
                              )
                            )
                  else
                    val nextPos = lfPos + 1
                    val atEndOfChunk = nextPos == totalLen
                    val contentEnd =
                      if lfPos > pos && buf(lfPos - 1) == '\r'.toByte then lfPos - 1
                      else lfPos

                    lineStartOffset.advanceLong(pos.toLong) match
                      case Result.Failure(_) =>
                        Result.fail(
                          LogScanOutcome.OffsetOverflow(
                            nextLine,
                            s"byte offset overflow on line $nextLine (baseOffset=${lineStartOffset.value}, endDelta=$nextPos)"
                          )
                        )
                      case panic: Result.Panic          => panic
                      case Result.Success(lineStartAbs) =>
                        lineStartOffset.advanceLong(nextPos.toLong) match
                          case Result.Failure(_) =>
                            Result.fail(
                              LogScanOutcome.OffsetOverflow(
                                nextLine,
                                s"byte offset overflow on line $nextLine (baseOffset=${lineStartOffset.value}, endDelta=$nextPos)"
                              )
                            )
                          case panic: Result.Panic        => panic
                          case Result.Success(lineEndAbs) =>
                            def handleRepairableError(
                                eofReason: String,
                                midFileReason: String
                            ): Result[LogScanOutcome, Incremental] =
                              if atEndOfChunk then
                                Result.succeed(
                                  new Incremental(
                                    lineStartOffset = lineEndAbs,
                                    carry = Chunk.empty,
                                    lineNumber = nextLine,
                                    committed = curCommitted,
                                    lastCommittedOffset = curLastCommittedOffset,
                                    pending = curPending,
                                    deferredTorn = Maybe.Present(
                                      DeferredTornLine(
                                        nextLine,
                                        lineStartAbs,
                                        eofReason,
                                        midFileReason
                                      )
                                    )
                                  )
                                )
                              else
                                Result.fail(
                                  LogScanOutcome.MidFileCorruption(
                                    lineNumber = nextLine,
                                    byteOffset = lineStartAbs,
                                    reason = midFileReason
                                  )
                                )

                            val lineSlice = buf.slice(pos, contentEnd)
                            if lineSlice.isEmpty then
                              handleRepairableError(
                                eofReason = s"empty trailing line at EOF on line $nextLine",
                                midFileReason = s"empty line on line $nextLine"
                              )
                            else
                              JsonlCodec.decodeUtf8Strict(lineSlice) match
                                case Result.Failure(err) =>
                                  val msg = s"invalid UTF-8 on line $nextLine: $err"
                                  handleRepairableError(msg, msg)
                                case panic: Result.Panic      => panic
                                case Result.Success(lineText) =>
                                  JsonlCodec.decodeEventLine(lineText) match
                                    case Result.Failure(err) =>
                                      val reason = s"malformed JSONL record on line $nextLine: $err"
                                      if isRepairableEofFormatError(err) then
                                        handleRepairableError(reason, reason)
                                      else
                                        Result.fail(
                                          LogScanOutcome.MidFileCorruption(
                                            lineNumber = nextLine,
                                            byteOffset = lineStartAbs,
                                            reason = reason
                                          )
                                        )
                                    case panic: Result.Panic     => panic
                                    case Result.Success(decoded) =>
                                      ByteLength.parse(contentEnd - pos) match
                                        case Result.Failure(err) =>
                                          Result.fail(
                                            LogScanOutcome.MidFileCorruption(
                                              lineNumber = nextLine,
                                              byteOffset = lineStartAbs,
                                              reason =
                                                s"invalid line byte length on line $nextLine: $err"
                                            )
                                          )
                                        case panic: Result.Panic     => panic
                                        case Result.Success(byteLen) =>
                                          val rec =
                                            ScannedEventRecord(decoded.event, lineStartAbs, byteLen)
                                          curPending match
                                            case Maybe.Absent =>
                                              decoded.batch match
                                                case Maybe.Absent =>
                                                  loop(
                                                    nextPos,
                                                    nextLine,
                                                    curCommitted :+ rec,
                                                    lineEndAbs,
                                                    Maybe.empty
                                                  )
                                                case Maybe.Present(bp) =>
                                                  if bp.index != 0 then
                                                    Result.fail(
                                                      LogScanOutcome.MidFileCorruption(
                                                        lineNumber = nextLine,
                                                        byteOffset = lineStartAbs,
                                                        reason =
                                                          s"unexpected batch index ${bp.index} without starting index 0"
                                                      )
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
                                                      curCommitted,
                                                      curLastCommittedOffset,
                                                      Maybe.Present(nextPending)
                                                    )
                                            case Maybe.Present(state) =>
                                              decoded.batch match
                                                case Maybe.Absent =>
                                                  Result.fail(
                                                    LogScanOutcome.MidFileCorruption(
                                                      lineNumber = nextLine,
                                                      byteOffset = lineStartAbs,
                                                      reason =
                                                        "incomplete multi-event batch followed by another event record"
                                                    )
                                                  )
                                                case Maybe.Present(bp) =>
                                                  if bp.size != state.expectedSize ||
                                                    bp.index != state.nextIndex ||
                                                    rec.event.streamId != state.streamId
                                                  then
                                                    Result.fail(
                                                      LogScanOutcome.MidFileCorruption(
                                                        lineNumber = nextLine,
                                                        byteOffset = lineStartAbs,
                                                        reason =
                                                          s"broken multi-event batch progression (expected index ${state.nextIndex} of ${state.expectedSize})"
                                                      )
                                                    )
                                                  else
                                                    val nextRecs = state.records :+ rec
                                                    val nextIdx = state.nextIndex + 1
                                                    if nextIdx == state.expectedSize then
                                                      loop(
                                                        nextPos,
                                                        nextLine,
                                                        curCommitted ++ nextRecs,
                                                        lineEndAbs,
                                                        Maybe.empty
                                                      )
                                                    else
                                                      loop(
                                                        nextPos,
                                                        nextLine,
                                                        curCommitted,
                                                        curLastCommittedOffset,
                                                        Maybe.Present(
                                                          state.copy(
                                                            nextIndex = nextIdx,
                                                            records = nextRecs
                                                          )
                                                        )
                                                      )

              loop(0, lineNumber, committed, lastCommittedOffset, pending)

    /** Finalizes scanning at EOF and returns the classified `LogScanOutcome`. */
    def finish(): LogScanOutcome =
      deferredTorn match
        case Maybe.Present(deferred) =>
          LogScanOutcome.TornTail(
            records = Chunk.from(committed),
            validPrefixBytes = lastCommittedOffset,
            reason = deferred.eofReason
          )
        case Maybe.Absent =>
          if carry.nonEmpty then
            if carry.size.toLong > Long.MaxValue - lineStartOffset.value then
              LogScanOutcome.OffsetOverflow(
                lineNumber + 1,
                s"byte offset overflow at unterminated line ${lineNumber + 1}"
              )
            else
              LogScanOutcome.TornTail(
                records = Chunk.from(committed),
                validPrefixBytes = lastCommittedOffset,
                reason = "unterminated trailing line at EOF"
              )
          else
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
  end Incremental

  object Incremental:
    /** Creates an empty incremental scanner starting at `baseOffset`. */
    def init(baseOffset: ByteOffset = ByteOffset.zero): Incremental =
      new Incremental(
        lineStartOffset = baseOffset,
        carry = Chunk.empty,
        lineNumber = 0,
        committed = Vector.empty,
        lastCommittedOffset = baseOffset,
        pending = Maybe.empty,
        deferredTorn = Maybe.empty
      )
  end Incremental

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
    if bytes.isEmpty then LogScanOutcome.Complete(Chunk.empty, baseOffset)
    else
      Incremental.init(baseOffset).feed(bytes) match
        case Result.Failure(outcome)  => outcome
        case Result.Success(finished) => finished.finish()
        case Result.Panic(cause)      =>
          LogScanOutcome.MidFileCorruption(
            lineNumber = 1,
            byteOffset = baseOffset,
            reason =
              s"unexpected scanner failure: ${Option(cause.getMessage).getOrElse(cause.toString)}"
          )
end LogScanner
