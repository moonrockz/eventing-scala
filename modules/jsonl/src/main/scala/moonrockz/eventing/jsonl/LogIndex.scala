package moonrockz.eventing.jsonl

import kyo.Chunk
import kyo.Maybe
import kyo.Result
import moonrockz.eventing.*
import scala.annotation.tailrec

/** Pointer to one committed JSONL event line inside a log file for lazy payload reads. */
private[jsonl] final case class IndexedRecord(
    globalPosition: GlobalPosition,
    streamId: StreamId,
    streamType: Maybe[StreamType],
    streamVersion: StreamVersion,
    eventId: EventId,
    filePath: FsPath,
    byteOffset: ByteOffset,
    byteLength: ByteLength
)

/** Per-stream immutable index entry holding immutable `StreamType` and ordered record pointers. */
private[jsonl] final case class StreamIndex(
    streamType: Maybe[StreamType],
    records: Vector[IndexedRecord]
)

/** Staged scan output for one log file before committing index updates or executing disk repairs.
  */
private[jsonl] final case class StagedFileUpdate(
    path: FsPath,
    records: Chunk[ScannedEventRecord],
    watermark: FileStat,
    repairTarget: Maybe[ByteOffset]
)

/** Pure immutable byte-offset index shared by `SingleLog` and `PerStream` JSONL stores. */
private[jsonl] final case class LogIndex(
    watermarks: Map[FsPath, FileStat],
    streams: Map[StreamId, StreamIndex],
    streamPaths: Map[FsPath, StreamId],
    knownEventIds: Set[EventId],
    knownPositions: Set[GlobalPosition],
    globalRecords: Vector[IndexedRecord],
    maxGlobalPosition: Maybe[GlobalPosition]
):
  /** Inserts one indexed record after validating all canonical store and layout invariants. */
  def insertRecord(
      rec: IndexedRecord,
      layout: JsonlLayout,
      expectedStreamPath: Maybe[FsPath]
  ): Result[String, LogIndex] =
    if knownEventIds.contains(rec.eventId) then
      Result.fail(s"duplicate EventId '${rec.eventId.value}' in log index")
    else if knownPositions.contains(rec.globalPosition) then
      Result.fail(s"duplicate GlobalPosition ${rec.globalPosition.toLong} in log index")
    else
      val layoutError: Maybe[String] = layout match
        case JsonlLayout.SingleLog =>
          maxGlobalPosition match
            case Maybe.Present(maxGp) if rec.globalPosition.toLong <= maxGp.toLong =>
              Maybe.Present(
                s"non-ascending GlobalPosition ${rec.globalPosition.toLong} after ${maxGp.toLong} in SingleLog"
              )
            case _ => Maybe.empty
        case JsonlLayout.PerStream =>
          expectedStreamPath match
            case Maybe.Present(canonical) if rec.filePath != canonical =>
              Maybe.Present(
                s"PerStream record for stream '${rec.streamId.value}' found in '${rec.filePath.value}' instead of canonical '${canonical.value}'"
              )
            case _ =>
              streamPaths.get(rec.filePath) match
                case Some(owner) if owner != rec.streamId =>
                  Maybe.Present(
                    s"SafeFileStem path collision at '${rec.filePath.value}': owned by '${owner.value}', found '${rec.streamId.value}'"
                  )
                case _ => Maybe.empty

      layoutError match
        case Maybe.Present(err) => Result.fail(err)
        case Maybe.Absent       =>
          val existingOpt = streams.get(rec.streamId)
          val expectedVersion = existingOpt.map(_.records.size.toLong + 1L).getOrElse(1L)
          if rec.streamVersion.toLong != expectedVersion then
            Result.fail(
              s"non-contiguous StreamVersion for stream '${rec.streamId.value}': expected $expectedVersion, found ${rec.streamVersion.toLong}"
            )
          else
            val typeMismatch = existingOpt.exists(_.streamType != rec.streamType)
            if typeMismatch then
              Result.fail(
                s"conflicting StreamType for stream '${rec.streamId.value}' in log history"
              )
            else
              val nextStream = existingOpt match
                case Some(si) => si.copy(records = si.records :+ rec)
                case None     => StreamIndex(rec.streamType, Vector(rec))
              val nextMaxGp = maxGlobalPosition match
                case Maybe.Present(cur) if cur.toLong >= rec.globalPosition.toLong =>
                  Maybe.Present(cur)
                case _ => Maybe.Present(rec.globalPosition)
              val nextStreamPaths = layout match
                case JsonlLayout.PerStream => streamPaths.updated(rec.filePath, rec.streamId)
                case JsonlLayout.SingleLog => streamPaths
              Result.succeed(
                copy(
                  streams = streams.updated(rec.streamId, nextStream),
                  streamPaths = nextStreamPaths,
                  knownEventIds = knownEventIds + rec.eventId,
                  knownPositions = knownPositions + rec.globalPosition,
                  globalRecords = globalRecords :+ rec,
                  maxGlobalPosition = nextMaxGp
                )
              )

  /** Updates the watermark for `path` purely. */
  def withWatermark(path: FsPath, stat: FileStat): LogIndex =
    copy(watermarks = watermarks.updated(path, stat))

  /** Applies and validates ALL staged file updates purely BEFORE any disk repair runs. */
  def applyStagedUpdates(
      updates: Chunk[StagedFileUpdate],
      fullRebuild: Boolean,
      layout: JsonlLayout,
      streamsDir: FsPath
  ): Result[(FsPath, String), LogIndex] =
    val base = if fullRebuild then LogIndex.empty else this

    @tailrec
    def applyFiles(
        fileIdx: Int,
        acc: LogIndex,
        insertedAny: Boolean
    ): Result[(FsPath, String), (LogIndex, Boolean)] =
      if fileIdx >= updates.size then Result.succeed((acc, insertedAny))
      else
        val update = updates(fileIdx)
        val recs = update.records

        @tailrec
        def applyRecs(
            recIdx: Int,
            innerAcc: LogIndex,
            innerInserted: Boolean
        ): Result[(FsPath, String), (LogIndex, Boolean)] =
          if recIdx >= recs.size then
            Result.succeed((innerAcc.withWatermark(update.path, update.watermark), innerInserted))
          else
            val scanned = recs(recIdx)
            val evt = scanned.event
            val expectedPathRes: Result[String, Maybe[FsPath]] = layout match
              case JsonlLayout.SingleLog => Result.succeed(Maybe.empty)
              case JsonlLayout.PerStream =>
                for
                  stem <- SafeFileStem
                    .forStream(evt.streamId)
                    .mapFailure(_.toString)
                  canonical <- streamsDir
                    .join(s"${stem.value}.jsonl")
                    .mapFailure(_.toString)
                yield Maybe.Present(canonical)

            expectedPathRes match
              case Result.Failure(err)          => Result.fail((update.path, err))
              case panic: Result.Panic          => panic
              case Result.Success(expectedPath) =>
                val indexed = IndexedRecord(
                  globalPosition = evt.globalPosition,
                  streamId = evt.streamId,
                  streamType = evt.streamType,
                  streamVersion = evt.streamVersion,
                  eventId = evt.eventId,
                  filePath = update.path,
                  byteOffset = scanned.byteOffset,
                  byteLength = scanned.byteLength
                )
                innerAcc.insertRecord(indexed, layout, expectedPath) match
                  case Result.Failure(err)  => Result.fail((update.path, err))
                  case panic: Result.Panic  => panic
                  case Result.Success(next) => applyRecs(recIdx + 1, next, innerInserted = true)

        applyRecs(0, acc, insertedAny) match
          case Result.Failure(err)           => Result.fail(err)
          case panic: Result.Panic           => panic
          case Result.Success((next, added)) => applyFiles(fileIdx + 1, next, added)

    applyFiles(0, base, insertedAny = false).map { case (built, insertedAny) =>
      if layout == JsonlLayout.PerStream && insertedAny then
        built.copy(globalRecords = built.globalRecords.sortBy(_.globalPosition.toLong))
      else built
    }

  /** Returns `(actualVersion, lastStreamGlobalPosition, streamType)` for `streamId`. */
  def streamHead(
      streamId: StreamId
  ): (Maybe[StreamVersion], Maybe[GlobalPosition], Maybe[StreamType]) =
    streams.get(streamId) match
      case None     => (Maybe.empty, Maybe.empty, Maybe.empty)
      case Some(si) =>
        if si.records.isEmpty then (Maybe.empty, Maybe.empty, si.streamType)
        else
          val tip = si.records(si.records.size - 1)
          (
            Maybe.Present(tip.streamVersion),
            Maybe.Present(tip.globalPosition),
            si.streamType
          )

  /** Matches an idempotent positional retry for `NoStream` or `Exact(v)` with 64-bit-safe bounds.
    */
  def matchIdempotentRetryIndices(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent]
  ): Maybe[Vector[IndexedRecord]] =
    if events.isEmpty then Maybe.empty
    else
      val startOpt: Maybe[Long] = expectedVersion match
        case ExpectedVersion.NoStream                           => Maybe.Present(0L)
        case ExpectedVersion.Exact(v)                           => Maybe.Present(v.toLong)
        case ExpectedVersion.Any | ExpectedVersion.StreamExists => Maybe.empty

      startOpt match
        case Maybe.Absent         => Maybe.empty
        case Maybe.Present(start) =>
          streams.get(streamId) match
            case None     => Maybe.empty
            case Some(si) =>
              val totalLen = si.records.size.toLong
              val count = events.size.toLong
              if start < 0L || start > totalLen || count > totalLen - start then Maybe.empty
              else
                val startInt = start.toInt
                val countInt = events.size
                @tailrec
                def matchesAll(offset: Int): Boolean =
                  if offset >= countInt then true
                  else if si.records(startInt + offset).eventId == events(offset).eventId then
                    matchesAll(offset + 1)
                  else false
                if matchesAll(0) then Maybe.Present(si.records.slice(startInt, startInt + countInt))
                else Maybe.empty

  /** Selects indexed record pointers matching `ReadStreamOptions` with 64-bit-safe bounds. */
  def selectStreamSlice(
      streamId: StreamId,
      options: ReadStreamOptions
  ): Vector[IndexedRecord] =
    streams.get(streamId) match
      case None     => Vector.empty
      case Some(si) =>
        val recs = si.records
        val len = recs.size
        if len == 0 then Vector.empty
        else
          val limit = options.batchSize match
            case Maybe.Present(bs) => bs.toInt
            case Maybe.Absent      => len
          options.direction match
            case ReadDirection.Forward =>
              val startLong = options.fromVersion match
                case Maybe.Present(v) => v.toLong - 1L
                case Maybe.Absent     => 0L
              if startLong >= len.toLong then Vector.empty
              else
                val startIdx = if startLong < 0L then 0 else startLong.toInt
                val takeCount = math.min(limit, len - startIdx)
                recs.slice(startIdx, startIdx + takeCount)
            case ReadDirection.Backward =>
              val endLong = options.fromVersion match
                case Maybe.Present(v) => math.min(v.toLong - 1L, (len - 1).toLong)
                case Maybe.Absent     => (len - 1).toLong
              if endLong < 0L then Vector.empty
              else
                val endIdx = endLong.toInt
                val takeCount = math.min(limit, endIdx + 1)
                val startIdx = endIdx - takeCount + 1
                recs.slice(startIdx, endIdx + 1).reverse

  /** Selects indexed record pointers matching `ReadAllOptions`, applying `StreamType` filter BEFORE
    * `BatchSize`.
    */
  def selectGlobalSlice(options: ReadAllOptions): Vector[IndexedRecord] =
    val afterPos = options.afterPosition match
      case Maybe.Present(gp) => gp.toLong
      case Maybe.Absent      => 0L
    val maxOpt = options.batchSize
    val filtered = globalRecords.filter { rec =>
      val posOk = rec.globalPosition.toLong > afterPos
      val typeOk = options.streamType match
        case Maybe.Absent     => true
        case Maybe.Present(t) => rec.streamType == Maybe.Present(t)
      posOk && typeOk
    }
    maxOpt match
      case Maybe.Present(bs) => filtered.take(bs.toInt)
      case Maybe.Absent      => filtered
end LogIndex

private[jsonl] object LogIndex:
  val empty: LogIndex = LogIndex(
    watermarks = Map.empty,
    streams = Map.empty,
    streamPaths = Map.empty,
    knownEventIds = Set.empty,
    knownPositions = Set.empty,
    globalRecords = Vector.empty,
    maxGlobalPosition = Maybe.empty
  )
end LogIndex
