package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Chunk
import kyo.Kyo
import kyo.Maybe
import kyo.Result
import kyo.Sync
import moonrockz.eventing.*
import scala.annotation.tailrec

/** Append-only JSONL store coordinating `EventStore`, `CheckpointStore`, and `SnapshotStore` over
  * any `JsonlFileSystem` implementation (`InMemoryFileSystem`, `OsFileSystem`, or custom hosts).
  */
final class JsonlStore[FS <: JsonlFileSystem] private[jsonl] (
    private[jsonl] val fs: FS,
    val config: JsonlConfig,
    private[jsonl] val paths: JsonlStore.StorePaths,
    private[jsonl] val indexRef: AtomicRef[LogIndex],
    private[jsonl] val closedRef: AtomicBoolean
):
  import JsonlStore.*

  /** Reports whether this store handle has been closed. */
  def isClosed: Boolean < Sync = closedRef.get

  /** Drains any active in-process operation holding the Tier 1 gate and marks the store closed
    * idempotently.
    *
    * Runs inside `Async.uninterruptible` and sets the closed flag only inside the acquired gate so
    * a gate failure never falsely reports a completed drain.
    */
  def close: Unit < (Async & Abort[EventStoreError]) =
    Async.uninterruptible {
      closedRef.get.map { alreadyClosed =>
        if alreadyClosed then ()
        else
          Abort
            .run[JsonlFsError](fs.withInProcessGate(closedRef.set(true)))
            .map {
              case Result.Success(())  => ()
              case Result.Failure(err) =>
                Abort.fail(EventStoreError.StorageError(s"failed to drain gate on close: $err"))
              case Result.Panic(cause) => Abort.panic(cause)
            }
      }
    }

  /** Returns the `EventStore` view backed by this `JsonlStore`. */
  def eventStore: JsonlEventStore[FS] = new JsonlEventStore[FS](this)

  /** Returns the `CheckpointStore` view backed by this `JsonlStore`. */
  def checkpointStore: JsonlCheckpointStore[FS] = new JsonlCheckpointStore[FS](this)

  /** Returns the `SnapshotStore` view backed by this `JsonlStore`. */
  def snapshotStore: JsonlSnapshotStore[FS] = new JsonlSnapshotStore[FS](this)

  private[jsonl] def ensureOpen: Unit < (Sync & Abort[EventStoreError]) =
    closedRef.get.map { closed =>
      if closed then Abort.fail(EventStoreError.StorageError("JSONL store is closed"))
      else ()
    }

  private[jsonl] def withStoreLock[A](
      mode: LockMode
  )(body: => A < (Async & Abort[EventStoreError])): A < (Async & Abort[EventStoreError]) =
    AtomicRef.init[Maybe[Result[EventStoreError, A]]](Maybe.empty).map { capturedRef =>
      Abort
        .run[JsonlFsError](
          fs.withLock(paths.lockPath, mode, config.lockTimeout, config.staleLockTtl) {
            Abort.run[EventStoreError](body).map { res =>
              capturedRef.set(Maybe.Present(res))
            }
          }
        )
        .map { lockOutcome =>
          capturedRef.get.map { captured =>
            captured match
              case Maybe.Present(Result.Failure(bodyErr)) =>
                Abort.fail(bodyErr)
              case Maybe.Present(Result.Panic(cause)) =>
                Abort.panic(cause)
              case Maybe.Present(Result.Success(value)) =>
                lockOutcome match
                  case Result.Success(())  => value
                  case Result.Failure(err) => Abort.fail(fsErrorToStoreError(err))
                  case Result.Panic(cause) => Abort.panic(cause)
              case Maybe.Absent =>
                lockOutcome match
                  case Result.Failure(err) => Abort.fail(fsErrorToStoreError(err))
                  case Result.Panic(cause) => Abort.panic(cause)
                  case Result.Success(())  =>
                    Abort.fail(
                      EventStoreError.StorageError("lock wrapper exited without executing body")
                    )
          }
        }
    }

  private[jsonl] def withSyncedRead[A](
      action: LogIndex => A < (Async & Abort[EventStoreError])
  ): A < (Async & Abort[EventStoreError]) =
    ensureOpen.map { _ =>
      withStoreLock[SharedReadOutcome[A]](LockMode.Shared) {
        ensureOpen.map { _ =>
          syncIndexLocked(fs, config, paths, indexRef, allowRepair = false)
            .map {
              case SyncOutcome.Synced(index) => action(index).map(SharedReadOutcome.Completed(_))
              case SyncOutcome.NeedsExclusiveRepair => SharedReadOutcome.NeedsExclusiveRepair
            }
        }
      }.map {
        case SharedReadOutcome.Completed(value)     => value
        case SharedReadOutcome.NeedsExclusiveRepair =>
          withStoreLock[A](LockMode.Exclusive) {
            ensureOpen.map { _ =>
              syncIndexLocked(fs, config, paths, indexRef, allowRepair = true)
                .map {
                  case SyncOutcome.Synced(index)        => action(index)
                  case SyncOutcome.NeedsExclusiveRepair =>
                    Abort.fail(
                      EventStoreError.StorageError(
                        "unexpected NeedsExclusiveRepair under exclusive lock"
                      )
                    )
                }
            }
          }
      }
    }

  private[jsonl] def readIndexedRecord(
      rec: IndexedRecord
  ): StoredEvent[Payload] < (Async & Abort[EventStoreError]) =
    Abort
      .run[JsonlFsError](
        fs.readRange(rec.filePath, rec.byteOffset, Maybe.Present(rec.byteLength))
      )
      .map {
        case Result.Failure(err)      => Abort.fail(fsErrorToStoreError(err))
        case Result.Panic(cause)      => Abort.panic(cause)
        case Result.Success(rawBytes) =>
          val decoded =
            for
              line <- JsonlCodec.decodeUtf8Strict(rawBytes)
              parsed <- JsonlCodec.decodeEventLine(line)
            yield parsed.event
          decoded match
            case Result.Failure(err) =>
              Abort.fail(
                EventStoreError.StorageError(
                  s"failed to decode indexed record at ${rec.filePath.value}@${rec.byteOffset.value}: $err"
                )
              )
            case Result.Panic(cause) => Abort.panic(cause)
            case Result.Success(evt) =>
              if evt.eventId != rec.eventId ||
                evt.streamId != rec.streamId ||
                evt.streamType != rec.streamType ||
                evt.streamVersion != rec.streamVersion ||
                evt.globalPosition != rec.globalPosition
              then
                Abort.fail(
                  EventStoreError.StorageError(
                    s"indexed record identity mismatch at ${rec.filePath.value}@${rec.byteOffset.value}: " +
                      s"expected (${rec.eventId.value}, ${rec.streamId.value}, v${rec.streamVersion.toLong}, gp${rec.globalPosition.toLong}), " +
                      s"found (${evt.eventId.value}, ${evt.streamId.value}, v${evt.streamVersion.toLong}, gp${evt.globalPosition.toLong})"
                  )
                )
              else evt
      }
end JsonlStore

object JsonlStore:
  private[jsonl] final case class StorePaths(
      root: FsPath,
      manifestPath: FsPath,
      lockPath: FsPath,
      singleLogPath: FsPath,
      streamsDir: FsPath,
      checkpointsDir: FsPath,
      snapshotsDir: FsPath
  )

  private[jsonl] enum SharedReadOutcome[+A]:
    case Completed(value: A)
    case NeedsExclusiveRepair

  private[jsonl] enum ScanBatchOutcome:
    case Staged(updates: Chunk[StagedFileUpdate])
    case NeedsExclusiveRepair

  private[jsonl] enum SyncOutcome:
    case Synced(index: LogIndex)
    case NeedsExclusiveRepair

  private[jsonl] enum InternalSyncError:
    case CorruptLog(path: FsPath, reason: String)
    case FsFailure(error: JsonlFsError)

  private[jsonl] def deriveStorePaths(rootDir: JsonlRootDir): Result[JsonlOpenError, StorePaths] =
    val root = FsPath.fromRootDir(rootDir)
    val built =
      for
        manifestPath <- root.join("manifest.json")
        lockPath <- root.join("store.lock")
        singleLogPath <- root.join("events.jsonl")
        streamsDir <- root.join("streams")
        checkpointsDir <- root.join("checkpoints")
        snapshotsDir <- root.join("snapshots")
      yield StorePaths(
        root = root,
        manifestPath = manifestPath,
        lockPath = lockPath,
        singleLogPath = singleLogPath,
        streamsDir = streamsDir,
        checkpointsDir = checkpointsDir,
        snapshotsDir = snapshotsDir
      )
    built.mapFailure(err => JsonlOpenError.IoError(s"invalid store path: $err"))

  private[jsonl] def fsErrorToStoreError(err: JsonlFsError): EventStoreError =
    err match
      case JsonlFsError.LockTimeoutExceeded(path, timeout) =>
        EventStoreError.StorageError(
          s"lock timeout exceeded after ${timeout.millis}ms on '${path.value}'"
        )
      case JsonlFsError.NotFound(path) =>
        EventStoreError.StorageError(s"filesystem path not found: '${path.value}'")
      case JsonlFsError.InvalidPath(raw, reason) =>
        EventStoreError.StorageError(s"invalid filesystem path '$raw': $reason")
      case JsonlFsError.InvalidOffset(v) =>
        EventStoreError.StorageError(s"invalid byte offset: $v")
      case JsonlFsError.InvalidLength(v) =>
        EventStoreError.StorageError(s"invalid byte length: $v")
      case JsonlFsError.IoFailure(op, path, reason) =>
        EventStoreError.StorageError(s"filesystem $op failed on '${path.value}': $reason")

  private[jsonl] def fsErrorToOpenError(err: JsonlFsError): JsonlOpenError =
    err match
      case JsonlFsError.LockTimeoutExceeded(path, timeout) =>
        JsonlOpenError.LockTimeoutExceeded(path, timeout)
      case JsonlFsError.NotFound(path) =>
        JsonlOpenError.IoError(s"filesystem path not found: '${path.value}'")
      case JsonlFsError.InvalidPath(raw, reason) =>
        JsonlOpenError.IoError(s"invalid filesystem path '$raw': $reason")
      case JsonlFsError.InvalidOffset(v) =>
        JsonlOpenError.IoError(s"invalid byte offset: $v")
      case JsonlFsError.InvalidLength(v) =>
        JsonlOpenError.IoError(s"invalid byte length: $v")
      case JsonlFsError.IoFailure(op, path, reason) =>
        JsonlOpenError.IoError(s"filesystem $op failed on '${path.value}': $reason")

  private def syncErrorToOpenError(err: InternalSyncError): JsonlOpenError =
    err match
      case InternalSyncError.CorruptLog(path, reason) => JsonlOpenError.CorruptLog(path, reason)
      case InternalSyncError.FsFailure(fsErr)         => fsErrorToOpenError(fsErr)

  private def syncErrorToStoreError(err: InternalSyncError): EventStoreError =
    err match
      case InternalSyncError.CorruptLog(path, reason) =>
        EventStoreError.StorageError(s"corrupt log '${path.value}': $reason")
      case InternalSyncError.FsFailure(fsErr) => fsErrorToStoreError(fsErr)

  private def discoverLogFiles[FS <: JsonlFileSystem](
      fs: FS,
      config: JsonlConfig,
      paths: StorePaths
  ): Chunk[(FsPath, FileStat)] < (Async & Abort[InternalSyncError]) =
    config.layout match
      case JsonlLayout.SingleLog =>
        Abort.run[JsonlFsError](fs.fileStat(paths.singleLogPath)).map {
          case Result.Failure(err)                 => Abort.fail(InternalSyncError.FsFailure(err))
          case Result.Panic(cause)                 => Abort.panic(cause)
          case Result.Success(Maybe.Absent)        => Chunk.empty
          case Result.Success(Maybe.Present(stat)) =>
            Chunk((paths.singleLogPath, stat))
        }
      case JsonlLayout.PerStream =>
        Abort.run[JsonlFsError](fs.listFiles(paths.streamsDir)).map {
          case Result.Failure(err)   => Abort.fail(InternalSyncError.FsFailure(err))
          case Result.Panic(cause)   => Abort.panic(cause)
          case Result.Success(names) =>
            val jsonlNames = names.filter(_.endsWith(".jsonl"))
            Kyo
              .foreach(jsonlNames) { name =>
                paths.streamsDir.join(name) match
                  case Result.Failure(err)  => Abort.fail(InternalSyncError.FsFailure(err))
                  case Result.Panic(cause)  => Abort.panic(cause)
                  case Result.Success(path) =>
                    Abort.run[JsonlFsError](fs.fileStat(path)).map {
                      case Result.Failure(err) => Abort.fail(InternalSyncError.FsFailure(err))
                      case Result.Panic(cause) => Abort.panic(cause)
                      case Result.Success(Maybe.Absent)        => Maybe.empty[(FsPath, FileStat)]
                      case Result.Success(Maybe.Present(stat)) =>
                        Maybe.Present((path, stat))
                    }
              }
              .map(items => items.collect { case Maybe.Present(pair) => pair })
        }

  private def needsFullRebuild(
      watermarks: Map[FsPath, FileStat],
      discovered: Map[FsPath, FileStat]
  ): Boolean =
    watermarks.exists { case (path, prev) =>
      discovered.get(path) match
        case None       => true // tracked file disappeared
        case Some(curr) =>
          val shrank = curr.size.value < prev.size.value
          val identityChanged =
            (prev.identity, curr.identity) match
              case (Maybe.Present(a), Maybe.Present(b)) => a != b
              case (Maybe.Absent, Maybe.Absent)         => false
              case _                                    => true
          val mtimeChangedSameSize =
            curr.size.value == prev.size.value &&
              ((prev.lastModifiedMs, curr.lastModifiedMs) match
                case (Maybe.Present(a), Maybe.Present(b)) => a != b
                case _                                    => false)
          shrank || identityChanged || mtimeChangedSameSize
    }

  private def syncIndexInternal[FS <: JsonlFileSystem](
      fs: FS,
      config: JsonlConfig,
      paths: StorePaths,
      indexRef: AtomicRef[LogIndex],
      allowRepair: Boolean
  ): SyncOutcome < (Async & Abort[InternalSyncError]) =
    for
      currentIndex <- indexRef.get
      discovered <- discoverLogFiles(fs, config, paths)
      discoveredMap = discovered.toMap
      fullRebuild = needsFullRebuild(currentIndex.watermarks, discoveredMap)
      toScan =
        if fullRebuild then discovered
        else
          discovered.filter { case (path, stat) =>
            currentIndex.watermarks.get(path) match
              case None       => true
              case Some(prev) => stat.size.value > prev.size.value
          }
      outcome <-
        if !fullRebuild && toScan.isEmpty then
          (SyncOutcome.Synced(currentIndex): SyncOutcome < (Async & Abort[InternalSyncError]))
        else
          // Phase 1: scan all changed/new files in bounded chunks without mutating disk or indexRef.
          def scanFileChunked(
              path: FsPath,
              startOffset: ByteOffset
          ): LogScanOutcome < (Async & Abort[InternalSyncError]) =
            def loop(
                cursor: ByteOffset,
                scanner: LogScanner.Incremental
            ): LogScanOutcome < (Async & Abort[InternalSyncError]) =
              Abort
                .run[JsonlFsError](
                  fs.readRange(path, cursor, Maybe.Present(ByteLength.defaultScanChunkSize))
                )
                .map {
                  case Result.Failure(err)   => Abort.fail(InternalSyncError.FsFailure(err))
                  case Result.Panic(cause)   => Abort.panic(cause)
                  case Result.Success(chunk) =>
                    if chunk.isEmpty then scanner.finish()
                    else
                      scanner.feed(chunk) match
                        case Result.Failure(terminal)    => terminal
                        case Result.Panic(cause)         => Abort.panic(cause)
                        case Result.Success(nextScanner) =>
                          cursor.advanceLong(chunk.size.toLong) match
                            case Result.Failure(_) =>
                              LogScanOutcome.OffsetOverflow(
                                0,
                                s"byte offset overflow advancing cursor from ${cursor.value} by ${chunk.size}"
                              )
                            case Result.Panic(cause)        => Abort.panic(cause)
                            case Result.Success(nextCursor) =>
                              loop(nextCursor, nextScanner)
                }
            loop(startOffset, LogScanner.Incremental.init(startOffset))

          def scanAll(
              idx: Int,
              staged: Vector[StagedFileUpdate]
          ): ScanBatchOutcome < (Async & Abort[InternalSyncError]) =
            if idx >= toScan.size then ScanBatchOutcome.Staged(Chunk.from(staged))
            else
              val (path, stat) = toScan(idx)
              val startOffset =
                if fullRebuild then ByteOffset.zero
                else currentIndex.watermarks.get(path).map(_.size).getOrElse(ByteOffset.zero)
              scanFileChunked(path, startOffset).map {
                case LogScanOutcome.Complete(recs, nextOffset) =>
                  val nextUpdate = StagedFileUpdate(
                    path = path,
                    records = recs,
                    watermark = stat.copy(size = nextOffset),
                    repairTarget = Maybe.empty
                  )
                  scanAll(idx + 1, staged :+ nextUpdate)
                case LogScanOutcome.TornTail(recs, validPrefix, reason) =>
                  config.recoveryPolicy match
                    case RecoveryPolicy.Strict =>
                      Abort.fail(InternalSyncError.CorruptLog(path, reason))
                    case RecoveryPolicy.RepairTornTail =>
                      if !allowRepair then ScanBatchOutcome.NeedsExclusiveRepair
                      else
                        val nextUpdate = StagedFileUpdate(
                          path = path,
                          records = recs,
                          watermark = stat.copy(size = validPrefix),
                          repairTarget = Maybe.Present(validPrefix)
                        )
                        scanAll(idx + 1, staged :+ nextUpdate)
                case LogScanOutcome.MidFileCorruption(line, off, reason) =>
                  Abort.fail(
                    InternalSyncError.CorruptLog(
                      path,
                      s"line $line at offset ${off.value}: $reason"
                    )
                  )
                case LogScanOutcome.OffsetOverflow(line, reason) =>
                  Abort.fail(
                    InternalSyncError.CorruptLog(path, s"line $line: $reason")
                  )
              }

          scanAll(0, Vector.empty).map {
            case ScanBatchOutcome.NeedsExclusiveRepair  => SyncOutcome.NeedsExclusiveRepair
            case ScanBatchOutcome.Staged(stagedUpdates) =>
              // Phase 2: validate complete candidate LogIndex BEFORE invoking ANY repairPrefix (P1-2).
              currentIndex.applyStagedUpdates(
                stagedUpdates,
                fullRebuild,
                config.layout,
                paths.streamsDir
              ) match
                case Result.Failure((badPath, errMsg)) =>
                  Abort.fail(InternalSyncError.CorruptLog(badPath, errMsg))
                case Result.Panic(cause)            => Abort.panic(cause)
                case Result.Success(candidateIndex) =>
                  // Phase 3: execute repairs ONLY after candidate index validated cleanly;
                  // refresh repaired file watermarks and publish indexRef ONLY if ALL repairs succeed.
                  val repairs = stagedUpdates.collect {
                    case u if u.repairTarget.isDefined => (u.path, u.repairTarget)
                  }

                  def runRepairs(
                      rIdx: Int,
                      idxAcc: LogIndex
                  ): LogIndex < (Async & Abort[InternalSyncError]) =
                    if rIdx >= repairs.size then idxAcc
                    else
                      val (repairPath, targetOpt) = repairs(rIdx)
                      targetOpt match
                        case Maybe.Absent               => runRepairs(rIdx + 1, idxAcc)
                        case Maybe.Present(validPrefix) =>
                          Abort
                            .run[JsonlFsError](
                              fs.repairPrefix(repairPath, validPrefix, config.syncPolicy)
                            )
                            .map {
                              case Result.Failure(err) =>
                                Abort.fail(InternalSyncError.FsFailure(err))
                              case Result.Panic(cause) => Abort.panic(cause)
                              case Result.Success(())  =>
                                Abort.run[JsonlFsError](fs.fileStat(repairPath)).map {
                                  case Result.Failure(err) =>
                                    Abort.fail(InternalSyncError.FsFailure(err))
                                  case Result.Panic(cause) => Abort.panic(cause)
                                  case Result.Success(Maybe.Present(freshStat)) =>
                                    runRepairs(
                                      rIdx + 1,
                                      idxAcc.withWatermark(repairPath, freshStat)
                                    )
                                  case Result.Success(Maybe.Absent) =>
                                    runRepairs(
                                      rIdx + 1,
                                      idxAcc.withWatermark(repairPath, FileStat(validPrefix))
                                    )
                                }
                            }

                  runRepairs(0, candidateIndex).map { finalIndex =>
                    indexRef.set(finalIndex).map(_ => SyncOutcome.Synced(finalIndex))
                  }
          }
    yield outcome

  private[jsonl] def syncIndexLocked[FS <: JsonlFileSystem](
      fs: FS,
      config: JsonlConfig,
      paths: StorePaths,
      indexRef: AtomicRef[LogIndex],
      allowRepair: Boolean
  ): SyncOutcome < (Async & Abort[EventStoreError]) =
    Abort
      .run[InternalSyncError](syncIndexInternal(fs, config, paths, indexRef, allowRepair))
      .map {
        case Result.Success(out) => out
        case Result.Failure(err) => Abort.fail(syncErrorToStoreError(err))
        case Result.Panic(cause) => Abort.panic(cause)
      }

  private def withOpenLock[FS <: JsonlFileSystem, A](
      fs: FS,
      config: JsonlConfig,
      lockPath: FsPath
  )(body: => A < (Async & Abort[JsonlOpenError])): A < (Async & Abort[JsonlOpenError]) =
    AtomicRef.init[Maybe[Result[JsonlOpenError, A]]](Maybe.empty).map { capturedRef =>
      Abort
        .run[JsonlFsError](
          fs.withLock(lockPath, LockMode.Exclusive, config.lockTimeout, config.staleLockTtl) {
            Abort.run[JsonlOpenError](body).map { res =>
              capturedRef.set(Maybe.Present(res))
            }
          }
        )
        .map { lockOutcome =>
          capturedRef.get.map {
            case Maybe.Present(Result.Failure(bodyErr)) => Abort.fail(bodyErr)
            case Maybe.Present(Result.Panic(cause))     => Abort.panic(cause)
            case Maybe.Present(Result.Success(value))   =>
              lockOutcome match
                case Result.Success(())  => value
                case Result.Failure(err) => Abort.fail(fsErrorToOpenError(err))
                case Result.Panic(cause) => Abort.panic(cause)
            case Maybe.Absent =>
              lockOutcome match
                case Result.Failure(err) => Abort.fail(fsErrorToOpenError(err))
                case Result.Panic(cause) => Abort.panic(cause)
                case Result.Success(())  =>
                  Abort.fail(JsonlOpenError.IoError("lock wrapper exited without executing body"))
          }
        }
    }

  private def mapFsOpen[A](
      effect: A < (Async & Abort[JsonlFsError])
  ): A < (Async & Abort[JsonlOpenError]) =
    Abort.run[JsonlFsError](effect).map {
      case Result.Success(v)   => v
      case Result.Failure(err) => Abort.fail(fsErrorToOpenError(err))
      case Result.Panic(cause) => Abort.panic(cause)
    }

  /** Opens or initializes a JSONL store directory over `fs`, verifying manifest format version and
    * layout and synchronizing the initial byte-offset index.
    */
  def open[FS <: JsonlFileSystem](
      fs: FS,
      config: JsonlConfig
  ): JsonlStore[FS] < (Async & Abort[JsonlOpenError]) =
    deriveStorePaths(config.rootDir) match
      case Result.Failure(err)   => Abort.fail(err)
      case Result.Panic(cause)   => Abort.panic(cause)
      case Result.Success(paths) =>
        for
          _ <- mapFsOpen(fs.mkdirAll(paths.root))
          indexRef <- AtomicRef.init(LogIndex.empty)
          closedRef <- AtomicBoolean.init(false)
          _ <- withOpenLock(fs, config, paths.lockPath) {
            for
              manifestStat <- mapFsOpen(fs.fileStat(paths.manifestPath))
              _ <- manifestStat match
                case Maybe.Absent =>
                  StoreManifest.parse(config.layout, currentFormatVersion) match
                    case Result.Failure(err) =>
                      Abort.fail(JsonlOpenError.CorruptManifest(err.toString))
                    case Result.Panic(cause)      => Abort.panic(cause)
                    case Result.Success(manifest) =>
                      val encoded =
                        Chunk.from(
                          JsonlCodec.encodeManifest(manifest).getBytes(StandardCharsets.UTF_8)
                        )
                      for
                        _ <- mapFsOpen(fs.mkdirAll(paths.checkpointsDir))
                        _ <- mapFsOpen(fs.mkdirAll(paths.snapshotsDir))
                        _ <-
                          if config.layout == JsonlLayout.PerStream then
                            mapFsOpen(fs.mkdirAll(paths.streamsDir))
                          else ((): Unit < (Async & Abort[JsonlOpenError]))
                        _ <- mapFsOpen(
                          fs.writeAtomic(paths.manifestPath, encoded, config.syncPolicy)
                        )
                      yield ()
                case Maybe.Present(_) =>
                  for
                    raw <- mapFsOpen(fs.readRange(paths.manifestPath, ByteOffset.zero, Maybe.empty))
                    decodedRes = JsonlCodec
                      .decodeUtf8Strict(raw)
                      .flatMap(JsonlCodec.decodeManifest): Result[JsonlFormatError, StoreManifest]
                    decoded <- (decodedRes match
                      case Result.Success(m) => m
                      case Result.Failure(JsonlFormatError.UnsupportedRecordVersion(found, max)) =>
                        Abort.fail(JsonlOpenError.UnsupportedFormatVersion(found, max))
                      case Result.Failure(err) =>
                        Abort.fail(JsonlOpenError.CorruptManifest(err.toString))
                      case Result.Panic(cause) =>
                        Abort.panic(cause)
                    ): StoreManifest < Abort[JsonlOpenError]
                    _ <- (
                      if decoded.layout != config.layout then
                        Abort.fail(JsonlOpenError.LayoutMismatch(config.layout, decoded.layout))
                      else ()
                    ): Unit < Abort[JsonlOpenError]
                    _ <- mapFsOpen(fs.mkdirAll(paths.checkpointsDir))
                    _ <- mapFsOpen(fs.mkdirAll(paths.snapshotsDir))
                    _ <-
                      if config.layout == JsonlLayout.PerStream then
                        mapFsOpen(fs.mkdirAll(paths.streamsDir))
                      else ((): Unit < (Async & Abort[JsonlOpenError]))
                  yield ()
              _ <- Abort
                .run[InternalSyncError](
                  syncIndexInternal(
                    fs,
                    config,
                    paths,
                    indexRef,
                    allowRepair = config.recoveryPolicy == RecoveryPolicy.RepairTornTail
                  )
                )
                .map {
                  case Result.Success(SyncOutcome.Synced(_))            => ()
                  case Result.Success(SyncOutcome.NeedsExclusiveRepair) =>
                    Abort.fail(
                      JsonlOpenError.IoError(
                        "unexpected NeedsExclusiveRepair during exclusive open"
                      )
                    )
                  case Result.Failure(err) => Abort.fail(syncErrorToOpenError(err))
                  case Result.Panic(cause) => Abort.panic(cause)
                }
            yield ()
          }
        yield new JsonlStore[FS](fs, config, paths, indexRef, closedRef)

  /** Opens or initializes a JSONL store on the host OS filesystem (`OsFileSystem`). */
  def openOs(config: JsonlConfig): JsonlStore[OsFileSystem] < (Async & Abort[JsonlOpenError]) =
    OsFileSystem.init.map(fs => open(fs, config))
end JsonlStore

/** `EventStore` implementation backed by a `JsonlStore`. */
final class JsonlEventStore[FS <: JsonlFileSystem] private[jsonl] (
    private val store: JsonlStore[FS]
) extends EventStore:
  private def checkIntraBatchDuplicates(
      streamId: StreamId,
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(i: Int, seen: Set[EventId]): Result[EventStoreError, Unit] =
      if i >= events.size then Result.unit
      else
        val eid = events(i).eventId
        if seen.contains(eid) then Result.fail(EventStoreError.DuplicateEventId(streamId, eid))
        else loop(i + 1, seen + eid)
    loop(0, Set.empty)

  private def prevalidateProposedEvents(
      streamId: StreamId,
      streamType: Maybe[StreamType],
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, SafeFileStem] =
    for
      stem <- SafeFileStem
        .forStream(streamId)
        .mapFailure(err => EventStoreError.InvalidStream(streamId, err.toString))
      _ <- streamType match
        case Maybe.Present(st) if SafeFileStem.hasLoneSurrogate(st.value) =>
          Result.fail(
            EventStoreError.InvalidStream(
              streamId,
              "stream_type contains an unpaired UTF-16 surrogate"
            )
          )
        case _ => Result.unit
      _ <- checkIntraBatchDuplicates(streamId, events)
      _ <-
        @tailrec
        def loop(i: Int): Result[EventStoreError, Unit] =
          if i >= events.size then Result.unit
          else
            val proposed = events(i)
            val errOpt: Result[JsonlFormatError, Unit] =
              for
                _ <-
                  if SafeFileStem.hasLoneSurrogate(proposed.eventId.value) then
                    Result.fail(
                      JsonlFormatError.InvalidField("event_id", "unpaired UTF-16 surrogate")
                    )
                  else if SafeFileStem.hasLoneSurrogate(proposed.eventType.value) then
                    Result.fail(
                      JsonlFormatError.InvalidField("event_type", "unpaired UTF-16 surrogate")
                    )
                  else Result.unit
                _ <- JsonlCodec.validateMetadataForEncode(proposed.metadata)
                _ <- proposed.payload match
                  case Payload.Json(value) =>
                    JsonlCodec.validatePersistableJsonWith(
                      value,
                      JsonlCodec.maxJsonDepth - 2,
                      JsonlCodec.maxJsonCollectionEntries
                    )
                  case Payload.Binary(_, ct) =>
                    if SafeFileStem.hasLoneSurrogate(ct.value) then
                      Result.fail(
                        JsonlFormatError.InvalidField(
                          "payload.binary.content_type",
                          "unpaired UTF-16 surrogate"
                        )
                      )
                    else Result.unit
              yield ()
            errOpt match
              case Result.Failure(fmtErr) =>
                Result.fail(EventStoreError.CodecError(CodecError.EncodeFailed(fmtErr.toString)))
              case panic: Result.Panic => panic
              case Result.Success(())  => loop(i + 1)
        loop(0)
    yield stem

  private def resolveStreamType(
      streamId: StreamId,
      actualVersion: Maybe[StreamVersion],
      existingType: Maybe[StreamType],
      requestedType: Maybe[StreamType]
  ): Result[EventStoreError, Maybe[StreamType]] =
    actualVersion match
      case Maybe.Absent     => Result.succeed(requestedType)
      case Maybe.Present(_) =>
        requestedType match
          case Maybe.Absent            => Result.succeed(existingType)
          case Maybe.Present(supplied) =>
            existingType match
              case Maybe.Present(existing) =>
                if existing == supplied then Result.succeed(Maybe.Present(existing))
                else
                  Result.fail(
                    EventStoreError.InvalidStream(
                      streamId,
                      s"stream already exists with a different StreamType: existing=${existing.value}, requested=${supplied.value}"
                    )
                  )
              case Maybe.Absent =>
                Result.fail(
                  EventStoreError.InvalidStream(
                    streamId,
                    "stream already exists without a StreamType"
                  )
                )

  private def checkGlobalDuplicates(
      streamId: StreamId,
      knownEventIds: Set[EventId],
      events: Chunk[ProposedEvent]
  ): Result[EventStoreError, Unit] =
    @tailrec
    def loop(i: Int): Result[EventStoreError, Unit] =
      if i >= events.size then Result.unit
      else
        val eid = events(i).eventId
        if knownEventIds.contains(eid) then
          Result.fail(EventStoreError.DuplicateEventId(streamId, eid))
        else loop(i + 1)
    loop(0)

  private def preflightCoordinates(
      actualVersion: Maybe[StreamVersion],
      maxGlobalPos: Maybe[GlobalPosition],
      count: Int
  ): Result[EventStoreError, Vector[(StreamVersion, GlobalPosition)]] =
    @tailrec
    def loop(
        i: Int,
        curSv: Maybe[StreamVersion],
        curGp: Maybe[GlobalPosition],
        acc: Vector[(StreamVersion, GlobalPosition)]
    ): Result[EventStoreError, Vector[(StreamVersion, GlobalPosition)]] =
      if i >= count then Result.succeed(acc)
      else
        val nextSvRes = curSv match
          case Maybe.Absent     => Result.succeed(StreamVersion.first)
          case Maybe.Present(v) => v.next
        nextSvRes match
          case Result.Failure(err) =>
            Result.fail(EventStoreError.StorageError(s"StreamVersion overflow: $err"))
          case panic: Result.Panic    => panic
          case Result.Success(nextSv) =>
            val nextGpRes = curGp match
              case Maybe.Absent     => Result.succeed(GlobalPosition.first)
              case Maybe.Present(p) => p.next
            nextGpRes match
              case Result.Failure(err) =>
                Result.fail(EventStoreError.StorageError(s"GlobalPosition overflow: $err"))
              case panic: Result.Panic    => panic
              case Result.Success(nextGp) =>
                loop(i + 1, Maybe.Present(nextSv), Maybe.Present(nextGp), acc :+ (nextSv, nextGp))
    loop(0, actualVersion, maxGlobalPos, Vector.empty)

  private def computeLineLocations(
      batchBytes: Chunk[Byte],
      startOffset: ByteOffset,
      expectedLines: Int
  ): Result[EventStoreError, (Vector[(ByteOffset, ByteLength)], ByteOffset)] =
    val totalLen = batchBytes.size
    startOffset.advanceLong(totalLen.toLong) match
      case Result.Failure(err) =>
        Result.fail(EventStoreError.StorageError(s"log file byte offset overflow: $err"))
      case panic: Result.Panic       => panic
      case Result.Success(endOffset) =>
        @tailrec
        def loop(
            pos: Int,
            acc: Vector[(ByteOffset, ByteLength)]
        ): Result[EventStoreError, (Vector[(ByteOffset, ByteLength)], ByteOffset)] =
          if pos >= totalLen then
            if acc.size == expectedLines then Result.succeed((acc, endOffset))
            else
              Result.fail(
                EventStoreError.StorageError(
                  s"encoded line count mismatch: expected $expectedLines, found ${acc.size}"
                )
              )
          else
            @tailrec
            def findLf(i: Int): Int =
              if i >= totalLen then -1
              else if batchBytes(i) == '\n'.toByte then i
              else findLf(i + 1)
            val lfPos = findLf(pos)
            if lfPos < 0 then
              Result.fail(EventStoreError.StorageError("encoded batch missing terminating LF"))
            else
              startOffset.advanceLong(pos.toLong) match
                case Result.Failure(_) =>
                  Result.fail(
                    EventStoreError.StorageError("byte offset or length overflow in batch")
                  )
                case panic: Result.Panic     => panic
                case Result.Success(lineOff) =>
                  ByteLength.parse(lfPos - pos) match
                    case Result.Failure(_) =>
                      Result.fail(
                        EventStoreError.StorageError("byte offset or length overflow in batch")
                      )
                    case panic: Result.Panic     => panic
                    case Result.Success(lineLen) =>
                      loop(lfPos + 1, acc :+ (lineOff, lineLen))
        loop(0, Vector.empty)

  override def append(
      streamId: StreamId,
      expectedVersion: ExpectedVersion,
      events: Chunk[ProposedEvent],
      streamType: Maybe[StreamType] = Maybe.empty
  ): AppendResult < (Async & Abort[EventStoreError]) =
    store.ensureOpen.map { _ =>
      prevalidateProposedEvents(streamId, streamType, events) match
        case Result.Failure(err)  => Abort.fail(err)
        case Result.Panic(cause)  => Abort.panic(cause)
        case Result.Success(stem) =>
          store.withStoreLock(LockMode.Exclusive) {
            store.ensureOpen.map { _ =>
              JsonlStore
                .syncIndexLocked(
                  store.fs,
                  store.config,
                  store.paths,
                  store.indexRef,
                  allowRepair = true
                )
                .map {
                  case JsonlStore.SyncOutcome.NeedsExclusiveRepair =>
                    Abort.fail(
                      EventStoreError.StorageError(
                        "unexpected NeedsExclusiveRepair under exclusive lock"
                      )
                    )
                  case JsonlStore.SyncOutcome.Synced(index) =>
                    val (actualVersion, lastStreamPos, existingType) = index.streamHead(streamId)
                    if !expectedVersion.matches(actualVersion) then
                      index.matchIdempotentRetryIndices(streamId, expectedVersion, events) match
                        case Maybe.Absent =>
                          Abort.fail(
                            EventStoreError.ConcurrencyConflict(
                              streamId,
                              expectedVersion,
                              actualVersion
                            )
                          )
                        case Maybe.Present(matchedPtrs) =>
                          resolveStreamType(
                            streamId,
                            actualVersion,
                            existingType,
                            streamType
                          ) match
                            case Result.Failure(err) => Abort.fail(err)
                            case Result.Panic(cause) => Abort.panic(cause)
                            case Result.Success(_)   =>
                              Kyo
                                .foreach(Chunk.from(matchedPtrs))(store.readIndexedRecord)
                                .map { recorded =>
                                  val lastPtr = matchedPtrs(matchedPtrs.size - 1)
                                  AppendResult(
                                    streamId = streamId,
                                    nextExpectedVersion = Maybe.Present(lastPtr.streamVersion),
                                    lastGlobalPosition = Maybe.Present(lastPtr.globalPosition),
                                    recordedEvents = recorded
                                  )
                                }
                    else
                      resolveStreamType(
                        streamId,
                        actualVersion,
                        existingType,
                        streamType
                      ) match
                        case Result.Failure(err)                 => Abort.fail(err)
                        case Result.Panic(cause)                 => Abort.panic(cause)
                        case Result.Success(effectiveStreamType) =>
                          if events.isEmpty then
                            AppendResult(
                              streamId = streamId,
                              nextExpectedVersion = actualVersion,
                              lastGlobalPosition = lastStreamPos,
                              recordedEvents = Chunk.empty
                            )
                          else
                            val preflightRes =
                              for
                                _ <- checkGlobalDuplicates(streamId, index.knownEventIds, events)
                                coords <- preflightCoordinates(
                                  actualVersion,
                                  index.maxGlobalPosition,
                                  events.size
                                )
                                targetPath <- store.config.layout match
                                  case JsonlLayout.SingleLog =>
                                    Result.succeed(store.paths.singleLogPath)
                                  case JsonlLayout.PerStream =>
                                    store.paths.streamsDir
                                      .join(s"${stem.value}.jsonl")
                                      .mapFailure(JsonlStore.fsErrorToStoreError)
                                _ <- store.config.layout match
                                  case JsonlLayout.SingleLog => Result.unit
                                  case JsonlLayout.PerStream =>
                                    index.streamPaths.get(targetPath) match
                                      case Some(owner) if owner != streamId =>
                                        Result.fail(
                                          EventStoreError.StorageError(
                                            s"SafeFileStem collision at '${targetPath.value}': owned by '${owner.value}', cannot append '${streamId.value}'"
                                          )
                                        )
                                      case _ => Result.unit
                              yield (coords, targetPath)

                            preflightRes match
                              case Result.Failure(err)                  => Abort.fail(err)
                              case Result.Panic(cause)                  => Abort.panic(cause)
                              case Result.Success((coords, targetPath)) =>
                                store.config.clock.now.map { recordedAt =>
                                  val storedEvents = Chunk.from(
                                    (0 until events.size).map { idx =>
                                      val p = events(idx)
                                      val (sv, gp) = coords(idx)
                                      StoredEvent(
                                        eventId = p.eventId,
                                        streamId = streamId,
                                        streamType = effectiveStreamType,
                                        streamVersion = sv,
                                        globalPosition = gp,
                                        eventType = p.eventType,
                                        schemaVersion = p.schemaVersion,
                                        recordedAt = recordedAt,
                                        metadata = p.metadata,
                                        data = p.payload
                                      )
                                    }
                                  )
                                  val startOffset = index.watermarks
                                    .get(targetPath)
                                    .map(_.size)
                                    .getOrElse(ByteOffset.zero)
                                  val expectedStreamPath = store.config.layout match
                                    case JsonlLayout.SingleLog => Maybe.empty
                                    case JsonlLayout.PerStream => Maybe.Present(targetPath)

                                  val stagedCandidate =
                                    for
                                      batchBytes <- JsonlCodec
                                        .encodeEventBatch(storedEvents)
                                        .mapFailure(err =>
                                          EventStoreError.CodecError(
                                            CodecError.EncodeFailed(err.toString)
                                          )
                                        )
                                      locsAndEnd <- computeLineLocations(
                                        batchBytes,
                                        startOffset,
                                        storedEvents.size
                                      )
                                      (locs, endOffset) = locsAndEnd
                                      nextIndex <-
                                        @tailrec
                                        def foldIndex(
                                            i: Int,
                                            acc: LogIndex
                                        ): Result[EventStoreError, LogIndex] =
                                          if i >= storedEvents.size then Result.succeed(acc)
                                          else
                                            val se = storedEvents(i)
                                            val (off, len) = locs(i)
                                            val rec = IndexedRecord(
                                              globalPosition = se.globalPosition,
                                              streamId = se.streamId,
                                              streamType = se.streamType,
                                              streamVersion = se.streamVersion,
                                              eventId = se.eventId,
                                              filePath = targetPath,
                                              byteOffset = off,
                                              byteLength = len
                                            )
                                            acc.insertRecord(
                                              rec,
                                              store.config.layout,
                                              expectedStreamPath
                                            ) match
                                              case Result.Failure(msg) =>
                                                Result.fail(EventStoreError.StorageError(msg))
                                              case panic: Result.Panic     => panic
                                              case Result.Success(updated) =>
                                                foldIndex(i + 1, updated)
                                        foldIndex(0, index)
                                    yield (batchBytes, endOffset, nextIndex)

                                  stagedCandidate match
                                    case Result.Failure(err) => Abort.fail(err)
                                    case Result.Panic(cause) => Abort.panic(cause)
                                    case Result.Success((batchBytes, endOffset, candidateIndex)) =>
                                      Abort
                                        .run[JsonlFsError](
                                          store.fs.appendBytes(
                                            targetPath,
                                            batchBytes,
                                            store.config.syncPolicy
                                          )
                                        )
                                        .map {
                                          case Result.Failure(err) =>
                                            // Do NOT publish candidateIndex; next sync re-derives true disk state.
                                            Abort.fail(JsonlStore.fsErrorToStoreError(err))
                                          case Result.Panic(cause) => Abort.panic(cause)
                                          case Result.Success(())  =>
                                            Abort
                                              .run[JsonlFsError](store.fs.fileStat(targetPath))
                                              .map {
                                                case Result.Success(Maybe.Present(freshStat)) =>
                                                  val published =
                                                    candidateIndex.withWatermark(
                                                      targetPath,
                                                      freshStat.copy(size = endOffset)
                                                    )
                                                  store.indexRef.set(published).map { _ =>
                                                    val lastEvt =
                                                      storedEvents(storedEvents.size - 1)
                                                    AppendResult(
                                                      streamId = streamId,
                                                      nextExpectedVersion =
                                                        Maybe.Present(lastEvt.streamVersion),
                                                      lastGlobalPosition =
                                                        Maybe.Present(lastEvt.globalPosition),
                                                      recordedEvents = storedEvents
                                                    )
                                                  }
                                                case Result.Panic(cause) => Abort.panic(cause)
                                                case Result.Success(Maybe.Absent) |
                                                    Result.Failure(_) =>
                                                  val fallbackWatermark = index.watermarks
                                                    .get(targetPath)
                                                    .map(_.copy(size = endOffset))
                                                    .getOrElse(FileStat(endOffset))
                                                  val published =
                                                    candidateIndex.withWatermark(
                                                      targetPath,
                                                      fallbackWatermark
                                                    )
                                                  store.indexRef.set(published).map { _ =>
                                                    val lastEvt =
                                                      storedEvents(storedEvents.size - 1)
                                                    AppendResult(
                                                      streamId = streamId,
                                                      nextExpectedVersion =
                                                        Maybe.Present(lastEvt.streamVersion),
                                                      lastGlobalPosition =
                                                        Maybe.Present(lastEvt.globalPosition),
                                                      recordedEvents = storedEvents
                                                    )
                                                  }
                                              }
                                        }
                                }
                }
            }
          }
    }

  override def readStream(
      streamId: StreamId,
      options: ReadStreamOptions = ReadStreamOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    store.withSyncedRead { index =>
      val ptrs = index.selectStreamSlice(streamId, options)
      Kyo.foreach(Chunk.from(ptrs))(store.readIndexedRecord)
    }

  override def readAll(
      options: ReadAllOptions = ReadAllOptions.default
  ): Chunk[StoredEvent[Payload]] < (Async & Abort[EventStoreError]) =
    store.withSyncedRead { index =>
      val ptrs = index.selectGlobalSlice(options)
      Kyo.foreach(Chunk.from(ptrs))(store.readIndexedRecord)
    }

  override def streamVersion(
      streamId: StreamId
  ): Maybe[StreamVersion] < (Async & Abort[EventStoreError]) =
    store.withSyncedRead { index =>
      index.streamHead(streamId)._1
    }
end JsonlEventStore

/** `CheckpointStore` implementation backed by per-projection JSON files in a `JsonlStore`. */
final class JsonlCheckpointStore[FS <: JsonlFileSystem] private[jsonl] (
    private val store: JsonlStore[FS]
) extends CheckpointStore:
  private def checkpointPath(
      projection: ProjectionName
  ): Result[EventStoreError, FsPath] =
    for
      stem <- SafeFileStem
        .forProjection(projection)
        .mapFailure(err => EventStoreError.StorageError(s"invalid projection name for stem: $err"))
      path <- store.paths.checkpointsDir
        .join(s"${stem.value}.json")
        .mapFailure(JsonlStore.fsErrorToStoreError)
    yield path

  private def readExistingCheckpoint(
      path: FsPath
  ): Maybe[CheckpointRecord] < (Async & Abort[EventStoreError]) =
    Abort.run[JsonlFsError](store.fs.fileStat(path)).map {
      case Result.Failure(err)              => Abort.fail(JsonlStore.fsErrorToStoreError(err))
      case Result.Panic(cause)              => Abort.panic(cause)
      case Result.Success(Maybe.Absent)     => Maybe.empty
      case Result.Success(Maybe.Present(_)) =>
        Abort.run[JsonlFsError](store.fs.readRange(path, ByteOffset.zero, Maybe.empty)).map {
          case Result.Failure(JsonlFsError.NotFound(_)) => Maybe.empty
          case Result.Failure(err) => Abort.fail(JsonlStore.fsErrorToStoreError(err))
          case Result.Panic(cause) => Abort.panic(cause)
          case Result.Success(raw) =>
            val decodedRes: Result[JsonlFormatError, CheckpointRecord] =
              JsonlCodec.decodeUtf8Strict(raw).flatMap(JsonlCodec.decodeCheckpoint)
            decodedRes match
              case Result.Failure(err) =>
                Abort.fail(
                  EventStoreError.StorageError(s"corrupt checkpoint '${path.value}': $err")
                )
              case Result.Panic(cause) => Abort.panic(cause)
              case Result.Success(rec) => Maybe.Present(rec)
        }
    }

  override def load(
      projection: ProjectionName
  ): Maybe[GlobalPosition] < (Async & Abort[EventStoreError]) =
    store.ensureOpen.map { _ =>
      checkpointPath(projection) match
        case Result.Failure(err)  => Abort.fail(err)
        case Result.Panic(cause)  => Abort.panic(cause)
        case Result.Success(path) =>
          store.withStoreLock(LockMode.Shared) {
            store.ensureOpen.map { _ =>
              readExistingCheckpoint(path).map {
                case Maybe.Absent       => Maybe.empty
                case Maybe.Present(rec) =>
                  if rec.projectionName != projection then
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"checkpoint key mismatch at '${path.value}': expected '${projection.value}', found '${rec.projectionName.value}'"
                      )
                    )
                  else Maybe.Present(rec.globalPosition)
              }
            }
          }
    }

  override def save(
      projection: ProjectionName,
      position: GlobalPosition
  ): Unit < (Async & Abort[EventStoreError]) =
    store.ensureOpen.map { _ =>
      checkpointPath(projection) match
        case Result.Failure(err)  => Abort.fail(err)
        case Result.Panic(cause)  => Abort.panic(cause)
        case Result.Success(path) =>
          store.withStoreLock(LockMode.Exclusive) {
            store.ensureOpen.map { _ =>
              readExistingCheckpoint(path).map { existingOpt =>
                existingOpt match
                  case Maybe.Present(existing) if existing.projectionName != projection =>
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"checkpoint SafeFileStem collision at '${path.value}': occupied by '${existing.projectionName.value}', refusing overwrite for '${projection.value}'"
                      )
                    )
                  case _ =>
                    store.config.clock.now.map { now =>
                      val record = CheckpointRecord(projection, position, now)
                      JsonlCodec.encodeCheckpoint(record) match
                        case Result.Failure(err) =>
                          Abort.fail(EventStoreError.StorageError(err.toString))
                        case Result.Panic(cause)      => Abort.panic(cause)
                        case Result.Success(jsonText) =>
                          val data = Chunk.from(jsonText.getBytes(StandardCharsets.UTF_8))
                          Abort
                            .run[JsonlFsError](
                              store.fs.writeAtomic(path, data, store.config.syncPolicy)
                            )
                            .map {
                              case Result.Success(())  => ()
                              case Result.Failure(err) =>
                                Abort.fail(JsonlStore.fsErrorToStoreError(err))
                              case Result.Panic(cause) => Abort.panic(cause)
                            }
                    }
              }
            }
          }
    }
end JsonlCheckpointStore

/** `SnapshotStore` implementation backed by per-stream JSON files in a `JsonlStore`. */
final class JsonlSnapshotStore[FS <: JsonlFileSystem] private[jsonl] (
    private val store: JsonlStore[FS]
) extends SnapshotStore:
  private def snapshotPath(streamId: StreamId): Result[EventStoreError, FsPath] =
    for
      stem <- SafeFileStem
        .forStream(streamId)
        .mapFailure(err => EventStoreError.InvalidStream(streamId, err.toString))
      path <- store.paths.snapshotsDir
        .join(s"${stem.value}.json")
        .mapFailure(JsonlStore.fsErrorToStoreError)
    yield path

  private def readExistingSnapshot(
      path: FsPath
  ): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    Abort.run[JsonlFsError](store.fs.fileStat(path)).map {
      case Result.Failure(err)              => Abort.fail(JsonlStore.fsErrorToStoreError(err))
      case Result.Panic(cause)              => Abort.panic(cause)
      case Result.Success(Maybe.Absent)     => Maybe.empty
      case Result.Success(Maybe.Present(_)) =>
        Abort.run[JsonlFsError](store.fs.readRange(path, ByteOffset.zero, Maybe.empty)).map {
          case Result.Failure(JsonlFsError.NotFound(_)) => Maybe.empty
          case Result.Failure(err) => Abort.fail(JsonlStore.fsErrorToStoreError(err))
          case Result.Panic(cause) => Abort.panic(cause)
          case Result.Success(raw) =>
            val decodedRes: Result[JsonlFormatError, Snapshot] =
              JsonlCodec.decodeUtf8Strict(raw).flatMap(JsonlCodec.decodeSnapshot)
            decodedRes match
              case Result.Failure(err) =>
                Abort.fail(
                  EventStoreError.StorageError(s"corrupt snapshot '${path.value}': $err")
                )
              case Result.Panic(cause)  => Abort.panic(cause)
              case Result.Success(snap) => Maybe.Present(snap)
        }
    }

  override def load(streamId: StreamId): Maybe[Snapshot] < (Async & Abort[EventStoreError]) =
    store.ensureOpen.map { _ =>
      snapshotPath(streamId) match
        case Result.Failure(err)  => Abort.fail(err)
        case Result.Panic(cause)  => Abort.panic(cause)
        case Result.Success(path) =>
          store.withStoreLock(LockMode.Shared) {
            store.ensureOpen.map { _ =>
              readExistingSnapshot(path).map {
                case Maybe.Absent        => Maybe.empty
                case Maybe.Present(snap) =>
                  if snap.streamId != streamId then
                    Abort.fail(
                      EventStoreError.StorageError(
                        s"snapshot key mismatch at '${path.value}': expected '${streamId.value}', found '${snap.streamId.value}'"
                      )
                    )
                  else Maybe.Present(snap)
              }
            }
          }
    }

  override def save(snapshot: Snapshot): Unit < (Async & Abort[EventStoreError]) =
    store.ensureOpen.map { _ =>
      val encodedAndPath =
        for
          path <- snapshotPath(snapshot.streamId)
          jsonText <- JsonlCodec
            .encodeSnapshot(snapshot)
            .mapFailure(err => EventStoreError.CodecError(CodecError.EncodeFailed(err.toString)))
        yield (path, Chunk.from(jsonText.getBytes(StandardCharsets.UTF_8)))

      encodedAndPath match
        case Result.Failure(err)          => Abort.fail(err)
        case Result.Panic(cause)          => Abort.panic(cause)
        case Result.Success((path, data)) =>
          store.withStoreLock(LockMode.Exclusive) {
            store.ensureOpen.map { _ =>
              readExistingSnapshot(path).map {
                case Maybe.Present(existing) if existing.streamId != snapshot.streamId =>
                  Abort.fail(
                    EventStoreError.StorageError(
                      s"snapshot SafeFileStem collision at '${path.value}': occupied by '${existing.streamId.value}', refusing overwrite for '${snapshot.streamId.value}'"
                    )
                  )
                case _ =>
                  Abort
                    .run[JsonlFsError](
                      store.fs.writeAtomic(path, data, store.config.syncPolicy)
                    )
                    .map {
                      case Result.Success(())  => ()
                      case Result.Failure(err) => Abort.fail(JsonlStore.fsErrorToStoreError(err))
                      case Result.Panic(cause) => Abort.panic(cause)
                    }
              }
            }
          }
    }
end JsonlSnapshotStore
