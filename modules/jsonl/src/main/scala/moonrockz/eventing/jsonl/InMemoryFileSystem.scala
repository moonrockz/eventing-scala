package moonrockz.eventing.jsonl

import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Closed
import kyo.Maybe
import kyo.Meter
import kyo.Result
import kyo.Sync
import scala.annotation.tailrec

/** Deterministic fiber-safe in-memory `JsonlFileSystem` implementation supporting fault injection
  * and operation inspection across JVM, Scala.js, and Scala Native.
  *
  * Holds an immutable filesystem snapshot in a Kyo `AtomicRef` (updated atomically via CAS) and
  * serializes `withLock` and `withInProcessGate` on a per-instance unscoped `kyo.Meter` mutex. Both
  * `Shared` and `Exclusive` locks acquire the same per-instance gate; forced lock timeout aborts
  * before running `body`.
  */
final class InMemoryFileSystem private (
    private val stateRef: AtomicRef[InMemoryFileSystem.State],
    private val gate: Meter
) extends JsonlFileSystem:
  import InMemoryFileSystem.*

  private def updateState(f: State => State): Unit < Sync =
    stateRef.updateAndGet(f).unit

  private def modifyState[B](f: State => (State, B)): B < Sync =
    def attempt: B < Sync =
      stateRef.get.map { current =>
        val (next, result) = f(current)
        stateRef.compareAndSet(current, next).map { swapped =>
          if swapped then result
          else attempt
        }
      }
    attempt

  private def runOnGate[A](
      path: FsPath,
      operation: String
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    Abort.run[Closed](gate.run(body)).map {
      case Result.Success(value)  => value
      case Result.Failure(closed) =>
        Abort.fail(
          JsonlFsError.IoFailure(
            operation,
            path,
            s"in-memory filesystem gate closed unexpectedly: $closed"
          )
        )
      case Result.Panic(err) => Abort.panic(err)
    }

  override def mkdirAll(dir: FsPath): Unit < (Async & Abort[JsonlFsError]) =
    updateState(state => state.copy(dirs = state.dirs ++ parentDirs(dir.value)))

  override def fileStat(path: FsPath): Maybe[FileStat] < (Async & Abort[JsonlFsError]) =
    stateRef.get.map { state =>
      state.files.get(path.value) match
        case None        => Maybe.empty
        case Some(entry) =>
          val sizeOffset = ByteOffset.parse(entry.effectiveSize).getOrElse(ByteOffset.zero)
          Maybe.Present(
            FileStat(
              size = sizeOffset,
              identity = Maybe.Present(entry.generation.toString),
              lastModifiedMs = Maybe.empty
            )
          )
    }

  override def readRange(
      path: FsPath,
      offset: ByteOffset,
      length: Maybe[ByteLength]
  ): Chunk[Byte] < (Async & Abort[JsonlFsError]) =
    modifyState[Result[JsonlFsError, Chunk[Byte]]] { state =>
      val next = state.copy(readRangeCalls = state.readRangeCalls + 1)
      val outcome: Result[JsonlFsError, Chunk[Byte]] =
        state.files.get(path.value) match
          case None        => Result.fail(JsonlFsError.NotFound(path))
          case Some(entry) =>
            val total = entry.effectiveSize
            val start = offset.value
            if start > total then
              Result.fail(
                JsonlFsError.IoFailure(
                  "readRange",
                  path,
                  s"offset $start exceeds file size $total"
                )
              )
            else if start == total then Result.succeed(Chunk.empty)
            else
              val remaining = total - start
              length match
                case Maybe.Absent =>
                  if remaining > Int.MaxValue.toLong then
                    Result.fail(
                      JsonlFsError.IoFailure(
                        "readRange",
                        path,
                        s"unbounded range ($remaining bytes) exceeds maximum Chunk size"
                      )
                    )
                  else if total > entry.bytes.size.toLong then
                    Result.fail(
                      JsonlFsError.IoFailure(
                        "readRange",
                        path,
                        s"synthetic file read out of backing buffer bounds ($start..<$total)"
                      )
                    )
                  else Result.succeed(entry.bytes.slice(start.toInt, total.toInt))
                case Maybe.Present(reqLen) =>
                  val want = reqLen.value.toLong
                  val takeCount = if want < remaining then want else remaining
                  if start + takeCount > entry.bytes.size.toLong then
                    Result.fail(
                      JsonlFsError.IoFailure(
                        "readRange",
                        path,
                        s"synthetic file read out of backing buffer bounds ($start..+$takeCount)"
                      )
                    )
                  else Result.succeed(entry.bytes.slice(start.toInt, (start + takeCount).toInt))
      (next, outcome)
    }.map(res => Abort.get(res))

  override def appendBytes(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    val _ = sync
    modifyState[Result[JsonlFsError, Unit]] { st =>
      st.nextAppendFailure match
        case Maybe.Present(fault) =>
          val nextSt =
            if fault.writeBytesBeforeFailure then
              val existing = st.files.get(path.value)
              val nextBytes = existing match
                case Some(e) => e.bytes ++ fault.bytesToWrite.getOrElse(data)
                case None    => fault.bytesToWrite.getOrElse(data)
              val gen = existing.map(_.generation).getOrElse(st.nextGeneration)
              val nextGen =
                if existing.isDefined then st.nextGeneration else st.nextGeneration + 1L
              val parent = parentOf(path.value)
              st.copy(
                dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
                files = st.files.updated(path.value, FileEntry(nextBytes, gen, Maybe.empty)),
                nextGeneration = nextGen,
                nextAppendFailure = Maybe.empty
              )
            else st.copy(nextAppendFailure = Maybe.empty)
          (nextSt, Result.fail(JsonlFsError.IoFailure("appendBytes", path, fault.reason)))
        case Maybe.Absent =>
          val existing = st.files.get(path.value)
          val nextBytes = existing match
            case Some(e) => e.bytes ++ data
            case None    => data
          val gen = existing.map(_.generation).getOrElse(st.nextGeneration)
          val nextGen = if existing.isDefined then st.nextGeneration else st.nextGeneration + 1L
          val parent = parentOf(path.value)
          val nextSt = st.copy(
            dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
            files = st.files.updated(path.value, FileEntry(nextBytes, gen, Maybe.empty)),
            nextGeneration = nextGen
          )
          (nextSt, Result.unit)
    }.map(res => Abort.get(res))

  override def repairPrefix(
      path: FsPath,
      validLength: ByteOffset,
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    val _ = sync
    modifyState[Result[JsonlFsError, Unit]] { st =>
      st.files.get(path.value) match
        case None        => (st, Result.fail(JsonlFsError.NotFound(path)))
        case Some(entry) =>
          val keep = validLength.value
          if keep > entry.effectiveSize then
            (
              st,
              Result.fail(
                JsonlFsError.IoFailure(
                  "repairPrefix",
                  path,
                  s"validLength $keep exceeds file size ${entry.effectiveSize}"
                )
              )
            )
          else if keep > entry.bytes.size.toLong then
            (
              st,
              Result.fail(
                JsonlFsError.IoFailure(
                  "repairPrefix",
                  path,
                  s"validLength $keep exceeds synthetic backing buffer size ${entry.bytes.size}"
                )
              )
            )
          else
            st.failRepairOnCall match
              case Maybe.Present(targetCall) if st.repairCalls + 1 == targetCall =>
                (
                  st.copy(repairCalls = st.repairCalls + 1),
                  Result.fail(
                    JsonlFsError.IoFailure(
                      "repairPrefix",
                      path,
                      s"injected repair failure on repair call $targetCall"
                    )
                  )
                )
              case _ =>
                val trimmed = entry.bytes.slice(0, keep.toInt)
                val nextSt = st.copy(
                  files = st.files.updated(
                    path.value,
                    FileEntry(trimmed, st.nextGeneration, Maybe.empty)
                  ),
                  nextGeneration = st.nextGeneration + 1L,
                  repairCalls = st.repairCalls + 1
                )
                (nextSt, Result.unit)
    }.map(res => Abort.get(res))

  override def writeAtomic(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    val _ = sync
    updateState { st =>
      val parent = parentOf(path.value)
      st.copy(
        dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
        files = st.files.updated(path.value, FileEntry(data, st.nextGeneration, Maybe.empty)),
        nextGeneration = st.nextGeneration + 1L
      )
    }

  override def listFiles(dir: FsPath): Chunk[String] < (Async & Abort[JsonlFsError]) =
    stateRef.get.map { state =>
      val normalized = dir.value
      if !state.dirs.contains(normalized) then Chunk.empty
      else
        val prefix = if normalized == "/" then "/" else s"$normalized/"
        val prefixLen = prefix.length
        val names = state.files.keysIterator
          .filter(_.startsWith(prefix))
          .map(_.substring(prefixLen))
          .filter(rest => rest.nonEmpty && !rest.contains('/') && !rest.startsWith("."))
          .toVector
          .sorted
        Chunk.from(names)
    }

  override def withLock[A](
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      staleTtl: StaleLockTtl
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    val _ = (mode, staleTtl)
    stateRef.get.map { state =>
      if state.forceLockTimeout then Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
      else
        runOnGate(lockPath, "withLock") {
          Abort.run[JsonlFsError](body).map { bodyResult =>
            modifyState { postState =>
              (
                postState.copy(nextLockReleaseFailure = Maybe.empty),
                postState.nextLockReleaseFailure
              )
            }.map { releaseErr =>
              bodyResult match
                case Result.Success(v) =>
                  releaseErr match
                    case Maybe.Present(reason) =>
                      Abort.fail(JsonlFsError.IoFailure("unlock", lockPath, reason))
                    case Maybe.Absent => v
                case Result.Failure(err) => Abort.fail(err)
                case Result.Panic(err)   => Abort.panic(err)
            }
          }
        }
    }

  override def withInProcessGate[A](
      body: => A < (Async & Abort[JsonlFsError])
  ): A < (Async & Abort[JsonlFsError]) =
    modifyState { st =>
      (st.copy(nextInProcessGateFailure = Maybe.empty), st.nextInProcessGateFailure)
    }.map {
      case Maybe.Present(reason) =>
        Abort.fail(JsonlFsError.IoFailure("withInProcessGate", gatePath, reason))
      case Maybe.Absent =>
        runOnGate(gatePath, "withInProcessGate")(body)
    }

  // ---------------------------------------------------------------------------
  // Test inspection and deterministic fault-injection helpers
  // ---------------------------------------------------------------------------

  /** Enables or disables forced `LockTimeoutExceeded` on `withLock`. */
  def setForceLockTimeout(enabled: Boolean): Unit < Sync =
    updateState(_.copy(forceLockTimeout = enabled))

  /** Injects a one-shot `appendBytes` I/O failure (optionally writing partial or full bytes first).
    */
  def injectNextAppendFailure(
      reason: String,
      writeBytesBeforeFailure: Boolean = false,
      bytesToWrite: Maybe[Chunk[Byte]] = Maybe.empty
  ): Unit < Sync =
    updateState(
      _.copy(
        nextAppendFailure =
          Maybe.Present(AppendFault(reason, writeBytesBeforeFailure, bytesToWrite))
      )
    )

  /** Injects a `repairPrefix` I/O failure on the Nth 1-based repair call (`Maybe.empty` clears). */
  def setFailRepairOnCall(callNumber: Maybe[Int]): Unit < Sync =
    updateState(_.copy(failRepairOnCall = callNumber))

  /** Injects a one-shot lock release failure after `withLock`'s body completes. */
  def injectNextLockReleaseFailure(reason: String): Unit < Sync =
    updateState(_.copy(nextLockReleaseFailure = Maybe.Present(reason)))

  /** Injects a one-shot `withInProcessGate` failure (for testing close error handling). */
  def injectNextInProcessGateFailure(reason: String): Unit < Sync =
    updateState(_.copy(nextInProcessGateFailure = Maybe.Present(reason)))

  /** Directly writes raw bytes to `path` (bumping file `generation`), creating parent directories.
    */
  def injectRawFile(path: FsPath, data: Chunk[Byte]): Unit < Sync =
    updateState { st =>
      val parent = parentOf(path.value)
      st.copy(
        dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
        files = st.files.updated(path.value, FileEntry(data, st.nextGeneration, Maybe.empty)),
        nextGeneration = st.nextGeneration + 1L
      )
    }

  /** Injects a synthetic file reporting `reportedSize` (for testing 64-bit bounds without
    * allocating gigabytes of RAM).
    */
  def injectSyntheticLargeFile(
      path: FsPath,
      reportedSize: ByteOffset,
      prefixBytes: Chunk[Byte] = Chunk.empty
  ): Unit < Sync =
    updateState { st =>
      val parent = parentOf(path.value)
      st.copy(
        dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
        files = st.files.updated(
          path.value,
          FileEntry(prefixBytes, st.nextGeneration, Maybe.Present(reportedSize.value))
        ),
        nextGeneration = st.nextGeneration + 1L
      )
    }

  /** Replaces `path` in-place while intentionally preserving its `generation` (for testing
    * record-identity verification on equal-size in-place overwrites).
    */
  def injectRawFileKeepingIdentity(path: FsPath, data: Chunk[Byte]): Unit < Sync =
    updateState { st =>
      val gen = st.files.get(path.value).map(_.generation).getOrElse(st.nextGeneration)
      val nextGen =
        if st.files.contains(path.value) then st.nextGeneration else st.nextGeneration + 1L
      val parent = parentOf(path.value)
      st.copy(
        dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
        files = st.files.updated(path.value, FileEntry(data, gen, Maybe.empty)),
        nextGeneration = nextGen
      )
    }

  /** Directly removes a file from the in-memory filesystem. */
  def removeRawFile(path: FsPath): Unit < Sync =
    updateState(st => st.copy(files = st.files - path.value))

  /** Directly appends raw bytes to `path` (preserving its `generation`). */
  def injectRawAppend(path: FsPath, data: Chunk[Byte]): Unit < Sync =
    updateState { st =>
      val existing = st.files.get(path.value)
      val nextBytes = existing match
        case Some(e) => e.bytes ++ data
        case None    => data
      val gen = existing.map(_.generation).getOrElse(st.nextGeneration)
      val nextGen = if existing.isDefined then st.nextGeneration else st.nextGeneration + 1L
      val parent = parentOf(path.value)
      st.copy(
        dirs = if parent.nonEmpty then st.dirs ++ parentDirs(parent) else st.dirs,
        files = st.files.updated(path.value, FileEntry(nextBytes, gen, Maybe.empty)),
        nextGeneration = nextGen
      )
    }

  /** Returns the raw bytes currently stored at `path`, or `Maybe.Absent` if missing. */
  def rawFile(path: FsPath): Maybe[Chunk[Byte]] < Sync =
    stateRef.get.map(st => Maybe.fromOption(st.files.get(path.value).map(_.bytes)))

  /** Returns all normalized file paths currently stored, sorted lexicographically. */
  def allFilePaths: Chunk[String] < Sync =
    stateRef.get.map(st => Chunk.from(st.files.keys.toVector.sorted))

  /** Reports whether directory `dir` has been created. */
  def hasDir(dir: FsPath): Boolean < Sync =
    stateRef.get.map(_.dirs.contains(dir.value))

  /** Returns the cumulative number of `readRange` calls made against this instance. */
  def readRangeCalls: Int < Sync =
    stateRef.get.map(_.readRangeCalls)

  /** Returns the cumulative number of `repairPrefix` calls made against this instance. */
  def repairCalls: Int < Sync =
    stateRef.get.map(_.repairCalls)
end InMemoryFileSystem

object InMemoryFileSystem:
  private val gatePath: FsPath = FsPath.root.join("in-memory-gate").getOrElse(FsPath.root)

  private final case class FileEntry(
      bytes: Chunk[Byte],
      generation: Long,
      syntheticSize: Maybe[Long]
  ):
    def effectiveSize: Long = syntheticSize.getOrElse(bytes.size.toLong)

  private final case class AppendFault(
      reason: String,
      writeBytesBeforeFailure: Boolean,
      bytesToWrite: Maybe[Chunk[Byte]]
  )

  private final case class State(
      dirs: Set[String],
      files: Map[String, FileEntry],
      nextGeneration: Long,
      forceLockTimeout: Boolean,
      nextAppendFailure: Maybe[AppendFault],
      failRepairOnCall: Maybe[Int],
      nextLockReleaseFailure: Maybe[String],
      nextInProcessGateFailure: Maybe[String],
      readRangeCalls: Int,
      repairCalls: Int
  )

  private val emptyState: State = State(
    dirs = Set("/"),
    files = Map.empty,
    nextGeneration = 1L,
    forceLockTimeout = false,
    nextAppendFailure = Maybe.empty,
    failRepairOnCall = Maybe.empty,
    nextLockReleaseFailure = Maybe.empty,
    nextInProcessGateFailure = Maybe.empty,
    readRangeCalls = 0,
    repairCalls = 0
  )

  private def parentOf(path: String): String =
    val slash = path.lastIndexOf('/')
    if slash < 0 then ""
    else if slash == 0 then "/"
    else path.substring(0, slash)

  private def parentDirs(path: String): Set[String] =
    if path.isEmpty then Set.empty
    else
      @tailrec
      def loop(current: String, acc: Set[String]): Set[String] =
        if current.isEmpty then acc
        else if current == "/" then acc + "/"
        else loop(parentOf(current), acc + current)
      loop(path, Set.empty)

  /** Initializes a fresh empty `InMemoryFileSystem` under `Sync` (no `Scope` required). */
  def init: InMemoryFileSystem < Sync =
    for
      stateRef <- AtomicRef.init(emptyState)
      gate <- Meter.initMutexUnscoped
    yield new InMemoryFileSystem(stateRef, gate)
end InMemoryFileSystem
