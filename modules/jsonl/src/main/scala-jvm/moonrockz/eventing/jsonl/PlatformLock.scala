package moonrockz.eventing.jsonl

import java.net.InetAddress
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.OverlappingFileLockException
import java.nio.charset.StandardCharsets
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path as JPath
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.atomic.AtomicLong as JAtomicLong
import java.util.concurrent.atomic.AtomicReference
import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicRef
import kyo.Clock
import kyo.Duration
import kyo.FileNotFoundException
import kyo.FileSystem
import kyo.FileSystemException
import kyo.Maybe
import kyo.Path
import kyo.Result
import kyo.Scope
import kyo.Sync
import kyo.millis
import scala.annotation.tailrec
import scala.util.Try

private[jsonl] object PlatformLock:
  private val pollInterval: Duration = 5.millis
  private val sharedClaimSeq: JAtomicLong = new JAtomicLong(0L)

  private enum SlotState:
    case Pending
    case Releasing
    case Shared(channel: FileChannel, lock: FileLock, sharedClaimPath: JPath, count: Int)
    case Exclusive(channel: FileChannel, lock: FileLock)

  private enum AcquireAttempt:
    case ReusedShared
    case ClaimedPending
    case Busy

  private enum LockTryOutcome:
    case Acquired
    case Contended
    case Failed(error: JsonlFsError)

  private enum OpenLockOutcome:
    case Locked(channel: FileChannel, lock: FileLock, sharedClaimPath: Option[JPath])
    case Contended
    case Failed(error: JsonlFsError)

  private val registryRef: AtomicReference[Map[String, SlotState]] =
    new AtomicReference(Map.empty)

  private def modifyRegistry[B](
      f: Map[String, SlotState] => (Map[String, SlotState], B)
  ): B < Sync =
    Sync.defer {
      @tailrec
      def loop(): B =
        val cur = registryRef.get()
        val (next, out) = f(cur)
        if registryRef.compareAndSet(cur, next) then out
        else loop()
      loop()
    }

  private def removeRegistrySync(key: String): Unit =
    @tailrec
    def loop(): Unit =
      val cur = registryRef.get()
      if !registryRef.compareAndSet(cur, cur - key) then loop()
    loop()

  private[jsonl] lazy val localHostname: String =
    Try(InetAddress.getLocalHost.getHostName).toOption
      .filter(_.nonEmpty)
      .getOrElse("localhost")

  def fileIdentity(path: FsPath): Maybe[String] < Sync =
    Sync.defer {
      Try {
        val attrs = Files.readAttributes(
          JPath.of(path.value),
          classOf[BasicFileAttributes]
        )
        Option(attrs.fileKey()).map(_.toString)
      }.toOption.flatten match
        case Some(key) => Maybe.Present(key)
        case None      => Maybe.empty
    }

  private def currentPid: Long = ProcessHandle.current().pid()

  private def isPidAlive(pid: Long): Boolean =
    if pid <= 0L then false
    else ProcessHandle.of(pid).map[Boolean](_.isAlive).orElse(false)

  private def isClaimAlive(claim: OsFileSystem.NodeLockClaim): Boolean =
    claim match
      case OsFileSystem.NodeLockClaim.KyoRc7(host, pid, _) =>
        if host.nonEmpty && host == localHostname then isPidAlive(pid)
        else true // conservative for foreign-host claims
      case OsFileSystem.NodeLockClaim.LegacyJson(pid) =>
        isPidAlive(pid)
      case OsFileSystem.NodeLockClaim.Unknown =>
        true

  private def hasLiveNodeContender(
      hostFs: FileSystem.Write[Sync],
      canonicalBase: Path,
      mode: LockMode
  ): Boolean < Async =
    val lockFilePrefix =
      s"${OsFileSystem.extractBasename(canonicalBase)}${OsFileSystem.lockSentinelSuffix}"
    val exclName = s"$lockFilePrefix.exclusive"
    val sharedPrefix = s"$lockFilePrefix.shared."
    val parentStr =
      val s = OsFileSystem.pathString(canonicalBase)
      val slash = s.lastIndexOf('/')
      if slash <= 0 then "/" else s.substring(0, slash)
    val parentPath = Path(parentStr)

    Abort.run[FileSystemException](hostFs.list(parentPath)).map {
      case Result.Success(entries) =>
        val candidates = entries.filter { p =>
          val name = OsFileSystem.extractBasename(p)
          name == exclName || (mode == LockMode.Exclusive && name.startsWith(sharedPrefix))
        }
        def checkIdx(i: Int): Boolean < Async =
          if i >= candidates.size then false
          else
            Abort.run[FileSystemException](hostFs.readBytes(candidates(i))).map {
              case Result.Success(raw) =>
                val claim = OsFileSystem.parseNodeLockClaim(OsFileSystem.spanToChunk(raw))
                if isClaimAlive(claim) then true
                else checkIdx(i + 1)
              case Result.Failure(_: FileNotFoundException) => checkIdx(i + 1)
              case Result.Failure(_)                        => checkIdx(i + 1)
              case Result.Panic(cause)                      => Abort.panic(cause)
            }
        checkIdx(0)
      case Result.Failure(_)   => false
      case Result.Panic(cause) => Abort.panic(cause)
    }

  private def writeMarkerToChannel(ch: FileChannel, content: String): Unit =
    val _ = ch.truncate(0L)
    if content.nonEmpty then
      val buf = ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8))
      val _ = ch.position(0L)
      @tailrec
      def drain(): Unit =
        if buf.hasRemaining then
          val _ = ch.write(buf)
          drain()
      drain()

  private def writeSharedClaim(sentinelStr: String): Result[Throwable, JPath] =
    val pid = currentPid
    val token = s"posix-$pid-${sharedClaimSeq.incrementAndGet()}"
    val claimPath = JPath.of(s"$sentinelStr.shared.$token")
    val sentinelPath = JPath.of(sentinelStr)
    val tmpName = s".${sentinelPath.getFileName.toString}.shared.tmp.$token"
    val tmpPath = Option(sentinelPath.getParent) match
      case Some(parent) => parent.resolve(tmpName)
      case None         => JPath.of(tmpName)
    val payload = s"$localHostname\n$pid\n$token".getBytes(StandardCharsets.UTF_8)
    Try {
      val _ = Files.write(
        tmpPath,
        payload,
        StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE
      )
      try
        val _ = Files.move(
          tmpPath,
          claimPath,
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING
        )
      catch
        case _: AtomicMoveNotSupportedException =>
          val _ = Files.move(tmpPath, claimPath, StandardCopyOption.REPLACE_EXISTING)
      claimPath
    }.fold(
      ex =>
        val _ = Try(Files.deleteIfExists(tmpPath))
        Result.fail(ex)
      ,
      Result.succeed
    )

  private def closeQuietly(
      ch: FileChannel,
      lock: FileLock,
      clearMarker: Boolean,
      sharedClaimPath: Option[JPath]
  ): Unit =
    sharedClaimPath.foreach { p =>
      val _ = Try(Files.deleteIfExists(p))
    }
    if clearMarker then
      val _ = Try(writeMarkerToChannel(ch, ""))
    val _ = Try(lock.release())
    val _ = Try(ch.close())

  private def releaseLocal(key: String, mode: LockMode): Unit < Sync =
    modifyRegistry[Maybe[(FileChannel, FileLock, Boolean, Option[JPath])]] { map =>
      map.get(key) match
        case Some(SlotState.Exclusive(ch, lock)) if mode == LockMode.Exclusive =>
          (map.updated(key, SlotState.Releasing), Maybe.Present((ch, lock, true, None)))
        case Some(SlotState.Shared(ch, lock, claimPath, count)) if mode == LockMode.Shared =>
          if count <= 1 then
            (
              map.updated(key, SlotState.Releasing),
              Maybe.Present((ch, lock, false, Some(claimPath)))
            )
          else
            (
              map.updated(key, SlotState.Shared(ch, lock, claimPath, count - 1)),
              Maybe.empty
            )
        case _ =>
          (map, Maybe.empty)
    }.map {
      case Maybe.Absent                                      => ()
      case Maybe.Present((ch, lock, clearMarker, claimPath)) =>
        Sync.defer {
          try closeQuietly(ch, lock, clearMarker, claimPath)
          finally removeRegistrySync(key)
        }
    }

  def acquire[A](
      hostFs: FileSystem.Write[Sync],
      canonicalBase: Path,
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      deadline: Clock.Deadline
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    val sentinelStr = s"${OsFileSystem.pathString(canonicalBase)}${OsFileSystem.lockSentinelSuffix}"
    val shared = mode == LockMode.Shared

    def tryOnce: LockTryOutcome < Async =
      hasLiveNodeContender(hostFs, canonicalBase, mode).map { nodeContended =>
        if nodeContended then LockTryOutcome.Contended
        else
          modifyRegistry { map =>
            map.get(sentinelStr) match
              case None =>
                (map.updated(sentinelStr, SlotState.Pending), AcquireAttempt.ClaimedPending)
              case Some(SlotState.Shared(ch, lock, claimPath, count)) if shared =>
                (
                  map.updated(sentinelStr, SlotState.Shared(ch, lock, claimPath, count + 1)),
                  AcquireAttempt.ReusedShared
                )
              case _ =>
                (map, AcquireAttempt.Busy)
          }.map {
            case AcquireAttempt.Busy           => LockTryOutcome.Contended
            case AcquireAttempt.ReusedShared   => LockTryOutcome.Acquired
            case AcquireAttempt.ClaimedPending =>
              Sync
                .defer {
                  Try {
                    val ch = FileChannel.open(
                      JPath.of(sentinelStr),
                      StandardOpenOption.CREATE,
                      StandardOpenOption.READ,
                      StandardOpenOption.WRITE
                    )
                    try
                      Option(ch.tryLock(0L, Long.MaxValue, shared)) match
                        case Some(lock) =>
                          if shared then
                            writeSharedClaim(sentinelStr) match
                              case Result.Success(claimPath) =>
                                OpenLockOutcome.Locked(ch, lock, Option(claimPath))
                              case Result.Failure(ex) =>
                                closeQuietly(ch, lock, clearMarker = false, sharedClaimPath = None)
                                OpenLockOutcome.Failed(
                                  JsonlFsError.IoFailure(
                                    "withLock",
                                    lockPath,
                                    s"failed to publish shared lock claim for '$sentinelStr': ${ex.getMessage}"
                                  )
                                )
                              case Result.Panic(ex) =>
                                closeQuietly(ch, lock, clearMarker = false, sharedClaimPath = None)
                                OpenLockOutcome.Failed(
                                  JsonlFsError.IoFailure(
                                    "withLock",
                                    lockPath,
                                    s"failed to publish shared lock claim for '$sentinelStr': ${ex.getMessage}"
                                  )
                                )
                          else
                            writeMarkerToChannel(
                              ch,
                              s"${OsFileSystem.exclusiveMarkerPrefix}$currentPid\n"
                            )
                            OpenLockOutcome.Locked(ch, lock, Option.empty[JPath])
                        case None =>
                          val _ = Try(ch.close())
                          OpenLockOutcome.Contended
                    catch
                      case _: OverlappingFileLockException =>
                        val _ = Try(ch.close())
                        OpenLockOutcome.Contended
                      case ex: Throwable =>
                        val _ = Try(ch.close())
                        OpenLockOutcome.Failed(
                          JsonlFsError.IoFailure(
                            "withLock",
                            lockPath,
                            s"NIO FileChannel.tryLock('$sentinelStr') failed: ${ex.getMessage}"
                          )
                        )
                  }.fold(
                    ex =>
                      OpenLockOutcome.Failed(
                        JsonlFsError.IoFailure(
                          "withLock",
                          lockPath,
                          s"NIO open('$sentinelStr') failed: ${ex.getMessage}"
                        )
                      ),
                    identity
                  )
                }
                .map {
                  case OpenLockOutcome.Contended =>
                    modifyRegistry(map => (map - sentinelStr, LockTryOutcome.Contended))
                  case OpenLockOutcome.Failed(err) =>
                    modifyRegistry(map => (map - sentinelStr, LockTryOutcome.Failed(err)))
                  case OpenLockOutcome.Locked(ch, lock, claimPathOpt) =>
                    // Dekker re-check after publishing our OS lock + marker/shared claim to close cross-family TOCTOU.
                    Abort.run[Nothing](hasLiveNodeContender(hostFs, canonicalBase, mode)).map {
                      case Result.Success(false) =>
                        val installed = claimPathOpt match
                          case Some(claimPath) => SlotState.Shared(ch, lock, claimPath, 1)
                          case None            => SlotState.Exclusive(ch, lock)
                        modifyRegistry(map =>
                          (map.updated(sentinelStr, installed), LockTryOutcome.Acquired)
                        )
                      case Result.Success(true) =>
                        Sync
                          .defer {
                            try closeQuietly(ch, lock, clearMarker = !shared, claimPathOpt)
                            finally removeRegistrySync(sentinelStr)
                          }
                          .map(_ => LockTryOutcome.Contended)
                      case Result.Panic(cause) =>
                        Sync
                          .defer {
                            try closeQuietly(ch, lock, clearMarker = !shared, claimPathOpt)
                            finally removeRegistrySync(sentinelStr)
                          }
                          .map(_ => Abort.panic(cause))
                    }
                }
          }
      }

    def retryLoop(acquiredFlag: AtomicBoolean): Unit < (Async & Abort[JsonlFsError]) =
      Async
        .uninterruptible {
          tryOnce.map {
            case LockTryOutcome.Acquired =>
              acquiredFlag.set(true).map(_ => LockTryOutcome.Acquired)
            case other => other
          }
        }
        .map {
          case LockTryOutcome.Acquired         => ()
          case LockTryOutcome.Failed(fatalErr) => Abort.fail(fatalErr)
          case LockTryOutcome.Contended        =>
            if timeout.millis == 0 then
              Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
            else
              deadline.timeLeft.map { remaining =>
                if remaining <= Duration.Zero then
                  Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
                else
                  val sleepDur = if remaining < pollInterval then remaining else pollInterval
                  Async.sleep(sleepDur).map(_ => retryLoop(acquiredFlag))
              }
        }

    AtomicBoolean.init(false).map { acquiredFlag =>
      AtomicRef.init[Maybe[Result[JsonlFsError, A]]](Maybe.empty).map { capturedRef =>
        Scope
          .run {
            Scope
              .ensure {
                Async.uninterruptible {
                  acquiredFlag.compareAndSet(true, false).map { shouldRelease =>
                    if shouldRelease then releaseLocal(sentinelStr, mode)
                    else ()
                  }
                }
              }
              .map { _ =>
                retryLoop(acquiredFlag).map { _ =>
                  Abort.run[JsonlFsError](body).map { res =>
                    capturedRef.set(Maybe.Present(res))
                  }
                }
              }
          }
          .map { _ =>
            capturedRef.get.map {
              case Maybe.Present(Result.Success(v))   => v
              case Maybe.Present(Result.Failure(err)) => Abort.fail(err)
              case Maybe.Present(Result.Panic(cause)) => Abort.panic(cause)
              case Maybe.Absent                       =>
                Abort.fail(
                  JsonlFsError.IoFailure(
                    "withLock",
                    lockPath,
                    "NIO lock scope exited without executing body"
                  )
                )
            }
          }
      }
    }
end PlatformLock
