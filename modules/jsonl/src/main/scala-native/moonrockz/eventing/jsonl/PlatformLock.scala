package moonrockz.eventing.jsonl

import java.net.InetAddress
import java.nio.charset.StandardCharsets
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
import scala.scalanative.libc.errno as cErrno
import scala.scalanative.libc.stdio
import scala.scalanative.meta.LinktimeInfo
import scala.scalanative.posix.errno as posixErrno
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.fcntlOps.*
import scala.scalanative.posix.signal
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*
import scala.util.Try

private[jsonl] object PlatformLock:
  private val pollInterval: Duration = 5.millis
  private val sharedClaimSeq: JAtomicLong = new JAtomicLong(0L)

  private enum SlotState:
    case Pending
    case Releasing
    case Shared(fd: Int, sharedClaimPath: JPath, count: Int)
    case Exclusive(fd: Int)

  private enum AcquireAttempt:
    case ReusedShared
    case ClaimedPending
    case Busy

  private enum LockTryOutcome:
    case Acquired
    case Contended
    case Failed(error: JsonlFsError)

  private enum OpenLockOutcome:
    case Locked(fd: Int, sharedClaimPath: Option[JPath])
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

  private def isPidAlive(pid: Long): Boolean =
    if pid <= 0L || pid > Int.MaxValue.toLong then false
    else
      val rc = signal.kill(pid.toInt, 0)
      rc == 0 || cErrno.errno == posixErrno.EPERM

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

  private def openSentinelFd(sentinelStr: String): Result[Int, Int] =
    Zone.acquire { z =>
      given Zone = z
      val flags = fcntl.O_CREAT | fcntl.O_RDWR | fcntl.O_CLOEXEC
      val modeBits = 0x1a4.toUInt // 0644
      val fd = fcntl.open(toCString(sentinelStr), flags, modeBits)
      if fd < 0 then Result.fail(cErrno.errno)
      else Result.succeed(fd)
    }

  private def fcntlSetLk(fd: Int, lockType: Int): Result[Int, Unit] =
    Zone.acquire { z =>
      given Zone = z
      val fl = alloc[fcntl.flock]()
      fl.l_type = lockType
      fl.l_whence = stdio.SEEK_SET
      fl.l_start = 0.toSize
      fl.l_len = 0.toSize
      fl.l_pid = 0
      val rc = fcntl.fcntl(fd, fcntl.F_SETLK, fl)
      if rc < 0 then Result.fail(cErrno.errno)
      else Result.unit
    }

  private def writeMarkerToFd(fd: Int, content: String): Unit =
    val _ = unistd.ftruncate(fd, 0.toSize)
    val _ = unistd.lseek(fd, 0.toSize, stdio.SEEK_SET)
    if content.nonEmpty then
      val bytes = content.getBytes(StandardCharsets.UTF_8)
      Zone.acquire { z =>
        given Zone = z
        val buf = alloc[Byte](bytes.length)
        @tailrec
        def copyIdx(i: Int): Unit =
          if i < bytes.length then
            buf(i) = bytes(i)
            copyIdx(i + 1)
        copyIdx(0)
        val _ = unistd.write(fd, buf, bytes.length.toUSize)
      }

  private def writeSharedClaim(sentinelStr: String): Result[Throwable, JPath] =
    val pid = unistd.getpid()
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
      val _ = Files.move(
        tmpPath,
        claimPath,
        StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING
      )
      claimPath
    }.fold(
      ex =>
        val _ = Try(Files.deleteIfExists(tmpPath))
        Result.fail(ex)
      ,
      Result.succeed
    )

  private def closeFdQuietly(
      fd: Int,
      clearMarker: Boolean,
      sharedClaimPath: Option[JPath]
  ): Unit =
    sharedClaimPath.foreach { p =>
      val _ = Try(Files.deleteIfExists(p))
    }
    if clearMarker then writeMarkerToFd(fd, "")
    val _ = fcntlSetLk(fd, fcntl.F_UNLCK)
    val _ = unistd.close(fd)

  private def isContendedErrno(err: Int): Boolean =
    err == posixErrno.EAGAIN || err == posixErrno.EACCES

  private def releaseLocal(key: String, mode: LockMode): Unit < Sync =
    modifyRegistry[Maybe[(Int, Boolean, Option[JPath])]] { map =>
      map.get(key) match
        case Some(SlotState.Exclusive(fd)) if mode == LockMode.Exclusive =>
          (map.updated(key, SlotState.Releasing), Maybe.Present((fd, true, None)))
        case Some(SlotState.Shared(fd, claimPath, count)) if mode == LockMode.Shared =>
          if count <= 1 then
            (map.updated(key, SlotState.Releasing), Maybe.Present((fd, false, Some(claimPath))))
          else (map.updated(key, SlotState.Shared(fd, claimPath, count - 1)), Maybe.empty)
        case _ =>
          (map, Maybe.empty)
    }.map {
      case Maybe.Absent                                 => ()
      case Maybe.Present((fd, wasExclusive, claimPath)) =>
        Sync.defer {
          try closeFdQuietly(fd, clearMarker = wasExclusive, claimPath)
          finally removeRegistrySync(key)
        }
    }

  private def acquirePosix[A](
      hostFs: FileSystem.Write[Sync],
      canonicalBase: Path,
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      deadline: Clock.Deadline
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    val sentinelStr = s"${OsFileSystem.pathString(canonicalBase)}${OsFileSystem.lockSentinelSuffix}"
    val shared = mode == LockMode.Shared
    val lockType = mode match
      case LockMode.Shared    => fcntl.F_RDLCK
      case LockMode.Exclusive => fcntl.F_WRLCK

    def tryOnce: LockTryOutcome < Async =
      hasLiveNodeContender(hostFs, canonicalBase, mode).map { nodeContended =>
        if nodeContended then LockTryOutcome.Contended
        else
          modifyRegistry { map =>
            map.get(sentinelStr) match
              case None =>
                (map.updated(sentinelStr, SlotState.Pending), AcquireAttempt.ClaimedPending)
              case Some(SlotState.Shared(fd, claimPath, count)) if shared =>
                (
                  map.updated(sentinelStr, SlotState.Shared(fd, claimPath, count + 1)),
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
                  openSentinelFd(sentinelStr) match
                    case Result.Failure(openErr) =>
                      OpenLockOutcome.Failed(
                        JsonlFsError.IoFailure(
                          "withLock",
                          lockPath,
                          s"POSIX open('$sentinelStr') failed with errno $openErr"
                        )
                      )
                    case Result.Panic(ex) =>
                      OpenLockOutcome.Failed(
                        JsonlFsError.IoFailure(
                          "withLock",
                          lockPath,
                          s"POSIX open('$sentinelStr') failed: ${ex.getMessage}"
                        )
                      )
                    case Result.Success(fd) =>
                      fcntlSetLk(fd, lockType) match
                        case Result.Success(()) =>
                          if shared then
                            writeSharedClaim(sentinelStr) match
                              case Result.Success(claimPath) =>
                                OpenLockOutcome.Locked(fd, Option(claimPath))
                              case Result.Failure(ex) =>
                                closeFdQuietly(fd, clearMarker = false, sharedClaimPath = None)
                                OpenLockOutcome.Failed(
                                  JsonlFsError.IoFailure(
                                    "withLock",
                                    lockPath,
                                    s"failed to publish shared lock claim for '$sentinelStr': ${ex.getMessage}"
                                  )
                                )
                              case Result.Panic(ex) =>
                                closeFdQuietly(fd, clearMarker = false, sharedClaimPath = None)
                                OpenLockOutcome.Failed(
                                  JsonlFsError.IoFailure(
                                    "withLock",
                                    lockPath,
                                    s"failed to publish shared lock claim for '$sentinelStr': ${ex.getMessage}"
                                  )
                                )
                          else
                            val pid = unistd.getpid()
                            writeMarkerToFd(fd, s"${OsFileSystem.exclusiveMarkerPrefix}$pid\n")
                            OpenLockOutcome.Locked(fd, Option.empty[JPath])
                        case Result.Failure(lkErr) =>
                          val _ = unistd.close(fd)
                          if isContendedErrno(lkErr) then OpenLockOutcome.Contended
                          else
                            OpenLockOutcome.Failed(
                              JsonlFsError.IoFailure(
                                "withLock",
                                lockPath,
                                s"POSIX fcntl(F_SETLK) on '$sentinelStr' failed with errno $lkErr"
                              )
                            )
                        case Result.Panic(ex) =>
                          val _ = unistd.close(fd)
                          OpenLockOutcome.Failed(
                            JsonlFsError.IoFailure(
                              "withLock",
                              lockPath,
                              s"POSIX fcntl(F_SETLK) on '$sentinelStr' failed: ${ex.getMessage}"
                            )
                          )
                }
                .map {
                  case OpenLockOutcome.Contended =>
                    modifyRegistry(map => (map - sentinelStr, LockTryOutcome.Contended))
                  case OpenLockOutcome.Failed(err) =>
                    modifyRegistry(map => (map - sentinelStr, LockTryOutcome.Failed(err)))
                  case OpenLockOutcome.Locked(fd, claimPathOpt) =>
                    // Dekker re-check after publishing our lock + marker/shared claim to close cross-family TOCTOU.
                    Abort.run[Nothing](hasLiveNodeContender(hostFs, canonicalBase, mode)).map {
                      case Result.Success(false) =>
                        val installed = claimPathOpt match
                          case Some(claimPath) => SlotState.Shared(fd, claimPath, 1)
                          case None            => SlotState.Exclusive(fd)
                        modifyRegistry(map =>
                          (map.updated(sentinelStr, installed), LockTryOutcome.Acquired)
                        )
                      case Result.Success(true) =>
                        Sync
                          .defer {
                            try closeFdQuietly(fd, clearMarker = !shared, claimPathOpt)
                            finally removeRegistrySync(sentinelStr)
                          }
                          .map(_ => LockTryOutcome.Contended)
                      case Result.Panic(cause) =>
                        Sync
                          .defer {
                            try closeFdQuietly(fd, clearMarker = !shared, claimPathOpt)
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
                    "POSIX lock scope exited without executing body"
                  )
                )
            }
          }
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
    if !LinktimeInfo.isWindows then
      acquirePosix(hostFs, canonicalBase, lockPath, mode, timeout, deadline)(body)
    else
      val kyoMode = OsFileSystem.mapLockMode(mode)
      val lockWait: Path.LockWait =
        if timeout.millis == 0 then Path.LockWait.Immediate
        else Path.LockWait.Until(deadline)
      AtomicRef.init[Maybe[Result[JsonlFsError, A]]](Maybe.empty).map { capturedRef =>
        Abort
          .run[FileSystemException] {
            Scope.run {
              hostFs
                .lock(
                  canonicalBase,
                  kyoMode,
                  lockWait,
                  sentinelSuffix = OsFileSystem.lockSentinelSuffix
                )
                .map { _ =>
                  Abort.run[JsonlFsError](body).map { res =>
                    capturedRef.set(Maybe.Present(res))
                  }
                }
            }
          }
          .map { lockOutcome =>
            capturedRef.get.map {
              case Maybe.Present(Result.Failure(bodyErr)) => Abort.fail(bodyErr)
              case Maybe.Present(Result.Panic(cause))     => Abort.panic(cause)
              case Maybe.Present(Result.Success(value))   =>
                lockOutcome match
                  case Result.Success(())  => value
                  case Result.Failure(err) =>
                    Abort.fail(OsFileSystem.mapPlatformLockErr(lockPath, timeout, err))
                  case Result.Panic(cause) => Abort.panic(cause)
              case Maybe.Absent =>
                lockOutcome match
                  case Result.Failure(err) =>
                    Abort.fail(OsFileSystem.mapPlatformLockErr(lockPath, timeout, err))
                  case Result.Panic(cause) => Abort.panic(cause)
                  case Result.Success(())  =>
                    Abort.fail(
                      JsonlFsError.IoFailure(
                        "withLock",
                        lockPath,
                        "lock scope exited without executing body"
                      )
                    )
            }
          }
      }
end PlatformLock
