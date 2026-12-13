package moonrockz.eventing.jsonl

import kyo.<
import kyo.Abort
import kyo.Async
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
import scala.scalajs.js
import scala.util.Try

private[jsonl] object PlatformLock:
  private val crossFamilyPoll: Duration = 5.millis

  private enum RunOnceOutcome[+A]:
    case Completed(value: A)
    case Retry

  private[jsonl] lazy val localHostname: String =
    Try {
      val osMod = js.Dynamic.global.require("node:os")
      osMod.hostname().toString
    }.toOption.filter(_.nonEmpty).getOrElse("localhost")

  def fileIdentity(path: FsPath): Maybe[String] < Sync =
    Sync.defer {
      Try {
        val fsMod = js.Dynamic.global.require("node:fs")
        val st = fsMod.statSync(path.value)
        s"${st.dev}:${st.ino}"
      }.toOption match
        case Some(key) => Maybe.Present(key)
        case None      => Maybe.empty
    }

  private def isEpermError(exValue: Any): Boolean =
    exValue match
      case obj: js.Object if js.typeOf(obj) == "object" =>
        js.Object.entries(obj).exists(entry => entry._1 == "code" && entry._2 == "EPERM")
      case _ =>
        false

  private def isPidAlive(pid: Long): Boolean =
    if pid <= 0L || pid > Int.MaxValue.toLong then false
    else
      Try {
        js.Dynamic.global.process.kill(pid.toDouble, 0)
        true
      }.recover { case ex: js.JavaScriptException =>
        isEpermError(ex.exception)
      }.getOrElse(false)

  private def hasLivePosixExclusiveHolder(
      hostFs: FileSystem.Write[Sync],
      canonicalBase: Path
  ): Boolean < Async =
    val sentinelPath = Path(
      s"${OsFileSystem.pathString(canonicalBase)}${OsFileSystem.lockSentinelSuffix}"
    )
    Abort.run[FileSystemException](hostFs.readBytes(sentinelPath)).map {
      case Result.Success(raw) =>
        OsFileSystem.parseExclusiveMarkerPid(OsFileSystem.spanToChunk(raw)) match
          case Maybe.Present(pid) => isPidAlive(pid)
          case Maybe.Absent       => false
      case Result.Failure(_: FileNotFoundException) => false
      case Result.Failure(_)                        => false
      case Result.Panic(cause)                      => Abort.panic(cause)
    }

  def acquire[A](
      hostFs: FileSystem.Write[Sync],
      canonicalBase: Path,
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      deadline: Clock.Deadline
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    val kyoMode = OsFileSystem.mapLockMode(mode)

    def waitNoPosixContender: Unit < (Async & Abort[JsonlFsError]) =
      hasLivePosixExclusiveHolder(hostFs, canonicalBase).map { contended =>
        if !contended then ()
        else if timeout.millis == 0 then
          Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
        else
          deadline.timeLeft.map { remaining =>
            if remaining <= Duration.Zero then
              Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
            else
              val waitDur = if remaining < crossFamilyPoll then remaining else crossFamilyPoll
              Async.sleep(waitDur).map(_ => waitNoPosixContender)
          }
      }

    def runOnce: RunOnceOutcome[A] < (Async & Abort[JsonlFsError]) =
      val lockWait: Path.LockWait =
        if timeout.millis == 0 then Path.LockWait.Immediate
        else Path.LockWait.Until(deadline)

      AtomicRef.init[Maybe[Result[JsonlFsError, A]]](Maybe.empty).map { capturedRef =>
        AtomicRef.init[Boolean](false).map { retryFlag =>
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
                    // Dekker re-check after acquiring Node lockfile to close cross-family TOCTOU.
                    hasLivePosixExclusiveHolder(hostFs, canonicalBase).map { raced =>
                      if raced then retryFlag.set(true)
                      else
                        Abort.run[JsonlFsError](body).map { res =>
                          capturedRef.set(Maybe.Present(res))
                        }
                    }
                  }
              }
            }
            .map { lockOutcome =>
              retryFlag.get.map { shouldRetry =>
                if shouldRetry then RunOnceOutcome.Retry
                else
                  capturedRef.get.map {
                    case Maybe.Present(Result.Failure(bodyErr)) => Abort.fail(bodyErr)
                    case Maybe.Present(Result.Panic(cause))     => Abort.panic(cause)
                    case Maybe.Present(Result.Success(value))   =>
                      lockOutcome match
                        case Result.Success(())  => RunOnceOutcome.Completed(value)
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
        }
      }

    def attemptLoop: A < (Async & Abort[JsonlFsError]) =
      waitNoPosixContender.map { _ =>
        runOnce.map {
          case RunOnceOutcome.Completed(v) => v
          case RunOnceOutcome.Retry        =>
            if timeout.millis == 0 then
              Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
            else
              deadline.timeLeft.map { remaining =>
                if remaining <= Duration.Zero then
                  Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
                else
                  val waitDur = if remaining < crossFamilyPoll then remaining else crossFamilyPoll
                  Async.sleep(waitDur).map(_ => attemptLoop)
              }
        }
      }

    attemptLoop
end PlatformLock
