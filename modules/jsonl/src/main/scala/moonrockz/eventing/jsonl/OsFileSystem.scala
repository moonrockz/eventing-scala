package moonrockz.eventing.jsonl

import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.atomic.AtomicLong as JAtomicLong
import kyo.<
import kyo.Abort
import kyo.Async
import kyo.AtomicBoolean
import kyo.AtomicLong
import kyo.AtomicRef
import kyo.Chunk
import kyo.Clock
import kyo.Closed
import kyo.Duration
import kyo.FileAlreadyExistsException
import kyo.FileLockException
import kyo.FileLockTimeoutException
import kyo.FileLockUnavailableException
import kyo.FileNotFoundException
import kyo.FileSystem
import kyo.FileSystemException
import kyo.Maybe
import kyo.Meter
import kyo.Path
import kyo.Result
import kyo.Scope
import kyo.Span
import kyo.Sync
import kyo.millis
import scala.annotation.tailrec

/** Cross-platform OS `JsonlFileSystem` implementation backed by `kyo-system`
  * (`kyo.FileSystem.host`) and an unscoped `kyo.Meter` Tier 1 gate across JVM, Scala.js (Node.js),
  * and Scala Native.
  *
  * Uses zero C stubs and zero custom JS FFI. Sibling temp files for `writeAtomic` and
  * `repairPrefix` are reserved exclusively with `WriteOpen.CreateNew`, channels are closed before
  * atomic `move(Replace.Existing, Atomicity.Required)`, and `Scope.ensure` removes any unrenamed
  * temp file on failure or interruption.
  */
final class OsFileSystem private (
    private val hostFs: FileSystem.Write[Sync],
    private val gate: Meter,
    private val tmpSeq: AtomicLong,
    private[jsonl] val instanceNonce: Long
) extends JsonlFileSystem:
  import OsFileSystem.*

  private def mapFsErr(
      operation: String,
      path: FsPath,
      err: FileSystemException
  ): JsonlFsError =
    err match
      case _: FileNotFoundException =>
        JsonlFsError.NotFound(path)
      case other =>
        JsonlFsError.IoFailure(operation, path, other.getMessage)

  private def liftFs[A, S](
      operation: String,
      path: FsPath
  )(effect: A < (S & Abort[FileSystemException])): A < (S & Abort[JsonlFsError]) =
    Abort.run[FileSystemException](effect).map {
      case Result.Success(v)   => v
      case Result.Failure(err) => Abort.fail(mapFsErr(operation, path, err))
      case Result.Panic(cause) => Abort.panic(cause)
    }

  private def applySync(
      channel: Path.WriteChannel[Sync],
      sync: SyncPolicy
  ): Unit < (Sync & Abort[FileSystemException]) =
    sync match
      case SyncPolicy.NoSync => ()
      case SyncPolicy.Data   => channel.sync(metadata = false)
      case SyncPolicy.Full   => channel.sync(metadata = true)

  private def writeAllChunks(
      channel: Path.WriteChannel[Sync],
      startPos: Long,
      data: Chunk[Byte]
  ): Unit < (Async & Abort[FileSystemException]) =
    val total = data.size
    def loop(offset: Int): Unit < (Async & Abort[FileSystemException]) =
      if offset >= total then ()
      else
        val chunkLen = math.min(ioChunkSize, total - offset)
        val slice = data.slice(offset, offset + chunkLen).toArray
        channel.writeAt(startPos + offset.toLong, Span.from(slice)).map { _ =>
          loop(offset + chunkLen)
        }
    loop(0)

  private def reserveSiblingTemp(
      targetPath: FsPath,
      kind: String,
      createdTmpRef: AtomicRef[Maybe[Path]]
  ): (Path, Path.WriteChannel[Sync]) < (Async & Scope & Abort[JsonlFsError]) =
    val maxRetries = 64
    def attempt(
        remaining: Int
    ): (Path, Path.WriteChannel[Sync]) < (Async & Scope & Abort[JsonlFsError]) =
      tmpSeq.incrementAndGet.map { seq =>
        val candidateRaw = s"${targetPath.value}.$kind.$instanceNonce.$seq.tmp"
        val candidatePath = Path(candidateRaw)
        Async
          .uninterruptible {
            Abort
              .run[FileSystemException](
                hostFs.openWriteChannel(candidatePath, FileSystem.WriteOpen.CreateNew)
              )
              .map {
                case Result.Success(ch) =>
                  createdTmpRef.set(Maybe.Present(candidatePath)).map(_ => Result.succeed(ch))
                case other => other
              }
          }
          .map {
            case Result.Success(ch) => (candidatePath, ch)
            case Result.Failure(_: FileAlreadyExistsException) if remaining > 0 =>
              attempt(remaining - 1)
            case Result.Failure(err) =>
              Abort.fail(mapFsErr(s"createTemp($kind)", targetPath, err))
            case Result.Panic(cause) => Abort.panic(cause)
          }
      }
    attempt(maxRetries)

  private def cleanupTemp(tmpPath: Path): Unit < Async =
    Async.uninterruptible {
      Abort.run[FileSystemException](hostFs.removeAll(tmpPath)).unit
    }

  override def mkdirAll(dir: FsPath): Unit < (Async & Abort[JsonlFsError]) =
    liftFs("mkdirAll", dir)(hostFs.mkDir(Path(dir.value)))

  override def fileStat(path: FsPath): Maybe[FileStat] < (Async & Abort[JsonlFsError]) =
    val kyoPath = Path(path.value)
    Abort.run[FileSystemException](hostFs.stat(kyoPath)).map {
      case Result.Failure(_: FileNotFoundException) => Maybe.empty
      case Result.Failure(err)                      => Abort.fail(mapFsErr("fileStat", path, err))
      case Result.Panic(cause)                      => Abort.panic(cause)
      case Result.Success(st)                       =>
        ByteOffset.parse(st.sizeBytes) match
          case Result.Failure(err)        => Abort.fail(err)
          case Result.Panic(cause)        => Abort.panic(cause)
          case Result.Success(sizeOffset) =>
            PlatformLock.fileIdentity(path).map { identityOpt =>
              Maybe.Present(
                FileStat(
                  size = sizeOffset,
                  identity = identityOpt,
                  lastModifiedMs = Maybe.Present(st.lastModifiedMs)
                )
              )
            }
    }

  override def readRange(
      path: FsPath,
      offset: ByteOffset,
      length: Maybe[ByteLength]
  ): Chunk[Byte] < (Async & Abort[JsonlFsError]) =
    Scope.run {
      liftFs("readRange", path)(hostFs.openReadChannel(Path(path.value))).map { ch =>
        liftFs("readRange", path)(ch.size).map { total =>
          val start = offset.value
          if start > total then
            Abort.fail(
              JsonlFsError.IoFailure("readRange", path, s"offset $start exceeds file size $total")
            )
          else if start == total then Chunk.empty
          else
            val available = total - start
            val wantLongRes: Result[JsonlFsError, Long] = length match
              case Maybe.Absent =>
                if available > Int.MaxValue.toLong then
                  Result.fail(
                    JsonlFsError.IoFailure(
                      "readRange",
                      path,
                      s"unbounded range ($available bytes) exceeds maximum Chunk size"
                    )
                  )
                else Result.succeed(available)
              case Maybe.Present(reqLen) =>
                Result.succeed(math.min(reqLen.value.toLong, available))

            wantLongRes match
              case Result.Failure(err)      => Abort.fail(err)
              case Result.Panic(cause)      => Abort.panic(cause)
              case Result.Success(wantLong) =>
                val wantInt = wantLong.toInt
                def readLoop(
                    pos: Long,
                    remaining: Int,
                    acc: Vector[Byte]
                ): Chunk[Byte] < (Async & Abort[JsonlFsError]) =
                  if remaining <= 0 then Chunk.from(acc)
                  else
                    val chunkLen = math.min(ioChunkSize, remaining)
                    liftFs("readRange", path)(ch.readAt(pos, chunkLen)).map { span =>
                      val got = span.size
                      if got == 0 then Chunk.from(acc)
                      else
                        val bytes = Array.tabulate(got)(i => span(i))
                        readLoop(pos + got.toLong, remaining - got, acc ++ bytes)
                    }
                readLoop(start, wantInt, Vector.empty)
        }
      }
    }

  override def appendBytes(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    Scope.run {
      liftFs("appendBytes", path) {
        hostFs
          .openReadWriteChannel(Path(path.value), FileSystem.WriteOpen.Create)
          .map { ch =>
            ch.size.map { eof =>
              writeAllChunks(ch, eof, data).map { _ =>
                applySync(ch, sync)
              }
            }
          }
      }
    }

  override def repairPrefix(
      path: FsPath,
      validLength: ByteOffset,
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    val srcPath = Path(path.value)
    // Verify source exists and validLength <= source size before creating any temp file.
    liftFs("repairPrefix", path)(hostFs.stat(srcPath)).map { st =>
      val keep = validLength.value
      if keep > st.sizeBytes then
        Abort.fail(
          JsonlFsError.IoFailure(
            "repairPrefix",
            path,
            s"validLength $keep exceeds file size ${st.sizeBytes}"
          )
        )
      else
        Scope.run {
          AtomicBoolean.init(false).map { renamed =>
            // Reserve sibling temp with CreateNew in an inner Scope so BOTH channels close BEFORE move!
            AtomicRef.init[Maybe[Path]](Maybe.empty).map { createdTmpRef =>
              Scope
                .ensure {
                  renamed.get.map { wasRenamed =>
                    if wasRenamed then ()
                    else
                      createdTmpRef.get.map {
                        case Maybe.Present(tmpPath) => cleanupTemp(tmpPath)
                        case Maybe.Absent           => ()
                      }
                  }
                }
                .map { _ =>
                  Scope
                    .run {
                      reserveSiblingTemp(path, "recover", createdTmpRef).map { case (_, tmpCh) =>
                        liftFs("repairPrefix", path)(hostFs.openReadChannel(srcPath)).map { srcCh =>
                          def copyLoop(
                              copied: Long
                          ): Unit < (Async & Abort[JsonlFsError]) =
                            if copied >= keep then ()
                            else
                              val chunkLen = math.min(ioChunkSize.toLong, keep - copied).toInt
                              liftFs("repairPrefix", path)(srcCh.readAt(copied, chunkLen)).map {
                                span =>
                                  if span.size == 0 then
                                    Abort.fail(
                                      JsonlFsError.IoFailure(
                                        "repairPrefix",
                                        path,
                                        s"unexpected EOF after copying $copied of $keep bytes"
                                      )
                                    )
                                  else
                                    liftFs("repairPrefix", path)(tmpCh.writeAt(copied, span))
                                      .map { _ =>
                                        copyLoop(copied + span.size.toLong)
                                      }
                              }

                          copyLoop(0L).map { _ =>
                            liftFs("repairPrefix", path)(applySync(tmpCh, sync))
                          }
                        }
                      }
                    }
                    .map { _ =>
                      // Both srcCh and tmpCh are now closed; perform atomic replace.
                      createdTmpRef.get.map {
                        case Maybe.Absent =>
                          Abort.fail(
                            JsonlFsError.IoFailure(
                              "repairPrefix",
                              path,
                              "internal error: temp file path missing before move"
                            )
                          )
                        case Maybe.Present(tmpPath) =>
                          liftFs("repairPrefix", path)(
                            hostFs.move(
                              tmpPath,
                              srcPath,
                              Path.MoveOptions(Path.Replace.Existing, Path.Atomicity.Required)
                            )
                          ).map(_ => renamed.set(true))
                      }
                    }
                }
            }
          }
        }
    }

  override def writeAtomic(
      path: FsPath,
      data: Chunk[Byte],
      sync: SyncPolicy
  ): Unit < (Async & Abort[JsonlFsError]) =
    val dstPath = Path(path.value)
    Scope.run {
      AtomicBoolean.init(false).map { renamed =>
        AtomicRef.init[Maybe[Path]](Maybe.empty).map { createdTmpRef =>
          Scope
            .ensure {
              renamed.get.map { wasRenamed =>
                if wasRenamed then ()
                else
                  createdTmpRef.get.map {
                    case Maybe.Present(tmpPath) => cleanupTemp(tmpPath)
                    case Maybe.Absent           => ()
                  }
              }
            }
            .map { _ =>
              Scope
                .run {
                  reserveSiblingTemp(path, "tmp", createdTmpRef).map { case (_, tmpCh) =>
                    liftFs("writeAtomic", path) {
                      writeAllChunks(tmpCh, 0L, data).map(_ => applySync(tmpCh, sync))
                    }
                  }
                }
                .map { _ =>
                  createdTmpRef.get.map {
                    case Maybe.Absent =>
                      Abort.fail(
                        JsonlFsError.IoFailure(
                          "writeAtomic",
                          path,
                          "internal error: temp file path missing before move"
                        )
                      )
                    case Maybe.Present(tmpPath) =>
                      liftFs("writeAtomic", path)(
                        hostFs.move(
                          tmpPath,
                          dstPath,
                          Path.MoveOptions(Path.Replace.Existing, Path.Atomicity.Required)
                        )
                      ).map(_ => renamed.set(true))
                  }
                }
            }
        }
      }
    }

  override def listFiles(dir: FsPath): Chunk[String] < (Async & Abort[JsonlFsError]) =
    Abort.run[FileSystemException](hostFs.list(Path(dir.value))).map {
      case Result.Failure(_: FileNotFoundException) => Chunk.empty
      case Result.Failure(err)                      => Abort.fail(mapFsErr("listFiles", dir, err))
      case Result.Panic(cause)                      => Abort.panic(cause)
      case Result.Success(entries)                  =>
        val names = entries
          .map(p => extractBasename(p))
          .filter(name => name.nonEmpty && !name.startsWith("."))
          .toVector
          .sorted
        Chunk.from(names)
    }

  private def canonicalizeLockBase(
      lockPath: FsPath
  ): Path < (Async & Abort[JsonlFsError]) =
    val normalized = lockPath.value
    val slash = normalized.lastIndexOf('/')
    val (parentRaw, rawFileName) =
      if slash < 0 then (".", normalized)
      else if slash == 0 then ("/", normalized.substring(1))
      else (normalized.substring(0, slash), normalized.substring(slash + 1))

    val lowerFileName = rawFileName.toLowerCase(Locale.ROOT)
    if rawFileName.isEmpty || lowerFileName == ".lock" then
      Abort.fail(JsonlFsError.InvalidPath(lockPath.value, "lock path must name a file"))
    else
      // Normalize lock basename case-insensitively when matching store.lock so APFS/NTFS
      // aliases like <root>/STORE.lock and <root>/store.lock resolve to the exact same base!
      val strippedBase =
        if lowerFileName.endsWith(".lock") && rawFileName.length > 5 then
          rawFileName.substring(0, rawFileName.length - 5)
        else rawFileName
      val canonicalBaseName = strippedBase.toLowerCase(Locale.ROOT)

      def joinParent(parent: String): Path =
        if parent == "/" then Path(s"/$canonicalBaseName")
        else if parent.endsWith("/") then Path(s"$parent$canonicalBaseName")
        else Path(s"$parent/$canonicalBaseName")

      val parentPath = Path(parentRaw)
      liftFs("withLock", lockPath)(hostFs.mkDir(parentPath)).map { _ =>
        Abort.run[FileSystemException](hostFs.realPathPrefix(parentPath)).map {
          case Result.Success(realParent) => joinParent(pathString(realParent))
          case Result.Failure(_)          => joinParent(parentRaw)
          case Result.Panic(cause)        => Abort.panic(cause)
        }
      }

  override def withLock[A](
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      staleTtl: StaleLockTtl
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    val _ = staleTtl
    for
      deadline <- Clock.deadline(timeout.millis.millis)
      canonicalBase <- canonicalizeLockBase(lockPath)
      result <- acquireTier1AndRun(canonicalBase, lockPath, mode, timeout, deadline)(body)
    yield result

  private def acquireTier1AndRun[A](
      canonicalBase: Path,
      lockPath: FsPath,
      mode: LockMode,
      timeout: LockTimeout,
      deadline: Clock.Deadline
  )(body: => A < (Async & Abort[JsonlFsError])): A < (Async & Abort[JsonlFsError]) =
    def runTier2(waitedInTier1: Boolean): A < (Async & Abort[JsonlFsError]) =
      if waitedInTier1 && timeout.millis > 0 then
        deadline.isOverdue.map { overdue =>
          if overdue then Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
          else PlatformLock.acquire(hostFs, canonicalBase, lockPath, mode, timeout, deadline)(body)
        }
      else PlatformLock.acquire(hostFs, canonicalBase, lockPath, mode, timeout, deadline)(body)

    if timeout.millis == 0 then
      Abort.run[Closed](gate.tryRun(runTier2(waitedInTier1 = false))).map {
        case Result.Success(Maybe.Present(value)) => value
        case Result.Success(Maybe.Absent)         =>
          Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
        case Result.Failure(closed) =>
          Abort.fail(
            JsonlFsError.IoFailure("withLock", lockPath, s"in-process gate closed: $closed")
          )
        case Result.Panic(cause) => Abort.panic(cause)
      }
    else
      def pollLoop(waited: Boolean): A < (Async & Abort[JsonlFsError]) =
        Abort.run[Closed](gate.tryRun(runTier2(waitedInTier1 = waited))).map {
          case Result.Success(Maybe.Present(value)) => value
          case Result.Success(Maybe.Absent)         =>
            deadline.timeLeft.map { remaining =>
              if remaining <= Duration.Zero then
                Abort.fail(JsonlFsError.LockTimeoutExceeded(lockPath, timeout))
              else
                val sleepDur =
                  if remaining < tier1PollInterval then remaining else tier1PollInterval
                Async.sleep(sleepDur).map(_ => pollLoop(waited = true))
            }
          case Result.Failure(closed) =>
            Abort.fail(
              JsonlFsError.IoFailure("withLock", lockPath, s"in-process gate closed: $closed")
            )
          case Result.Panic(cause) => Abort.panic(cause)
        }
      pollLoop(waited = false)

  override def withInProcessGate[A](
      body: => A < (Async & Abort[JsonlFsError])
  ): A < (Async & Abort[JsonlFsError]) =
    Abort.run[Closed](gate.run(body)).map {
      case Result.Success(v)      => v
      case Result.Failure(closed) =>
        Abort.fail(
          JsonlFsError.IoFailure(
            "withInProcessGate",
            FsPath.root,
            s"in-process gate closed unexpectedly: $closed"
          )
        )
      case Result.Panic(cause) => Abort.panic(cause)
    }
end OsFileSystem

object OsFileSystem:
  /** Chunk size in bytes (64 KiB) used for `readRange`, `appendBytes`, `writeAtomic`, and streaming
    * `repairPrefix`.
    */
  val ioChunkSize: Int = 65_536

  private val tier1PollInterval: Duration = 2.millis
  private val nonceCounter: Long = 0x517cc1b727220a95L
  private val instanceSeq: JAtomicLong = new JAtomicLong(0L)

  private[jsonl] enum NodeLockClaim:
    case KyoRc7(host: String, pid: Long, token: String)
    case LegacyJson(pid: Long)
    case Unknown

  private[jsonl] val lockSentinelSuffix: String = ".lock"
  private[jsonl] val exclusiveMarkerPrefix: String = "exclusive:"

  private[jsonl] def pathString(path: Path): String =
    path.toString

  private[jsonl] def spanToChunk(span: Span[Byte]): Chunk[Byte] =
    if span.isEmpty then Chunk.empty
    else Chunk.from(Array.tabulate(span.size)(i => span(i)))

  private[jsonl] def extractBasename(path: Path): String =
    val parts = path.parts
    if parts.isEmpty then ""
    else parts(parts.size - 1)

  private[jsonl] def mapLockMode(mode: LockMode): Path.LockMode =
    mode match
      case LockMode.Shared    => Path.LockMode.Shared
      case LockMode.Exclusive => Path.LockMode.Exclusive

  private[jsonl] def parseExclusiveMarkerPid(bytes: Chunk[Byte]): Maybe[Long] =
    if bytes.isEmpty then Maybe.empty
    else
      val text = new String(bytes.toArray, StandardCharsets.UTF_8).trim
      if !text.startsWith(exclusiveMarkerPrefix) then Maybe.empty
      else
        val pidStr = text.substring(exclusiveMarkerPrefix.length).trim
        parsePositiveLong(pidStr)

  private[jsonl] def parseNodeLockClaim(bytes: Chunk[Byte]): NodeLockClaim =
    if bytes.isEmpty then NodeLockClaim.Unknown
    else
      val text = new String(bytes.toArray, StandardCharsets.UTF_8)
      // Kyo RC7 NodePathLock Owner.render writes 3 newline-separated lines:
      // `<hostname>\n<pid>\n<hexToken>` (with optional trailing newline).
      val stripped =
        if text.endsWith("\r\n") then text.substring(0, text.length - 2)
        else if text.endsWith("\n") then text.substring(0, text.length - 1)
        else text
      val lines = stripped.split("\n", -1).map(l => if l.endsWith("\r") then l.dropRight(1) else l)
      val kyoClaimOpt: Maybe[NodeLockClaim] =
        if lines.length == 3 && lines(0).nonEmpty && lines(2).nonEmpty then
          parsePositiveLong(lines(1)).map(pid => NodeLockClaim.KyoRc7(lines(0), pid, lines(2)))
        else Maybe.empty

      kyoClaimOpt match
        case Maybe.Present(claim) => claim
        case Maybe.Absent         =>
          // Legacy MoonBit JSON (`{"pid":<n>,...}`) or `pid=<n>` claim formats.
          val pidKeyIdx =
            val eqIdx = text.indexOf("pid=")
            if eqIdx >= 0 then eqIdx + 4
            else
              val jsonIdx = text.indexOf("\"pid\"")
              if jsonIdx >= 0 then
                val colon = text.indexOf(':', jsonIdx + 5)
                if colon >= 0 then colon + 1 else -1
              else -1
          if pidKeyIdx < 0 then NodeLockClaim.Unknown
          else
            @tailrec
            def skipWs(i: Int): Int =
              if i < text.length && (text.charAt(i) == ' ' || text.charAt(i) == '\t') then
                skipWs(i + 1)
              else i
            val start = skipWs(pidKeyIdx)
            @tailrec
            def scanDigits(i: Int): Int =
              if i < text.length && text.charAt(i) >= '0' && text.charAt(i) <= '9' then
                scanDigits(i + 1)
              else i
            val end = scanDigits(start)
            if end <= start then NodeLockClaim.Unknown
            else
              parsePositiveLong(text.substring(start, end)) match
                case Maybe.Present(pid) => NodeLockClaim.LegacyJson(pid)
                case Maybe.Absent       => NodeLockClaim.Unknown

  private def parsePositiveLong(raw: String): Maybe[Long] =
    if raw.isEmpty then Maybe.empty
    else
      @tailrec
      def loop(i: Int, acc: Long): Maybe[Long] =
        if i >= raw.length then if acc > 0L then Maybe.Present(acc) else Maybe.empty
        else
          val ch = raw.charAt(i)
          if ch < '0' || ch > '9' then Maybe.empty
          else
            val digit = (ch - '0').toLong
            if acc > (Long.MaxValue - digit) / 10L then Maybe.empty
            else loop(i + 1, acc * 10L + digit)
      loop(0, 0L)

  private[jsonl] def mapPlatformLockErr(
      lockPath: FsPath,
      timeout: LockTimeout,
      err: FileSystemException
  ): JsonlFsError =
    err match
      case _: FileLockTimeoutException | _: FileLockUnavailableException =>
        JsonlFsError.LockTimeoutExceeded(lockPath, timeout)
      case _: FileLockException =>
        JsonlFsError.IoFailure("withLock", lockPath, err.getMessage)
      case other =>
        JsonlFsError.IoFailure("withLock", lockPath, other.getMessage)

  /** Initializes an `OsFileSystem` backed by `kyo.FileSystem.host` under `Sync`. */
  def init: OsFileSystem < Sync =
    initWith(FileSystem.host)

  private[jsonl] def initWith(
      hostFs: FileSystem.Write[Sync]
  ): OsFileSystem < Sync =
    for
      gate <- Meter.initMutexUnscoped
      tmpSeq <- AtomicLong.init(0L)
      nowMs <- Clock.now.map(_.toJava.toEpochMilli)
    yield
      val inst = instanceSeq.incrementAndGet()
      val nonce = ((nowMs ^ nonceCounter) + inst * 0x9e3779b97f4a7c15L) & Long.MaxValue
      new OsFileSystem(hostFs, gate, tmpSeq, nonce)
end OsFileSystem
