package moonrockz.eventing.sqlite

import kyo.Chunk
import kyo.Result
import kyo.ffi.FfiLoadError
import scala.annotation.tailrec
import scala.scalajs.js
import scala.scalajs.js.typedarray.Uint8Array

/** Scala.js (Node.js) read-only file helper for `SqliteHeaderGuard` and FFI error classification.
  */
private[sqlite] object PlatformSqliteFiles:
  enum FileRead:
    case Missing
    case NotRegular
    case Regular(totalSize: Long, bytes: Chunk[Byte])
  end FileRead

  @js.native
  private trait NodeFsStat extends js.Object:
    def isFile(): Boolean = js.native
    def size: Double = js.native

  @js.native
  private trait NodeFsModule extends js.Object:
    def realpathSync(path: String): String = js.native
    def statSync(path: String): NodeFsStat = js.native
    def openSync(path: String, flags: String): Int = js.native
    def readSync(fd: Int, buffer: Uint8Array, offset: Int, length: Int, position: Int): Int =
      js.native
    def closeSync(fd: Int): Unit = js.native
    def readFileSync(path: String): Uint8Array = js.native

  @js.native
  @js.annotation.JSGlobal("require")
  private def nodeRequire(moduleName: String): NodeFsModule = js.native

  private def loadNodeFs(): Result[SqliteOpenError, NodeFsModule] =
    val hasRequire = js.typeOf(js.Dynamic.global.require) == "function"
    val hasProcess = js.typeOf(js.Dynamic.global.process) != "undefined"
    if !hasRequire || !hasProcess then
      Result.fail(
        SqliteOpenError.UnsupportedTargetStorage(
          target = "js",
          reason = "Node.js filesystem module 'fs' is unavailable in this JavaScript runtime"
        )
      )
    else
      try Result.succeed(nodeRequire("node:fs"))
      catch
        case e: Throwable =>
          Result.fail(
            SqliteOpenError.UnsupportedTargetStorage(
              target = "js",
              reason =
                s"Node.js filesystem module 'fs' could not be loaded: ${Option(e.getMessage).getOrElse(e.toString)}"
            )
          )

  private def isEnoent(err: Throwable): Boolean =
    err match
      case js.JavaScriptException(obj: js.Object) if js.typeOf(obj) == "object" =>
        js.Object.entries(obj).exists(entry => entry._1 == "code" && entry._2 == "ENOENT")
      case _ =>
        Option(err.getMessage).exists(_.contains("ENOENT"))

  def resolveRealPath(path: String): Result[SqliteOpenError, Option[String]] =
    loadNodeFs().flatMap { fs =>
      try Result.succeed(Some(fs.realpathSync(path)))
      catch
        case e: Throwable if isEnoent(e) => Result.succeed(None)
        case e: Throwable                =>
          Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))
    }

  def readPrefix(path: String, maxBytes: Int): Result[SqliteOpenError, FileRead] =
    loadNodeFs().flatMap { fs =>
      try
        val stat = fs.statSync(path)
        if !stat.isFile() then Result.succeed(FileRead.NotRegular)
        else
          val totalSize = stat.size.toLong
          val toRead = math.min(totalSize, maxBytes.toLong).toInt
          if toRead <= 0 then Result.succeed(FileRead.Regular(totalSize, Chunk.empty))
          else
            val fd = fs.openSync(path, "r")
            try
              val buf = new Uint8Array(toRead)
              val bytesRead = fs.readSync(fd, buf, 0, toRead, 0)
              Result.succeed(FileRead.Regular(totalSize, uint8ArrayToChunk(buf, bytesRead)))
            finally fs.closeSync(fd)
      catch
        case e: Throwable if isEnoent(e) => Result.succeed(FileRead.Missing)
        case e: Throwable                =>
          Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))
    }

  def readAll(path: String): Result[SqliteOpenError, FileRead] =
    loadNodeFs().flatMap { fs =>
      try
        val stat = fs.statSync(path)
        if !stat.isFile() then Result.succeed(FileRead.NotRegular)
        else
          val totalSize = stat.size.toLong
          if totalSize > Int.MaxValue.toLong then
            Result.fail(
              SqliteOpenError.DriverError(
                s"SQLite companion file '$path' exceeds maximum preflight size"
              )
            )
          else
            val raw = fs.readFileSync(path)
            val arr = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
            Result.succeed(FileRead.Regular(totalSize, uint8ArrayToChunk(arr, arr.length)))
      catch
        case e: Throwable if isEnoent(e) => Result.succeed(FileRead.Missing)
        case e: Throwable                =>
          Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))
    }

  /** Maps `kyo.ffi.FfiLoadError.Unsupported` (e.g. browser runtime) to
    * `SqliteOpenError.UnsupportedTargetStorage("js", _)`.
    */
  def mapThrowable(err: Throwable): SqliteOpenError =
    err match
      case u: FfiLoadError.Unsupported =>
        SqliteOpenError.UnsupportedTargetStorage(
          target = "js",
          reason = Option(u.getMessage).getOrElse(u.toString)
        )
      case other =>
        SqliteOpenError.DriverError(Option(other.getMessage).getOrElse(other.toString))

  private def uint8ArrayToChunk(arr: Uint8Array, length: Int): Chunk[Byte] =
    val out = new Array[Byte](length)
    @tailrec
    def loop(i: Int): Unit =
      if i < length then
        out(i) = arr(i).toByte
        loop(i + 1)
    loop(0)
    Chunk.from(out)
end PlatformSqliteFiles
