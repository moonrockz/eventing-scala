package moonrockz.eventing.sqlite

import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Paths
import java.nio.file.attribute.BasicFileAttributes
import kyo.Chunk
import kyo.Result
import kyo.ffi.FfiLoadError
import scala.annotation.tailrec

/** Scala Native read-only file helper for `SqliteHeaderGuard` and FFI error classification. */
private[sqlite] object PlatformSqliteFiles:
  enum FileRead:
    case Missing
    case NotRegular
    case Regular(totalSize: Long, bytes: Chunk[Byte])
  end FileRead

  def resolveRealPath(path: String): Result[SqliteOpenError, Option[String]] =
    try
      val nioPath = Paths.get(path)
      if !Files.exists(nioPath, LinkOption.NOFOLLOW_LINKS) && !Files.exists(nioPath) then
        Result.succeed(None)
      else Result.succeed(Some(nioPath.toRealPath().toString))
    catch
      case _: NoSuchFileException  => Result.succeed(None)
      case e: InvalidPathException =>
        Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))
      case e: Throwable =>
        Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))

  def readPrefix(path: String, maxBytes: Int): Result[SqliteOpenError, FileRead] =
    try
      val nioPath = Paths.get(path)
      if !Files.exists(nioPath, LinkOption.NOFOLLOW_LINKS) && !Files.exists(nioPath) then
        Result.succeed(FileRead.Missing)
      else
        val attrs = Files.readAttributes(nioPath, classOf[BasicFileAttributes])
        if !attrs.isRegularFile then Result.succeed(FileRead.NotRegular)
        else
          val totalSize = attrs.size()
          val toRead = math.min(totalSize, maxBytes.toLong).toInt
          if toRead <= 0 then Result.succeed(FileRead.Regular(totalSize, Chunk.empty))
          else
            val in = Files.newInputStream(nioPath)
            try
              val buf = new Array[Byte](toRead)
              val read = readFully(in, buf, 0, toRead)
              val trimmed = if read == toRead then buf else java.util.Arrays.copyOf(buf, read)
              Result.succeed(FileRead.Regular(totalSize, Chunk.from(trimmed)))
            finally in.close()
    catch
      case _: NoSuchFileException  => Result.succeed(FileRead.Missing)
      case e: InvalidPathException =>
        Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))
      case e: Throwable =>
        Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))

  def readAll(path: String): Result[SqliteOpenError, FileRead] =
    try
      val nioPath = Paths.get(path)
      if !Files.exists(nioPath) then Result.succeed(FileRead.Missing)
      else
        val attrs = Files.readAttributes(nioPath, classOf[BasicFileAttributes])
        if !attrs.isRegularFile then Result.succeed(FileRead.NotRegular)
        else
          val totalSize = attrs.size()
          if totalSize > Int.MaxValue.toLong then
            Result.fail(
              SqliteOpenError.DriverError(
                s"SQLite companion file '$path' exceeds maximum preflight size"
              )
            )
          else
            val bytes = Files.readAllBytes(nioPath)
            Result.succeed(FileRead.Regular(totalSize, Chunk.from(bytes)))
    catch
      case _: NoSuchFileException => Result.succeed(FileRead.Missing)
      case e: Throwable           =>
        Result.fail(SqliteOpenError.DriverError(Option(e.getMessage).getOrElse(e.toString)))

  /** Maps FFI/target-unsupported throwables to `SqliteOpenError`. */
  def mapThrowable(err: Throwable): SqliteOpenError =
    err match
      case u: FfiLoadError.Unsupported =>
        SqliteOpenError.UnsupportedTargetStorage(
          target = "js",
          reason = Option(u.getMessage).getOrElse(u.toString)
        )
      case other =>
        SqliteOpenError.DriverError(Option(other.getMessage).getOrElse(other.toString))

  @tailrec
  private def readFully(
      in: java.io.InputStream,
      buf: Array[Byte],
      offset: Int,
      remaining: Int
  ): Int =
    if remaining <= 0 then offset
    else
      val n = in.read(buf, offset, remaining)
      if n < 0 then offset
      else readFully(in, buf, offset + n, remaining - n)
end PlatformSqliteFiles
