package moonrockz.eventing.sqlite

import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import kyo.Chunk

private[sqlite] object SqliteTestFs:
  def createTempDir(prefix: String): String =
    Files.createTempDirectory(prefix).toAbsolutePath.toString

  def join(dir: String, name: String): String =
    Paths.get(dir, name).toAbsolutePath.toString

  def exists(path: String): Boolean =
    Files.exists(Paths.get(path))

  def readBytes(path: String): Chunk[Byte] =
    Chunk.from(Files.readAllBytes(Paths.get(path)))

  def writeBytes(path: String, bytes: Chunk[Byte]): Unit =
    val p = Paths.get(path)
    Option(p.getParent).foreach(Files.createDirectories(_))
    val _ = Files.write(p, bytes.toArray)

  def createSymlink(linkPath: String, targetPath: String): Unit =
    val link = Paths.get(linkPath)
    Option(link.getParent).foreach(Files.createDirectories(_))
    val _ = Files.createSymbolicLink(link, Paths.get(targetPath))

  def deleteTree(path: String): Unit =
    val root = Paths.get(path)
    if Files.exists(root) then
      val _ = Files.walkFileTree(
        root,
        new SimpleFileVisitor[Path]:
          override def visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult =
            val _ = Files.deleteIfExists(file)
            FileVisitResult.CONTINUE
          override def postVisitDirectory(dir: Path, exc: java.io.IOException): FileVisitResult =
            val _ = Files.deleteIfExists(dir)
            FileVisitResult.CONTINUE
      )
end SqliteTestFs
