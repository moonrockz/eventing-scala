package moonrockz.eventing.git

import java.nio.file.{Files, Path}
import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*
import scala.util.Using

private[git] object GitFixture:
  def temp(): Path = Files.createTempDirectory("journal host ")
  def remove(root: Path): Unit =
    Using.resource(Files.walk(root)) { paths =>
      paths.iterator().asScala.toVector.reverse.foreach(p => Files.deleteIfExists(p))
    }
  def readString(p: Path): String = Files.readString(p)
  def writeString(p: Path, data: String): Unit =
    Files.writeString(p, data)
    ()
  def readAllBytes(p: Path): Array[Byte] = Files.readAllBytes(p)
  def exists(p: Path): Boolean = Files.exists(p)
  def createFile(p: Path): Path = Files.createFile(p)
  def delete(p: Path): Unit = Files.delete(p)

  def git(dir: Path, args: String*): String =
    val pb = new ProcessBuilder(
      (Seq(
        "git",
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@localhost",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "commit.gpgSign=false"
      ) ++ args).asJava
    )
    pb.environment().keySet().removeIf(_.startsWith("GIT_"))
    val process = pb.directory(dir.toFile).redirectErrorStream(true).start()
    process.getOutputStream.close()
    val output = Using.resource(process.getInputStream)(in => new String(in.readAllBytes(), UTF_8))
    if process.waitFor() != 0 then throw new AssertionError(output)
    output.trim
