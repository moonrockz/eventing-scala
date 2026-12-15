package moonrockz.eventing.git

import kyo.Path
import scala.scalajs.js
import scala.scalajs.js.JSConverters.*
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.*

private[git] object GitFixture:
  @js.native
  @JSImport("node:fs", JSImport.Namespace)
  private object Files extends js.Object:
    def mkdtempSync(prefix: String): String = js.native
    def rmSync(path: String, options: js.Object): Unit = js.native
    def readFileSync(path: String, encoding: String): String = js.native
    def readFileSync(path: String): Uint8Array = js.native
    def writeFileSync(path: String, data: String): Unit = js.native
    def existsSync(path: String): Boolean = js.native
    def unlinkSync(path: String): Unit = js.native

  @js.native
  @JSImport("node:os", "tmpdir")
  private def tmpdir(): String = js.native

  @js.native
  @JSImport("node:child_process", "execFileSync")
  private def execFileSync(file: String, args: js.Array[String], options: js.Object): String =
    js.native

  extension (p: Path) def resolve(name: String): Path = Path(p, name)
  def temp(): Path = Path(Files.mkdtempSync(tmpdir() + "/journal host "))
  def remove(root: Path): Unit =
    Files.rmSync(root.toString, js.Dynamic.literal(recursive = true, force = true))
  def readString(p: Path): String = Files.readFileSync(p.toString, "utf8")
  def writeString(p: Path, data: String): Unit = Files.writeFileSync(p.toString, data)
  def readAllBytes(p: Path): Array[Byte] =
    val buf = Files.readFileSync(p.toString)
    new Int8Array(buf.buffer, buf.byteOffset, buf.length).toArray
  def exists(p: Path): Boolean = Files.existsSync(p.toString)
  def createFile(p: Path): Path =
    writeString(p, "")
    p
  def delete(p: Path): Unit = Files.unlinkSync(p.toString)

  def git(dir: Path, args: String*): String =
    val options = Seq(
      "-c",
      "user.name=Test",
      "-c",
      "user.email=test@localhost",
      "-c",
      "core.hooksPath=/dev/null",
      "-c",
      "commit.gpgSign=false"
    )
    val env = js.Dynamic.global.process.env
      .asInstanceOf[js.Dictionary[String]]
      .toMap
      .filterNot(_._1.startsWith("GIT_"))
    execFileSync(
      "git",
      (options ++ args).toJSArray,
      js.Dynamic.literal(
        cwd = dir.toString,
        encoding = "utf8",
        env = env.toJSDictionary,
        stdio = js.Array("ignore", "pipe", "pipe")
      )
    ).trim

private[git] object TestProcess:
  def alive(pid: Long): Boolean =
    try js.Dynamic.global.process.kill(pid.toInt, 0).asInstanceOf[Boolean]
    catch case _: js.JavaScriptException => false
  def stop(pid: Long): Unit =
    try
      js.Dynamic.global.process.kill(pid.toInt, "SIGKILL")
      ()
    catch case _: js.JavaScriptException => ()
