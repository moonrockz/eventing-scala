package moonrockz.eventing.sqlite

import kyo.Chunk
import scala.annotation.tailrec
import scala.scalajs.js
import scala.scalajs.js.typedarray.Uint8Array

private[sqlite] object SqliteTestFs:
  @js.native
  private trait NodeFs extends js.Object:
    def mkdtempSync(prefix: String): String = js.native
    def existsSync(path: String): Boolean = js.native
    def readFileSync(path: String): Uint8Array = js.native
    def writeFileSync(path: String, data: Uint8Array): Unit = js.native
    def mkdirSync(path: String, opts: js.Object): Unit = js.native
    def symlinkSync(target: String, path: String): Unit = js.native
    def rmSync(path: String, opts: js.Object): Unit = js.native

  @js.native
  private trait NodeOs extends js.Object:
    def tmpdir(): String = js.native

  @js.native
  private trait NodePath extends js.Object:
    def join(a: String, b: String): String = js.native
    def dirname(p: String): String = js.native

  @js.native
  @js.annotation.JSGlobal("require")
  private def requireFs(name: String): NodeFs = js.native

  @js.native
  @js.annotation.JSGlobal("require")
  private def requireOs(name: String): NodeOs = js.native

  @js.native
  @js.annotation.JSGlobal("require")
  private def requirePath(name: String): NodePath = js.native

  private lazy val fs: NodeFs = requireFs("node:fs")
  private lazy val os: NodeOs = requireOs("node:os")
  private lazy val pathMod: NodePath = requirePath("node:path")

  def createTempDir(prefix: String): String =
    fs.mkdtempSync(pathMod.join(os.tmpdir(), prefix))

  def join(dir: String, name: String): String =
    pathMod.join(dir, name)

  def exists(path: String): Boolean =
    fs.existsSync(path)

  def readBytes(path: String): Chunk[Byte] =
    val raw = fs.readFileSync(path)
    val arr = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
    val out = new Array[Byte](arr.length)
    @tailrec
    def loop(i: Int): Unit =
      if i < arr.length then
        out(i) = arr(i).toByte
        loop(i + 1)
    loop(0)
    Chunk.from(out)

  def writeBytes(path: String, bytes: Chunk[Byte]): Unit =
    val parent = pathMod.dirname(path)
    fs.mkdirSync(parent, js.Dynamic.literal(recursive = true))
    val arr = new Uint8Array(bytes.length)
    @tailrec
    def loop(i: Int): Unit =
      if i < bytes.length then
        arr(i) = (bytes(i) & 0xff).toShort
        loop(i + 1)
    loop(0)
    fs.writeFileSync(path, arr)

  def createSymlink(linkPath: String, targetPath: String): Unit =
    val parent = pathMod.dirname(linkPath)
    fs.mkdirSync(parent, js.Dynamic.literal(recursive = true))
    fs.symlinkSync(targetPath, linkPath)

  def deleteTree(path: String): Unit =
    if fs.existsSync(path) then fs.rmSync(path, js.Dynamic.literal(recursive = true, force = true))
end SqliteTestFs
