package moonrockz.eventing.indexeddb

import kyo.Async
import kyo.Sync
import kyo.`<`
import scala.concurrent.Promise as ScalaPromise
import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport

/** Test-only `fake-indexeddb` 6.2.9 support providing fresh isolated `IDBFactory` instances per
  * test without touching global state or leaking Node.js imports into production code.
  */
private[indexeddb] object FakeIdbTestSupport:

  @js.native
  @JSImport("fake-indexeddb", JSImport.Namespace)
  private object FakeIndexedDbModule extends js.Object:
    val IDBFactory: js.Dynamic = js.native
    val IDBKeyRange: js.Dynamic = js.native

  /** Creates a brand-new isolated `IdbEnvironment` backed by a fresh `fake-indexeddb` `IDBFactory`.
    */
  def freshEnv: IdbEnvironment < Sync =
    Sync.defer {
      val factory = js.Dynamic.newInstance(FakeIndexedDbModule.IDBFactory)()
      IdbEnvironment.fromDynamic(factory, FakeIndexedDbModule.IDBKeyRange)
    }

  /** Seeds a raw IndexedDB database at `version` using `onUpgrade(db, tx)` and closes it cleanly.
    */
  def seedRawDb(
      env: IdbEnvironment,
      dbName: String,
      version: Long
  )(onUpgrade: (js.Dynamic, js.Dynamic) => Unit): Unit < Async =
    Async.fromFuture {
      val p = ScalaPromise[Unit]()
      val req = env.indexedDB.open(dbName, version.toDouble)
      req.onupgradeneeded = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val tx = req.selectDynamic("transaction")
        onUpgrade(db, tx)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val _ = db.close()
        val _ = p.trySuccess(())
      req.onerror = (_: js.Any) =>
        val _ =
          p.tryFailure(new RuntimeException(s"seedRawDb failed: ${req.selectDynamic("error")}"))
      p.future
    }

  /** Opens a raw `IDBDatabase` handle directly (for blocker, versionchange, or post-error
    * inspection) and returns `(db, version, storeNames)`.
    */
  def openRawDb(env: IdbEnvironment, dbName: String): (js.Dynamic, Long, List[String]) < Async =
    Async.fromFuture {
      val p = ScalaPromise[(js.Dynamic, Long, List[String])]()
      val req = env.indexedDB.open(dbName)
      req.onsuccess = (_: js.Any) =>
        val db = req.selectDynamic("result")
        val ver = db.selectDynamic("version").asInstanceOf[Double].toLong
        val namesList = db.selectDynamic("objectStoreNames")
        val len = namesList.selectDynamic("length").asInstanceOf[Int]
        val names =
          (0 until len).map(i => namesList.selectDynamic(i.toString).asInstanceOf[String]).toList
        val _ = p.trySuccess((db, ver, names))
      req.onerror = (_: js.Any) =>
        val _ =
          p.tryFailure(new RuntimeException(s"openRawDb failed: ${req.selectDynamic("error")}"))
      p.future
    }

  /** Lists existing database names via `indexedDB.databases()` without creating any database. */
  def listDatabaseNames(env: IdbEnvironment): List[String] < Async =
    Async.fromFuture {
      val p = ScalaPromise[List[String]]()
      val jsProm = env.indexedDB.databases()
      val _ = jsProm.`then`(
        { (arrAny: js.Dynamic) =>
          val arr = arrAny.asInstanceOf[js.Array[js.Dynamic]]
          val names =
            (0 until arr.length).map(i => arr(i).selectDynamic("name").asInstanceOf[String]).toList
          val _ = p.trySuccess(names)
        },
        { (err: js.Any) =>
          val _ = p.tryFailure(new RuntimeException(s"databases() failed: $err"))
        }
      )
      p.future
    }

  /** Deletes a database via `indexedDB.deleteDatabase(dbName)`. */
  def deleteRawDb(env: IdbEnvironment, dbName: String): Unit < Async =
    Async.fromFuture {
      val p = ScalaPromise[Unit]()
      val req = env.indexedDB.deleteDatabase(dbName)
      req.onsuccess = (_: js.Any) =>
        val _ = p.trySuccess(())
      req.onerror = (_: js.Any) =>
        val _ = p.tryFailure(
          new RuntimeException(s"deleteDatabase failed: ${req.selectDynamic("error")}")
        )
      p.future
    }
end FakeIdbTestSupport
