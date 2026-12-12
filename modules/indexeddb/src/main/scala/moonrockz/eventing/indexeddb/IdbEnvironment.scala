package moonrockz.eventing.indexeddb

import scala.scalajs.js

/** Opaque handle to a Web Platform `{ indexedDB, IDBKeyRange }` environment.
  *
  * Defaults to `IdbEnvironment.global` (`globalThis.indexedDB` / `globalThis.IDBKeyRange`), and
  * accepts test-injected factories via `IdbEnvironment.fromDynamic` (such as `fake-indexeddb`)
  * without introducing Node.js globals or `process.env` reads into library code.
  */
final class IdbEnvironment private (
    private[indexeddb] val indexedDB: js.Dynamic,
    private[indexeddb] val idbKeyRange: js.Dynamic,
    private[indexeddb] val broadcastChannelCtor: js.Dynamic
):
  /** Returns whether this environment provides an `IDBFactory` with an `open` method. */
  def isAvailable: Boolean =
    !js.isUndefined(indexedDB) &&
      indexedDB != null &&
      js.typeOf(indexedDB.selectDynamic("open")) == "function"
end IdbEnvironment

object IdbEnvironment:
  /** Returns the runtime's `globalThis` IndexedDB environment (`globalThis.indexedDB`,
    * `globalThis.IDBKeyRange`, and `globalThis.BroadcastChannel`).
    */
  def global: IdbEnvironment =
    new IdbEnvironment(
      indexedDB = js.Dynamic.global.selectDynamic("indexedDB"),
      idbKeyRange = js.Dynamic.global.selectDynamic("IDBKeyRange"),
      broadcastChannelCtor = js.Dynamic.global.selectDynamic("BroadcastChannel")
    )

  /** Returns an unavailable `IdbEnvironment` with no `IDBFactory` (useful for testing
    * `IndexedDbOpenError.Unavailable`).
    */
  val unavailable: IdbEnvironment =
    new IdbEnvironment(
      indexedDB = js.undefined.asInstanceOf[js.Dynamic],
      idbKeyRange = js.undefined.asInstanceOf[js.Dynamic],
      broadcastChannelCtor = js.undefined.asInstanceOf[js.Dynamic]
    )

  /** Constructs an `IdbEnvironment` from explicit JS `IDBFactory`, `IDBKeyRange`, and optional
    * `BroadcastChannel` constructor objects.
    */
  def fromDynamic(
      indexedDB: js.Dynamic,
      idbKeyRange: js.Dynamic,
      broadcastChannel: js.Dynamic = js.Dynamic.global.selectDynamic("BroadcastChannel")
  ): IdbEnvironment =
    new IdbEnvironment(
      indexedDB = indexedDB,
      idbKeyRange = idbKeyRange,
      broadcastChannelCtor = broadcastChannel
    )
end IdbEnvironment
