package moonrockz.eventing.indexeddb

import kyo.Abort
import kyo.Async
import kyo.Maybe
import kyo.Scope
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.indexeddb.core.*

/** Concrete Scala.js IndexedDB store facade backed by `BrowserIdbBackend` and `IndexedDbEngine`.
  *
  * Exposes `eventStore`, `checkpointStore`, and `snapshotStore` alongside lifecycle inspection
  * (`isClosed`, `closeReason`, idempotent `close`) and Kyo `Scope` resource management
  * (`IndexedDbStore.scoped`).
  */
final class IndexedDbStore private (
    private val engine: IndexedDbEngine[BrowserIdbBackend]
):
  /** Returns the immutable configuration used to open this store. */
  def config: IndexedDbConfig = engine.config

  /** Returns whether this store handle has transitioned to the closed state. */
  def isClosed: Boolean < Sync = engine.isClosed

  /** Returns the first close reason recorded for this store, or `Maybe.empty` while open. */
  def closeReason: Maybe[IndexedDbCloseReason] < Sync = engine.closeReason

  /** Closes the underlying `IDBDatabase` handle idempotently with `IndexedDbCloseReason.Explicit`.
    */
  def close: Unit < Sync = engine.close

  /** Returns the `EventStore` implementation backed by this IndexedDB database. */
  val eventStore: IndexedDbEventStore[BrowserIdbBackend] = engine.eventStore

  /** Returns the `CheckpointStore` implementation backed by this IndexedDB database. */
  val checkpointStore: IndexedDbCheckpointStore[BrowserIdbBackend] = engine.checkpointStore

  /** Returns the `SnapshotStore` implementation backed by this IndexedDB database. */
  val snapshotStore: IndexedDbSnapshotStore[BrowserIdbBackend] = engine.snapshotStore
end IndexedDbStore

object IndexedDbStore:
  /** Opens a durable browser `IndexedDbStore` enforcing all schema-ownership, format-version,
    * structural-drift, `Blocked`, `VersionTooLow`, and `versionchange`/`Abnormal` lifecycle guards.
    */
  def open(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global
  ): IndexedDbStore < (Async & Abort[IndexedDbOpenError]) =
    BrowserIdbBackend.open(config, env).map { backend =>
      new IndexedDbStore(IndexedDbEngine(config, backend))
    }

  /** Opens a durable browser `IndexedDbStore` managed by a Kyo `Scope` so the handle closes
    * automatically on scope exit, failure, or fiber cancellation.
    */
  def scoped(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global
  ): IndexedDbStore < (Async & Scope & Abort[IndexedDbOpenError]) =
    Scope.acquireRelease(open(config, env))(_.close)
end IndexedDbStore
