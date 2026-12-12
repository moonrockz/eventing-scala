package moonrockz.eventing.indexeddb

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kyo.Abort
import kyo.Async
import kyo.Maybe
import kyo.Scope
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.EventStoreError
import moonrockz.eventing.indexeddb.core.*

/** Concrete Scala.js IndexedDB store facade backed by `BrowserIdbBackend`, `IndexedDbEngine`, and
  * optional `BroadcastChannel` notifications.
  *
  * Exposes `eventStore`, `checkpointStore`, `snapshotStore`, sequential transactional inline
  * projections (`withInlineProjection`, `readProjection`), post-commit subscriptions (`subscribe`,
  * `isBroadcastAvailable`), lifecycle inspection (`isClosed`, `closeReason`, idempotent `close`),
  * and Kyo `Scope` resource management (`IndexedDbStore.scoped`).
  */
final class IndexedDbStore private (
    private val engine: IndexedDbEngine[BrowserIdbBackend],
    private val notifier: BroadcastNotifier
):
  /** Returns the immutable configuration used to open this store. */
  def config: IndexedDbConfig = engine.config

  /** Returns whether this store handle has transitioned to the closed state. */
  def isClosed: Boolean < Sync = engine.isClosed

  /** Returns the first close reason recorded for this store, or `Maybe.empty` while open. */
  def closeReason: Maybe[IndexedDbCloseReason] < Sync = engine.closeReason

  /** Closes the underlying `IDBDatabase` and `BroadcastChannel` handles idempotently with
    * `IndexedDbCloseReason.Explicit`.
    */
  def close: Unit < Sync =
    notifier.close.andThen(engine.close)

  /** Returns a new immutable `IndexedDbStore` with `projection` appended to the sequential inline
    * projection pipeline, sharing the underlying database handle, `CommitListenerRegistry`, and
    * `BroadcastNotifier` without mutating this handle.
    */
  def withInlineProjection(projection: IndexedDbInlineProjection): IndexedDbStore =
    new IndexedDbStore(engine.withInlineProjection(projection), notifier)

  /** Reads a record from a declared custom projection object store inside a `readonly` transaction.
    */
  def readProjection(
      store: ObjectStoreName,
      key: String
  ): Maybe[IdbProjectionValue] < (Async & Abort[EventStoreError]) =
    engine.readProjection(store, key)

  /** Registers a post-commit notification listener (`CommitNotification => Unit < Sync`) receiving
    * both local commits on this store (strictly after `tx.oncomplete`) and valid matching cross-tab
    * / cross-handle `BroadcastChannel` messages.
    */
  def subscribe(listener: CommitNotification => Unit < Sync): IdbSubscription < Sync =
    engine.onCommit(listener)

  /** Returns whether `BroadcastChannel` is configured, supported by the runtime, and still open on
    * this store handle.
    */
  def isBroadcastAvailable: Boolean < Sync =
    notifier.isBroadcastAvailable

  /** Returns the `EventStore` implementation backed by this IndexedDB database. */
  val eventStore: IndexedDbEventStore[BrowserIdbBackend] = engine.eventStore

  /** Returns the `CheckpointStore` implementation backed by this IndexedDB database. */
  val checkpointStore: IndexedDbCheckpointStore[BrowserIdbBackend] = engine.checkpointStore

  /** Returns the `SnapshotStore` implementation backed by this IndexedDB database. */
  val snapshotStore: IndexedDbSnapshotStore[BrowserIdbBackend] = engine.snapshotStore
end IndexedDbStore

object IndexedDbStore:
  /** Opens a durable browser `IndexedDbStore` enforcing all schema-ownership, format-version,
    * structural-drift, `Blocked`, `VersionTooLow`, and `versionchange`/`Abnormal` lifecycle guards,
    * and attaches `BroadcastNotifier` when `config.broadcastChannel` is present.
    */
  def open(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global
  ): IndexedDbStore < (Async & Abort[IndexedDbOpenError]) =
    for
      notifierRef <- Sync.defer(new AtomicReference[Option[BroadcastNotifier]](None))
      externalClosedRef <- Sync.defer(new AtomicBoolean(false))
      backend <- BrowserIdbBackend.open(
        config,
        env,
        onExternalClose = _ =>
          externalClosedRef.set(true)
          notifierRef.get().foreach(_.closeImmediate())
      )
      registry <- CommitListenerRegistry.init(
        backend.isClosed.map(closed => closed || externalClosedRef.get())
      )
      notifier <- BroadcastNotifier.init(config, env, registry)
      _ <- Sync.defer(notifierRef.set(Some(notifier)))
      alreadyClosed <- backend.isClosed.map(closed => closed || externalClosedRef.get())
      _ <-
        if alreadyClosed then notifier.close.andThen(registry.close)
        else Sync.defer(())
      engine = IndexedDbEngine.createWithRegistry(
        config = config,
        backend = backend,
        listeners = registry,
        afterLocalCommit = notif => notifier.postRemote(notif)
      )
    yield new IndexedDbStore(engine, notifier)

  /** Opens a durable browser `IndexedDbStore` managed by a Kyo `Scope` so both `IDBDatabase` and
    * `BroadcastChannel` close automatically on scope exit, failure, or fiber cancellation.
    */
  def scoped(
      config: IndexedDbConfig,
      env: IdbEnvironment = IdbEnvironment.global
  ): IndexedDbStore < (Async & Scope & Abort[IndexedDbOpenError]) =
    Scope.acquireRelease(open(config, env))(_.close)
end IndexedDbStore
