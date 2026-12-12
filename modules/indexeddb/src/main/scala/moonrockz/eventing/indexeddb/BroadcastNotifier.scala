package moonrockz.eventing.indexeddb

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kyo.AllowUnsafe
import kyo.Maybe
import kyo.Sync
import kyo.`<`
import moonrockz.eventing.indexeddb.core.*
import scala.scalajs.js
import scala.util.control.NonFatal

/** Scala.js `BroadcastChannel` adapter coordinating same-tab and cross-tab `CommitNotification`
  * wakeups strictly after `tx.oncomplete`.
  *
  *   - Opens `new BroadcastChannel(name)` only when `config.broadcastChannel` is configured and
  *     `globalThis.BroadcastChannel` is a constructor function.
  *   - Calls `ch.unref()` when present (Node.js `BroadcastChannel`) so Node test processes exit
  *     without hanging the event loop.
  *   - Parses every incoming message as untrusted input via `CommitNotification.parseUntrusted`,
  *     silently ignoring non-string payloads, malformed JSON, invalid coordinates, and messages
  *     targeting other databases.
  *   - Closes idempotently on explicit store close or external `versionchange`/`Abnormal` close.
  */
private[indexeddb] final class BroadcastNotifier private (
    private val channelRef: AtomicReference[Option[js.Dynamic]],
    private val availableRef: AtomicBoolean
):
  /** Returns whether `BroadcastChannel` is currently open and available on this handle. */
  def isBroadcastAvailable: Boolean < Sync =
    Sync.defer(availableRef.get())

  /** Posts `notification` best-effort to other open `BroadcastChannel` handles on the same channel
    * name. Local subscribers on this store are already dispatched by `IndexedDbEngine`.
    */
  def postRemote(notification: CommitNotification): Unit < Sync =
    Sync.defer {
      if availableRef.get() then
        channelRef.get().foreach { ch =>
          try
            val _ = ch.postMessage(notification.toJsonString)
          catch case NonFatal(_) => ()
        }
    }

  /** Closes the underlying `BroadcastChannel` idempotently from a Kyo `Sync` effect. */
  def close: Unit < Sync =
    Sync.defer(closeImmediate())

  /** Closes the underlying `BroadcastChannel` idempotently from a raw JS lifecycle callback
    * (`onversionchange` / `onclose`).
    */
  def closeImmediate(): Unit =
    availableRef.set(false)
    channelRef.getAndSet(None).foreach { ch =>
      try
        ch.updateDynamic("onmessage")(js.undefined)
        val _ = ch.close()
      catch case NonFatal(_) => ()
    }
end BroadcastNotifier

private[indexeddb] object BroadcastNotifier:
  /** Initializes a `BroadcastNotifier` sharing `listeners` with `IndexedDbEngine`. */
  def init(
      config: IndexedDbConfig,
      env: IdbEnvironment,
      listeners: CommitListenerRegistry
  ): BroadcastNotifier < Sync =
    Sync.defer {
      val channelRef = new AtomicReference[Option[js.Dynamic]](None)
      val availableRef = new AtomicBoolean(false)

      config.broadcastChannel match
        case Maybe.Absent        => ()
        case Maybe.Present(name) =>
          val ctor = env.broadcastChannelCtor
          if !BrowserIdbBackend.isNullOrUndefined(ctor) && js.typeOf(ctor) == "function" then
            try
              val ch = js.Dynamic.newInstance(ctor)(name.asString)
              if js.typeOf(ch.selectDynamic("unref")) == "function" then
                try
                  val _ = ch.unref()
                catch case NonFatal(_) => ()
              ch.onmessage = (ev: js.Dynamic) =>
                if availableRef.get() && !BrowserIdbBackend.isNullOrUndefined(ev) then
                  val rawData = ev.selectDynamic("data")
                  if js.typeOf(rawData) == "string" then
                    CommitNotification.parseUntrusted(rawData.asInstanceOf[String]) match
                      case Maybe.Present(notif) if notif.database == config.database =>
                        // Adapter boundary justification (CODING_STANDARDS.md §2): W3C
                        // BroadcastChannel.onmessage delivers outside any Kyo fiber, so local
                        // Sync listeners must be dispatched synchronously at this JS event
                        // boundary with full nonfatal error isolation. Condition to remove: if
                        // Kyo provides a native JS DOM event-target dispatcher without AllowUnsafe.
                        try
                          import AllowUnsafe.embrace.danger
                          val _ = Sync.Unsafe.evalOrThrow(listeners.dispatch(notif))
                        catch case NonFatal(_) => ()
                      case _ => ()
              channelRef.set(Some(ch))
              availableRef.set(true)
            catch case NonFatal(_) => ()

      new BroadcastNotifier(
        channelRef = channelRef,
        availableRef = availableRef
      )
    }
end BroadcastNotifier
