package moonrockz.eventing.examples

import kyo.Abort
import kyo.Async
import kyo.AtomicRef
import kyo.Chunk
import kyo.Maybe
import kyo.Result
import kyo.Scope
import kyo.Structure
import kyo.Sync
import kyo.`<`
import kyo.test.*
import moonrockz.eventing.*
import moonrockz.eventing.indexeddb.*
import scala.scalajs.js as sjs
import scala.scalajs.js.annotation.JSImport

private object IndexedDbBrowserExampleSupport:
  @sjs.native
  @JSImport("fake-indexeddb", JSImport.Namespace)
  private[examples] object FakeIdbModule extends sjs.Object:
    val IDBFactory: sjs.Dynamic = sjs.native
    val IDBKeyRange: sjs.Dynamic = sjs.native

/** Scala.js browser-API documentation example verifying `IndexedDbStore` with `fake-indexeddb`. */
class IndexedDbBrowserExampleTest extends Test:
  import IndexedDbBrowserExampleSupport.FakeIdbModule

  private def must[E, A](res: Result[E, A]): A =
    res.fold(
      identity,
      e => throw new AssertionError(s"Unexpected Failure($e)"),
      cause => throw cause
    )

  "Scala.js IndexedDbStore documentation example" - {
    "appends events, updates an inline projection, and notifies local subscribers" in {
      val dbName = must(IndexedDbName.parse("docs-browser-example"))
      val projStore = must(ObjectStoreName.parse("balances"))
      val streamId = must(StreamId.parse("wallet-1"))
      val eventId = must(EventId.parse("evt-idb-js-1"))
      val eventType = must(EventType.parse("wallet.credited"))

      val config = must(
        IndexedDbConfig.parse(
          database = dbName,
          clock = EventClock.fixed(Timestamp.zero),
          projectionStores = Chunk(ProjectionStoreSpec(projStore))
        )
      )

      val effect: Unit < (Async & Abort[IndexedDbOpenError | EventStoreError]) =
        Scope.run {
          for
            env <- Sync.defer {
              val factory = sjs.Dynamic.newInstance(FakeIdbModule.IDBFactory)()
              IdbEnvironment.fromDynamic(factory, FakeIdbModule.IDBKeyRange)
            }
            notified <- AtomicRef.init(0)
            baseStore <- IndexedDbStore.scoped(config, env)
            store = baseStore.withInlineProjection(
              IndexedDbInlineProjection(project =
                (events, _) =>
                  Result.succeed(
                    Chunk(
                      IdbProjectionOp.Put(
                        projStore,
                        streamId.value,
                        IdbProjectionValue.Json(
                          Structure.Value.Record(
                            Chunk("events" -> Structure.Value.Integer(events.length.toLong))
                          )
                        )
                      )
                    )
                  )
              )
            )
            _ <- Scope.acquireRelease(
              store.subscribe(_ => notified.updateAndGet(_ + 1).map(_ => ()))
            )(_.unsubscribe)
            proposed = ProposedEvent(
              eventId = eventId,
              eventType = eventType,
              schemaVersion = SchemaVersion.first,
              payload = Payload.Json(
                Structure.Value.Record(Chunk("cents" -> Structure.Value.Integer(500L)))
              ),
              metadata = EventMetadata.empty
            )
            _ <- store.eventStore.append(streamId, ExpectedVersion.NoStream, Chunk(proposed))
            stored <- store.eventStore.readStream(streamId)
            projected <- store.readProjection(projStore, streamId.value)
            count <- notified.get
          yield assert(
            stored.length == 1 &&
              projected == Maybe.Present(
                IdbProjectionValue.Json(
                  Structure.Value.Record(Chunk("events" -> Structure.Value.Integer(1L)))
                )
              ) &&
              count == 1
          )
        }

      Abort.run[IndexedDbOpenError | EventStoreError](effect).map {
        case Result.Success(())  => ()
        case Result.Failure(err) => throw new AssertionError(s"Unexpected failure: $err")
        case Result.Panic(cause) => throw cause
      }
    }
  }
end IndexedDbBrowserExampleTest
